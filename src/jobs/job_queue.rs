use actix::prelude::*;
use actix::Actor;
use diesel::pg::PgConnection;
use diesel::prelude::*;
use diesel::result::DatabaseErrorKind::SerializationFailure;
use diesel::result::Error as DieselError;
use futures_util::stream::FuturesUnordered;
use futures_util::StreamExt;
use log::{error, info, warn};
use serde_json::json;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::str;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use crate::metrics::{kind_label, repo_label, JobLabels, Metrics};
use crate::models::{
    Check, CheckStatus, Job, JobDependency, JobKind, JobStatus, NewJob, PublishedState, RepoState,
    UpdateRepoJob,
};
use crate::schema;
use crate::schema::*;
use crate::webhooks::WebhookQueue;
use crate::{Config, Pool};

use super::check_job::update_build_status_after_check;
use super::job_executor::{start_executor, JobExecutor, ProcessOneJob, StopJobs};
use crate::deltas::DeltaGenerator;

// We have an async JobQueue object that wraps the sync JobExecutor, because
// that way we can respond to incomming requests immediately and decide in
// what order to handle them. In particular, we want to prioritize stop
// operations and exit cleanly with outstanding jobs for next run

pub struct ExecutorInfo {
    pub addr: Addr<JobExecutor>,
    pub processing_job: bool,
    pub job_queued: bool,
    pub restart_count: u32,
    pub last_restart: Option<Instant>,
}

pub struct JobQueue {
    pub executors: HashMap<Option<String>, RefCell<ExecutorInfo>>,
    pub running: bool,
    pub config: Arc<Config>,
    pub delta_generator: Addr<DeltaGenerator>,
    pub metrics: Arc<Metrics>,
    pub pool: Pool,
    pub webhooks: Option<WebhookQueue>,
}

const MAX_RESTART_COUNT: u32 = 3;
const RESTART_WINDOW: Duration = Duration::from_secs(3600); // 1 hour

impl JobQueue {
    fn can_restart_executor(&self, info: &ExecutorInfo) -> bool {
        let now = Instant::now();

        if let Some(last_restart) = info.last_restart {
            if now.duration_since(last_restart) > RESTART_WINDOW {
                return true;
            }
        }

        info.restart_count < MAX_RESTART_COUNT
    }

    fn restart_executor(&mut self, repo: &Option<String>) -> bool {
        let now = Instant::now();

        let should_restart = {
            let info = match self.executors.get(repo) {
                Some(executor_info) => executor_info.borrow(),
                None => return false,
            };

            self.can_restart_executor(&info)
        };

        if !should_restart {
            error!("Cannot restart executor for repo {repo:?}: restart limit exceeded");
            return false;
        }

        let new_executor_info = start_executor(
            repo,
            &self.config,
            &self.delta_generator,
            &self.metrics,
            &self.pool,
            &self.webhooks,
        );

        {
            let mut new_info = new_executor_info.borrow_mut();
            if let Some(old_executor_info) = self.executors.get(repo) {
                let old_info = old_executor_info.borrow();
                if let Some(last_restart) = old_info.last_restart {
                    if now.duration_since(last_restart) <= RESTART_WINDOW {
                        new_info.restart_count = old_info.restart_count + 1;
                    } else {
                        new_info.restart_count = 1;
                    }
                } else {
                    new_info.restart_count = 1;
                }
            } else {
                new_info.restart_count = 1;
            }
            new_info.last_restart = Some(now);
        }

        self.executors.insert(repo.clone(), new_executor_info);

        warn!(
            "Restarted dead executor for repo {repo:?} (restart #{}/{MAX_RESTART_COUNT} in window)",
            self.executors[repo].borrow().restart_count
        );

        true
    }

    fn kick(&mut self, repo: &Option<String>, ctx: &mut Context<Self>) {
        let mut info = match self.executors.get(repo) {
            None => {
                error!("Got process jobs for non existing executor");
                return;
            }
            Some(executor_info) => executor_info.borrow_mut(),
        };

        if !self.running {
            return;
        }
        if info.processing_job {
            info.job_queued = true;
        } else {
            info.processing_job = true;
            info.job_queued = false;

            let repo = repo.clone();
            ctx.spawn(info.addr.send(ProcessOneJob()).into_actor(self).then(
                |result, queue, ctx| {
                    let job_queued = {
                        match queue.executors.get(&repo) {
                            Some(executor_info) => {
                                let mut info = executor_info.borrow_mut();
                                info.processing_job = false;
                                info.job_queued
                            }
                            None => {
                                error!("Executor for repo {repo:?} not found during callback");
                                false
                            }
                        }
                    };

                    if queue.running {
                        let processed_job = match result {
                            Ok(Ok(true)) => true,
                            Ok(Ok(false)) => false,
                            Err(_) => {
                                error!("Executor for repo {repo:?} mailbox closed - attempting restart");

                                if queue.restart_executor(&repo) {
                                    info!("Successfully restarted executor for repo {repo:?}");
                                    queue.kick(&repo, ctx);
                                } else {
                                    error!("Failed to restart executor for repo {repo:?} - giving up");
                                }
                                false
                            }
                            res => {
                                error!("Unexpected ProcessOneJob result {res:?}");
                                false
                            }
                        };

                        if job_queued || processed_job {
                            queue.kick(&repo, ctx);
                        } else {
                            ctx.run_later(Duration::from_secs(10), move |queue, ctx| {
                                queue.kick(&repo, ctx);
                            });
                        }
                    }
                    actix::fut::ready(())
                },
            ));
        }
    }
}

impl Actor for JobQueue {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Context<Self>) {
        let repos = self.executors.keys().cloned().collect::<Vec<_>>();
        for repo in repos {
            self.kick(&repo, ctx);
        }
    }
}

pub struct ProcessJobs(pub Option<String>);

impl Message for ProcessJobs {
    type Result = Result<(), ()>;
}

impl Handler<ProcessJobs> for JobQueue {
    type Result = Result<(), ()>;

    fn handle(&mut self, msg: ProcessJobs, ctx: &mut Self::Context) -> Self::Result {
        self.kick(&msg.0, ctx);
        Ok(())
    }
}

pub struct StopJobQueue();

impl Message for StopJobQueue {
    type Result = Result<(), ()>;
}

impl Handler<StopJobQueue> for JobQueue {
    type Result = ResponseActFuture<Self, Result<(), ()>>;

    fn handle(&mut self, _msg: StopJobQueue, _ctx: &mut Self::Context) -> Self::Result {
        // Stop assigning jobs to executors
        self.running = false;

        // Send each executor a StopJobs message and wait for it to be run. Since the executors are single-threaded,
        // and we aren't assigning any more jobs, we know that no jobs are in progress on an executor when its StopJobs
        // message responds.
        let stop_jobs = self
            .executors
            .values()
            .map(|info| info.borrow().addr.send(StopJobs()))
            .collect::<FuturesUnordered<_>>();

        // Wait for all the above futures to resolve
        Box::pin(
            async move {
                stop_jobs
                    .for_each(|result| async move {
                        if result.is_err() {
                            error!("Failed to stop one job executor");
                        }
                    })
                    .await;
                Ok(())
            }
            .into_actor(self),
        )
    }
}

pub fn cleanup_started_jobs(pool: &Pool) -> Result<(), diesel::result::Error> {
    let mut conn = pool.get().map_err(|e| {
        error!("Failed to get database connection during cleanup: {e}");
        diesel::result::Error::DatabaseError(
            diesel::result::DatabaseErrorKind::UnableToSendCommand,
            Box::new(format!("Connection pool error: {e}")),
        )
    })?;
    {
        use schema::builds::dsl::*;
        let (committing, _) = RepoState::Committing.to_db();
        let (purging, _) = RepoState::Purging.to_db();
        let (failed, failed_reason) =
            RepoState::Failed("Server was restarted during job".to_string()).to_db();
        let n_updated = diesel::update(builds)
            .filter(repo_state.eq(committing).or(repo_state.eq(purging)))
            .set((repo_state.eq(failed), repo_state_reason.eq(failed_reason)))
            .execute(&mut conn)?;
        if n_updated != 0 {
            error!(
                "Marked {} builds as failed due to in progress jobs on startup",
                n_updated
            );
        }
        let (publishing, _) = PublishedState::Publishing.to_db();
        let (failed_publish, failed_publish_reason) =
            PublishedState::Failed("Server was restarted during publish".to_string()).to_db();
        let n_updated2 = diesel::update(builds)
            .filter(published_state.eq(publishing))
            .set((
                published_state.eq(failed_publish),
                published_state_reason.eq(failed_publish_reason),
            ))
            .execute(&mut conn)?;
        if n_updated2 != 0 {
            error!(
                "Marked {} builds as failed to publish due to in progress jobs on startup",
                n_updated2
            );
        }
    };
    {
        use schema::jobs::dsl::*;
        let started_checks = jobs
            .filter(status.eq(JobStatus::Started as i16))
            .filter(kind.eq(JobKind::Check.to_db()))
            .get_results::<Job>(&mut conn)?;
        for job in started_checks {
            let check = checks::table
                .filter(checks::job_id.eq(job.id))
                .get_result::<Check>(&mut conn)?;
            if check.status == CheckStatus::Pending.to_db().0 {
                info!("Requeueing check job {} at startup", job.id);
                diesel::update(jobs.find(job.id))
                    .set(status.eq(JobStatus::New as i16))
                    .execute(&mut conn)?;
            } else if let Err(e) = update_build_status_after_check(check.build_id, &mut conn) {
                error!(
                    "Failed to update build {} after check job {}: {e}",
                    check.build_id, job.id
                );
            }
        }
        let updated = diesel::update(jobs)
            .filter(status.eq(JobStatus::Started as i16))
            .set((status.eq(JobStatus::Broken as i16),))
            .get_results::<Job>(&mut conn)?;
        if !updated.is_empty() {
            error!(
                "Marked {} jobs as broken due to being started already at startup",
                updated.len()
            );
            /* For any repo that had an update-repo marked broken, queue a new job */
            for job in updated.iter() {
                let mut queue_update_for_repos = HashSet::new();
                if job.kind == JobKind::UpdateRepo.to_db() {
                    if let Ok(data) = serde_json::from_str::<UpdateRepoJob>(&job.contents) {
                        queue_update_for_repos.insert(data.repo);
                    }
                }
                for reponame in queue_update_for_repos {
                    info!("Queueing new update job for repo {:?}", reponame);
                    let _update_job = queue_update_job(0, &mut conn, &reponame, None, None);
                }
            }
        }
    };
    Ok(())
}

pub fn queue_update_job(
    delay_secs: u64,
    conn: &mut PgConnection,
    repo: &str,
    starting_job_id: Option<i32>,
    metrics: Option<&Arc<Metrics>>,
) -> Result<(bool, Job), DieselError> {
    let transaction_result = conn
        .build_transaction()
        .serializable()
        .deferrable()
        .run(|conn| {
            let mut old_update_started_job = None;
            let mut old_update_new_job = None;

            let existing_update_jobs = jobs::table
                .order(jobs::id.desc())
                .filter(jobs::kind.eq(JobKind::UpdateRepo.to_db()))
                .filter(jobs::status.le(JobStatus::Started as i16))
                .get_results::<Job>(conn)?;

            for existing_update_job in existing_update_jobs {
                if let Ok(data) =
                    serde_json::from_str::<UpdateRepoJob>(&existing_update_job.contents)
                {
                    if data.repo == repo {
                        if existing_update_job.status == JobStatus::New as i16 {
                            old_update_new_job = Some(existing_update_job);
                        } else {
                            old_update_started_job = Some(existing_update_job);
                        }
                        break;
                    }
                }
            }

            let (is_new, update_job) = match old_update_new_job {
                Some(job) => (false, job),
                None => {
                    let new_job = diesel::insert_into(schema::jobs::table)
                        .values(NewJob {
                            kind: JobKind::UpdateRepo.to_db(),
                            repo: Some(repo.to_string()),
                            start_after: Some(SystemTime::now() + Duration::from_secs(delay_secs)),
                            contents: json!(UpdateRepoJob {
                                repo: repo.to_string()
                            })
                            .to_string(),
                        })
                        .get_result::<Job>(conn)?;
                    (true, new_job)
                }
            };

            if let Some(previous_started_job) = old_update_started_job {
                diesel::insert_into(schema::job_dependencies::table)
                    .values(JobDependency {
                        job_id: update_job.id,
                        depends_on: previous_started_job.id,
                    })
                    .execute(conn)?;
            }

            if let Some(depends_on) = starting_job_id {
                diesel::insert_into(schema::job_dependencies::table)
                    .values(JobDependency {
                        job_id: update_job.id,
                        depends_on,
                    })
                    .execute(conn)?;
            }

            Ok((is_new, update_job))
        });

    match transaction_result {
        Err(DieselError::DatabaseError(SerializationFailure, _)) => {
            queue_update_job(delay_secs, conn, repo, starting_job_id, metrics)
        }
        _ => {
            let result = transaction_result?;
            if result.0 {
                if let Some(metrics) = metrics {
                    metrics
                        .jobs_queued
                        .get_or_create(&JobLabels {
                            kind: kind_label(result.1.kind),
                            repo: repo_label(&result.1.repo),
                        })
                        .inc();
                }
            }
            Ok(result)
        }
    }
}
