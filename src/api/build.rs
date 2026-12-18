use actix::prelude::*;
use actix_multipart::Multipart;
use actix_web::web::{self, Data, Json, Path, Query};
use actix_web::{HttpRequest, HttpResponse, ResponseError, Result};

use chrono::Utc;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use std::clone::Clone;
use std::collections::HashMap;
use std::fs;
use std::io;
use std::path;

use crate::config::{Config, RepoConfig};
use crate::db::*;
use crate::errors::{ApiError, JobError};
use crate::jobs::{update_build_status_after_check, JobQueue, ProcessJobs};
use crate::models::{Build, BuildRef, Check, CheckStatus, NewBuild, NewBuildRef};
use crate::ostree::{self, init_ostree_repo};
use crate::tokens::{self, Claims, ClaimsScope, ClaimsValidator};

use super::utils::{respond_with_url, save_file, UploadState};

#[derive(Deserialize, Debug)]
pub struct JobPathParams {
    pub id: i32,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct JobArgs {
    log_offset: Option<usize>,
}

pub async fn get_job(
    args: Json<JobArgs>,
    params: Path<JobPathParams>,
    db: Data<Db>,
    req: HttpRequest,
) -> Result<HttpResponse, ApiError> {
    req.has_token_claims("build", ClaimsScope::Jobs)?;
    let job = db.lookup_job(params.id, args.log_offset).await?;
    Ok(HttpResponse::Ok().json(job))
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct ReviewArgs {
    new_status: CheckStatus,
    new_results: Option<String>,
}

pub async fn review_check(
    args: Json<ReviewArgs>,
    params: Path<JobPathParams>,
    db: Data<Db>,
    req: HttpRequest,
) -> Result<HttpResponse, ApiError> {
    req.has_token_claims("build", ClaimsScope::ReviewCheck)?;

    db.set_check_status(params.id, args.new_status.clone(), args.new_results.clone())
        .await?;

    let check = db.get_check_by_job_id(params.id).await?;
    web::block(move || {
        let mut conn = db
            .pool
            .get()
            .map_err(|err| JobError::InternalError(err.to_string()))?;
        update_build_status_after_check(check.build_id, &mut conn)
    })
    .await
    .map_err(|err| ApiError::InternalServerError(err.to_string()))?
    .map_err(|err| ApiError::InternalServerError(err.to_string()))?;

    Ok(HttpResponse::NoContent().finish())
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct CreateBuildArgs {
    repo: String,
    app_id: Option<String>,
    public_download: Option<bool>,
    build_log_url: Option<String>,
}

pub async fn create_build(
    args: Json<CreateBuildArgs>,
    db: Data<Db>,
    config: Data<Config>,
    req: HttpRequest,
) -> Result<HttpResponse, ApiError> {
    req.has_token_claims("build", ClaimsScope::Build)?;
    req.has_token_repo(&args.repo)?;

    if let Some(app_id) = &args.app_id {
        req.has_token_prefix(app_id)?;
    }

    let repoconfig = config.get_repoconfig(&args.repo).cloned()?; // Ensure the repo exists

    // If public_download is not specified, it defaults to true if there is no app ID (old style builds) and false
    // if there is one.
    let public_download = args
        .public_download
        .unwrap_or_else(|| args.app_id.is_none());

    let token_name = if let Some(ref claims) = req.get_claims() {
        if let Some(ref name) = claims.name {
            name.clone()
        } else {
            "-".to_string()
        }
    } else {
        "-".to_string()
    };

    let token_type = if let Some(ref claims) = req.get_claims() {
        claims.token_type.clone()
    } else {
        None
    };

    let build = db
        .new_build(NewBuild {
            repo: args.repo.clone(),
            app_id: args.app_id.clone(),
            public_download,
            build_log_url: args.build_log_url.clone(),
            token_name: Some(token_name),
            token_type,
        })
        .await?;
    let build_repo_path = config.build_repo_base.join(build.id.to_string());
    let upload_path = build_repo_path.join("upload");

    init_ostree_repo(
        &build_repo_path,
        &repoconfig.path,
        &repoconfig.collection_id.map(|id| (id, build.id)),
    )?;
    init_ostree_repo(&upload_path, &repoconfig.path, &None)?;

    respond_with_url(&build, &req, "show_build", &[build.id.to_string()])
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct ListBuildsArgs {
    app_id: Option<String>,
}

pub async fn builds(
    query: Query<ListBuildsArgs>,
    db: Data<Db>,
    req: HttpRequest,
) -> Result<HttpResponse, ApiError> {
    req.has_token_claims("build", ClaimsScope::Build)
        // also allow downloaders to list builds
        .or_else(|_| req.has_token_claims("build", ClaimsScope::Download))?;

    let builds = if let Some(app_id) = query.app_id.clone() {
        req.has_token_prefix(&app_id)?;
        db.list_builds_for_app(app_id).await?
    } else {
        db.list_builds().await?
    };

    Ok(HttpResponse::Ok().json(builds))
}

fn has_token_for_build(req: &HttpRequest, build: &Build) -> Result<(), ApiError> {
    req.has_token_repo(&build.repo)?;

    if let Some(app_id) = &build.app_id {
        req.has_token_prefix(app_id)
            /* Hide the app ID of the build, since we can't access it */
            .map_err(|_| {
                ApiError::NotEnoughPermissions(
                    "Build's app ID not matching prefix in token".to_string(),
                )
            })
    } else {
        Ok(())
    }
}

async fn lookup_authorized_build(
    req: &HttpRequest,
    db: &Db,
    build_id: i32,
    scope: ClaimsScope,
) -> Result<Build, ApiError> {
    req.has_token_claims(&format!("build/{build_id}"), scope)?;
    let build = db.lookup_build(build_id).await?;
    has_token_for_build(req, &build)?;
    Ok(build)
}

async fn lookup_authorized_build_any(
    req: &HttpRequest,
    db: &Db,
    build_id: i32,
    scopes: &[ClaimsScope],
) -> Result<Build, ApiError> {
    let required_sub = format!("build/{build_id}");
    let mut allowed = false;
    let mut last_err = None;

    for scope in scopes {
        match req.has_token_claims(&required_sub, scope.clone()) {
            Ok(()) => {
                allowed = true;
                break;
            }
            Err(err) => last_err = Some(err),
        }
    }

    if !allowed {
        return Err(last_err.unwrap_or_else(|| {
            ApiError::NotEnoughPermissions("No accepted scope configured".to_string())
        }));
    }

    let build = db.lookup_build(build_id).await?;
    has_token_for_build(req, &build)?;
    Ok(build)
}

#[derive(Deserialize)]
pub struct BuildPathParams {
    id: i32,
}

pub async fn get_build(
    params: Path<BuildPathParams>,
    db: Data<Db>,
    req: HttpRequest,
) -> Result<HttpResponse, ApiError> {
    /* We allow getting a build for uploaders too, as it is similar info, and useful */
    let build = lookup_authorized_build_any(
        &req,
        db.get_ref(),
        params.id,
        &[ClaimsScope::Build, ClaimsScope::Upload],
    )
    .await?;

    Ok(HttpResponse::Ok().json(build))
}

#[derive(Debug, Serialize)]
pub struct BuildExtended {
    build: Build,
    build_refs: Vec<BuildRef>,
    checks: Vec<Check>,
}

pub async fn get_build_extended(
    params: Path<BuildPathParams>,
    db: Data<Db>,
    req: HttpRequest,
) -> Result<HttpResponse, ApiError> {
    let build = lookup_authorized_build_any(
        &req,
        db.get_ref(),
        params.id,
        &[ClaimsScope::Build, ClaimsScope::Upload],
    )
    .await?;

    let build_refs = db.lookup_build_refs(params.id).await?;
    let checks = db.lookup_checks(params.id).await?;

    Ok(HttpResponse::Ok().json(BuildExtended {
        build,
        build_refs,
        checks,
    }))
}

#[derive(Deserialize)]
pub struct RefPathParams {
    id: i32,
    ref_id: i32,
}

pub async fn get_build_ref(
    params: Path<RefPathParams>,
    db: Data<Db>,
    req: HttpRequest,
) -> Result<HttpResponse, ApiError> {
    lookup_authorized_build(&req, db.get_ref(), params.id, ClaimsScope::Build).await?;

    let build_ref = db.lookup_build_ref(params.id, params.ref_id).await?;
    Ok(HttpResponse::Ok().json(build_ref))
}

#[derive(Debug, Serialize, Deserialize)]
pub struct MissingObjectsArgs {
    wanted: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct MissingObjectsResponse {
    missing: Vec<String>,
}

fn has_object(build_id: i32, object: &str, config: &Data<Config>) -> bool {
    let subpath: path::PathBuf = ["objects", &object[..2], &object[2..]].iter().collect();
    let build_path = config
        .build_repo_base
        .join(build_id.to_string())
        .join("upload")
        .join(&subpath);
    if build_path.exists() {
        true
    } else {
        let parent_path = config
            .build_repo_base
            .join(build_id.to_string())
            .join("parent")
            .join(&subpath);
        parent_path.exists()
    }
}

pub async fn missing_objects(
    args: Json<MissingObjectsArgs>,
    params: Path<BuildPathParams>,
    db: Data<Db>,
    config: Data<Config>,
    req: HttpRequest,
) -> Result<HttpResponse, ApiError> {
    lookup_authorized_build(&req, db.get_ref(), params.id, ClaimsScope::Upload).await?;

    let build_id = params.id;
    let wanted = args.into_inner().wanted;
    let missing = web::block(move || {
        wanted
            .into_iter()
            .filter(|object| !has_object(build_id, object, &config))
            .collect::<Vec<String>>()
    })
    .await
    .map_err(|err| ApiError::InternalServerError(err.to_string()))?;

    Ok(HttpResponse::Ok().json(MissingObjectsResponse { missing }))
}

#[derive(Debug, Deserialize)]
pub struct DeltaBasesArgs {
    refs: Vec<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "kebab-case")]
pub struct DeltaBasesResponse {
    repo_url: String,
    bases: HashMap<String, String>,
}

fn delta_bases_for_refs(repoconfig: &RepoConfig, refs: Vec<String>) -> HashMap<String, String> {
    let repo_path = repoconfig.get_abs_repo_path();
    refs.into_iter()
        .filter(|ref_name| repoconfig.get_delta_depth_for_ref(ref_name) >= 2)
        .filter_map(|ref_name| {
            let commit = ostree::parse_ref(&repo_path, &ref_name).ok()?;
            let delta_path = ostree::Delta::new(None, &commit)
                .delta_path(&repo_path)
                .ok()?;
            delta_path
                .join("superblock")
                .is_file()
                .then_some((ref_name, commit))
        })
        .collect()
}

fn refs_matching_token(req: &HttpRequest, refs: Vec<String>) -> Vec<String> {
    refs.into_iter()
        .filter(|ref_name| {
            ref_name
                .split('/')
                .nth(1)
                .is_some_and(|id| req.has_token_prefix(id).is_ok())
        })
        .collect()
}

pub async fn delta_bases(
    args: Json<DeltaBasesArgs>,
    params: Path<BuildPathParams>,
    db: Data<Db>,
    config: Data<Config>,
    req: HttpRequest,
) -> Result<HttpResponse, ApiError> {
    let build = lookup_authorized_build(&req, db.get_ref(), params.id, ClaimsScope::Upload).await?;
    let repoconfig = config.get_repoconfig(&build.repo)?.clone();
    let repo_url = repoconfig.get_base_url(&config);
    let refs = refs_matching_token(&req, args.into_inner().refs);
    let bases = web::block(move || delta_bases_for_refs(&repoconfig, refs))
        .await
        .map_err(|err| ApiError::InternalServerError(err.to_string()))?;

    Ok(HttpResponse::Ok().json(DeltaBasesResponse { repo_url, bases }))
}

fn prefixes_are_global(prefixes: &[String]) -> bool {
    prefixes.is_empty() || prefixes.iter().any(|prefix| prefix.is_empty())
}

fn token_has_global_prefix_access(req: &HttpRequest) -> bool {
    req.get_claims()
        .is_some_and(|claims| prefixes_are_global(&claims.prefixes))
}

fn app_id_for_ref_arch<'a>(ref_name: &'a str, arch: &str) -> Option<&'a str> {
    let ref_parts: Vec<&str> = ref_name.split('/').collect();
    if ref_parts.len() == 4 && ref_parts[0] == "app" && ref_parts[2] == arch {
        Some(ref_parts[1])
    } else {
        None
    }
}

fn validate_screenshot_ref(
    arch: &str,
    req: &HttpRequest,
    build: &Build,
    existing_refs: &[BuildRef],
) -> Result<(), ApiError> {
    if let Some(app_id) = &build.app_id {
        return req.has_token_prefix(app_id);
    }

    let app_ids = existing_refs
        .iter()
        .filter_map(|build_ref| app_id_for_ref_arch(&build_ref.ref_name, arch))
        .collect::<std::collections::BTreeSet<_>>();

    match app_ids.len() {
        0 if token_has_global_prefix_access(req) => Ok(()),
        0 => Err(ApiError::NotEnoughPermissions(
            "Screenshot refs require a build app_id or matching app ref for app-scoped tokens"
                .to_string(),
        )),
        1 => req.has_token_prefix(app_ids.iter().next().unwrap()),
        _ => Err(ApiError::NotEnoughPermissions(
            "Screenshot ref matches multiple app IDs".to_string(),
        )),
    }
}

fn validate_ref(
    ref_name: &str,
    req: &HttpRequest,
    build: &Build,
    existing_refs: &[BuildRef],
) -> Result<(), ApiError> {
    let ref_parts: Vec<&str> = ref_name.split('/').collect();

    match ref_parts[0] {
        "screenshots" => {
            if ref_parts.len() != 2 {
                return Err(ApiError::BadRequest(format!("Invalid ref_name {ref_name}")));
            }
            validate_screenshot_ref(ref_parts[1], req, build, existing_refs)
        }
        "app" | "runtime" => {
            if ref_parts.len() != 4 {
                return Err(ApiError::BadRequest(format!("Invalid ref_name {ref_name}")));
            }
            req.has_token_prefix(ref_parts[1])
        }
        _ => Err(ApiError::BadRequest(format!("Invalid ref_name {ref_name}"))),
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct CreateBuildRefArgs {
    #[serde(rename = "ref")]
    ref_name: String,
    commit: String,
    build_log_url: Option<String>,
}

pub async fn create_build_ref(
    args: Json<CreateBuildRefArgs>,
    params: Path<BuildPathParams>,
    db: Data<Db>,
    req: HttpRequest,
) -> Result<HttpResponse, ApiError> {
    let build_id = params.id;
    let build = lookup_authorized_build(&req, db.get_ref(), params.id, ClaimsScope::Upload).await?;
    let existing_refs = if args.ref_name.starts_with("screenshots/") && build.app_id.is_none() {
        db.lookup_build_refs(build_id).await?
    } else {
        Vec::new()
    };
    validate_ref(&args.ref_name, &req, &build, &existing_refs)?;

    let existing_ref = db
        .lookup_build_ref_by_name(build_id, args.ref_name.clone())
        .await?;

    let buildref = match existing_ref {
        Some(existing) if existing.commit == args.commit => existing,
        _ => {
            db.upsert_build_ref(NewBuildRef {
                build_id,
                ref_name: args.ref_name.clone(),
                commit: args.commit.clone(),
                build_log_url: args.build_log_url.clone(),
            })
            .await?
        }
    };

    respond_with_url(
        &buildref,
        &req,
        "show_build_ref",
        &[params.id.to_string(), buildref.id.to_string()],
    )
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AddExtraIdsArgs {
    ids: Vec<String>,
}

fn validate_id(id: &str) -> Result<(), ApiError> {
    if !id
        .split('.')
        .all(|element| !element.is_empty() && element.chars().all(|ch| ch.is_alphanumeric()))
    {
        Err(ApiError::BadRequest(format!("Invalid extra id {id}")))
    } else {
        Ok(())
    }
}

pub async fn add_extra_ids(
    args: Json<AddExtraIdsArgs>,
    params: Path<BuildPathParams>,
    db: Data<Db>,
    req: HttpRequest,
) -> Result<HttpResponse, ApiError> {
    lookup_authorized_build(&req, db.get_ref(), params.id, ClaimsScope::Upload).await?;
    args.ids.iter().try_for_each(|id| validate_id(id))?;

    let build = db.add_extra_ids(params.id, args.ids.clone()).await?;
    respond_with_url(&build, &req, "show_build", &[params.id.to_string()])
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenSubsetArgs {
    sub: String,
    scope: Vec<ClaimsScope>,
    duration: i64,
    prefixes: Option<Vec<String>>,
    apps: Option<Vec<String>>,
    repos: Option<Vec<String>>,
    name: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct TokenSubsetResponse {
    token: String,
}

pub fn repos_is_subset(maybe_subset_repos: &Option<Vec<String>>, claimed_repos: &[String]) -> bool {
    match maybe_subset_repos {
        Some(subset_repos) => subset_repos
            .iter()
            .all(|subset_repo| tokens::repo_matches_one_claimed(subset_repo, claimed_repos)),
        None => true,
    }
}

pub fn prefix_is_subset(
    maybe_subset_prefix: &Option<Vec<String>>,
    claimed_prefixes: &[String],
) -> bool {
    match maybe_subset_prefix {
        Some(subset_prefix) if subset_prefix.is_empty() => prefixes_are_global(claimed_prefixes),
        Some(subset_prefix) => subset_prefix
            .iter()
            .all(|s| tokens::id_matches_one_prefix(s, claimed_prefixes)),
        None => true,
    }
}

pub fn apps_is_subset(maybe_subset_apps: Option<&[String]>, claimed_apps: &[String]) -> bool {
    match maybe_subset_apps {
        Some(subset_apps) => subset_apps.iter().all(|s| claimed_apps.contains(s)),
        None => true,
    }
}

pub fn token_subset(
    args: Json<TokenSubsetArgs>,
    config: Data<Config>,
    req: HttpRequest,
) -> HttpResponse {
    if let Some(claims) = req.get_claims() {
        let new_exp = Utc::now()
            .timestamp()
            .saturating_add(i64::max(args.duration, 0));
        if new_exp <= claims.exp
            && tokens::sub_has_prefix(&args.sub, &claims.sub)
            && args.scope.iter().all(|s| claims.scope.contains(s))
            && prefix_is_subset(&args.prefixes, &claims.prefixes)
            && apps_is_subset(args.apps.as_deref(), &claims.apps)
            && repos_is_subset(&args.repos, &claims.repos)
        {
            let new_claims = Claims {
                sub: args.sub.clone(),
                scope: args.scope.clone(),
                name: Some(claims.name.unwrap_or_default() + "/" + &args.name),
                jti: claims.jti.clone(),
                prefixes: {
                    if let Some(ref prefixes) = args.prefixes {
                        prefixes.clone()
                    } else {
                        claims.prefixes.clone()
                    }
                },
                apps: {
                    if let Some(ref apps) = args.apps {
                        apps.clone()
                    } else {
                        claims.apps.clone()
                    }
                },
                repos: {
                    if let Some(ref repos) = args.repos {
                        repos.clone()
                    } else {
                        claims.repos
                    }
                },
                branches: claims.branches.clone(),
                token_type: claims.token_type.clone(),
                exp: new_exp,
            };
            let key = match jwt::EncodingKey::from_secret(config.secret.as_ref()) {
                Ok(key) => key,
                Err(e) => return ApiError::InternalServerError(e.to_string()).error_response(),
            };
            return match jwt::encode(&jwt::Header::default(), &new_claims, &key) {
                Ok(token) => HttpResponse::Ok().json(TokenSubsetResponse { token }),
                Err(e) => ApiError::InternalServerError(e.to_string()).error_response(),
            };
        }
    };
    ApiError::NotEnoughPermissions("No token presented".to_string()).error_response()
}

pub async fn upload(
    multipart: Multipart,
    req: HttpRequest,
    params: Path<BuildPathParams>,
    db: Data<Db>,
    config: Data<Config>,
) -> Result<HttpResponse, ApiError> {
    lookup_authorized_build(&req, db.get_ref(), params.id, ClaimsScope::Upload).await?;

    let uploadstate = UploadState::new(
        config
            .build_repo_base
            .join(params.id.to_string())
            .join("upload"),
        false,
    )?;

    let mut multipart = multipart;
    let mut sizes = Vec::new();
    while let Some(field) = multipart.next().await {
        let field = field.map_err(|e| ApiError::InternalServerError(e.to_string()))?;
        sizes.push(save_file(field, &uploadstate).await?);
    }

    Ok(HttpResponse::Ok().json(sizes))
}

pub async fn get_commit_job(
    args: Json<JobArgs>,
    params: Path<BuildPathParams>,
    db: Data<Db>,
    req: HttpRequest,
) -> Result<HttpResponse, ApiError> {
    let build = lookup_authorized_build(&req, db.get_ref(), params.id, ClaimsScope::Build).await?;

    let job_id = build.commit_job_id.ok_or(ApiError::NotFound)?;
    let job = db.lookup_job(job_id, args.log_offset).await?;

    Ok(HttpResponse::Ok().json(job))
}

#[derive(Deserialize)]
pub struct CommitArgs {
    endoflife: Option<String>,
    endoflife_rebase: Option<String>,
    token_type: Option<i32>,
}

pub async fn commit(
    args: Json<CommitArgs>,
    params: Path<BuildPathParams>,
    job_queue: Data<Addr<JobQueue>>,
    db: Data<Db>,
    req: HttpRequest,
) -> Result<HttpResponse, ApiError> {
    lookup_authorized_build(&req, db.get_ref(), params.id, ClaimsScope::Build).await?;

    let job = db
        .start_commit_job(
            params.id,
            args.endoflife.clone(),
            args.endoflife_rebase.clone(),
            args.token_type,
        )
        .await?;

    job_queue.do_send(ProcessJobs(None));
    respond_with_url(&job, &req, "show_commit_job", &[params.id.to_string()])
}

pub async fn get_publish_job(
    args: Json<JobArgs>,
    params: Path<BuildPathParams>,
    db: Data<Db>,
    req: HttpRequest,
) -> Result<HttpResponse, ApiError> {
    let build = lookup_authorized_build(&req, db.get_ref(), params.id, ClaimsScope::Build).await?;

    let job_id = build.publish_job_id.ok_or(ApiError::NotFound)?;
    let job = db.lookup_job(job_id, args.log_offset).await?;

    Ok(HttpResponse::Ok().json(job))
}

#[derive(Debug, Serialize, Deserialize)]
pub struct PublishArgs {}

pub async fn publish(
    _args: Json<PublishArgs>,
    params: Path<BuildPathParams>,
    job_queue: Data<Addr<JobQueue>>,
    db: Data<Db>,
    req: HttpRequest,
) -> Result<HttpResponse, ApiError> {
    let build =
        lookup_authorized_build(&req, db.get_ref(), params.id, ClaimsScope::Publish).await?;

    let job = db.start_publish_job(params.id, build.repo.clone()).await?;
    job_queue.do_send(ProcessJobs(Some(build.repo)));

    respond_with_url(&job, &req, "show_publish_job", &[params.id.to_string()])
}

#[derive(Deserialize)]
pub struct BuildCheckPathParams {
    id: i32,
    check_name: String,
}

pub async fn get_check_job(
    args: Json<JobArgs>,
    params: Path<BuildCheckPathParams>,
    db: Data<Db>,
    req: HttpRequest,
) -> Result<HttpResponse, ApiError> {
    let build = lookup_authorized_build(&req, db.get_ref(), params.id, ClaimsScope::Build).await?;

    let checks = db.lookup_checks(build.id).await?;
    let check = checks
        .iter()
        .find(|check| check.check_name == params.check_name);

    if let Some(check) = check {
        let job = db.lookup_job(check.job_id, args.log_offset).await?;
        Ok(HttpResponse::Ok().json(job))
    } else {
        Err(ApiError::NotFound)
    }
}

pub async fn purge(
    params: Path<BuildPathParams>,
    db: Data<Db>,
    config: Data<Config>,
    req: HttpRequest,
) -> Result<HttpResponse, ApiError> {
    let build_repo_path = config.build_repo_base.join(params.id.to_string());
    lookup_authorized_build(&req, db.get_ref(), params.id, ClaimsScope::Build).await?;

    db.init_purge(params.id).await?;

    let res = fs::remove_dir_all(&build_repo_path);
    let build = db
        .finish_purge(
            params.id,
            match res {
                Ok(()) => None,
                Err(e) if e.kind() == io::ErrorKind::NotFound => None,
                Err(e) => Some(e.to_string()),
            },
        )
        .await?;

    respond_with_url(&build, &req, "show_build", &[params.id.to_string()])
}

#[derive(Deserialize)]
pub struct RepublishPathParams {
    repo: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RepublishArgs {
    app: String,
    endoflife: Option<String>,
    endoflife_rebase: Option<String>,
}

pub async fn republish(
    args: Json<RepublishArgs>,
    params: Path<RepublishPathParams>,
    job_queue: Data<Addr<JobQueue>>,
    db: Data<Db>,
    req: HttpRequest,
) -> Result<HttpResponse, ApiError> {
    req.has_token_claims("build", ClaimsScope::Republish)?;
    req.has_token_prefix(&args.app)?;
    req.has_token_repo(&params.repo)?;

    let job = db
        .start_republish_job(
            params.repo.clone(),
            args.app.clone(),
            args.endoflife.clone(),
            args.endoflife_rebase.clone(),
        )
        .await?;
    job_queue.do_send(ProcessJobs(Some(params.repo.clone())));

    respond_with_url(&job, &req, "show_job", &[job.id.to_string()])
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::HttpMessage;
    use chrono::NaiveDate;

    fn request_with_prefixes(prefixes: &[&str]) -> HttpRequest {
        let req = actix_web::test::TestRequest::default().to_http_request();
        req.extensions_mut().insert(Claims {
            name: None,
            sub: "build/1".to_string(),
            exp: i64::MAX,
            jti: None,
            scope: vec![ClaimsScope::Upload],
            prefixes: prefixes.iter().map(|prefix| prefix.to_string()).collect(),
            apps: Vec::new(),
            repos: vec!["".to_string()],
            branches: Vec::new(),
            token_type: None,
        });
        req
    }

    fn build_with_app_id(app_id: Option<&str>) -> Build {
        Build {
            id: 1,
            created: NaiveDate::from_ymd_opt(2026, 1, 1)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap(),
            repo_state: 0,
            repo_state_reason: None,
            published_state: 0,
            published_state_reason: None,
            commit_job_id: None,
            publish_job_id: None,
            repo: "stable".to_string(),
            extra_ids: Vec::new(),
            app_id: app_id.map(str::to_string),
            public_download: true,
            build_log_url: None,
            token_name: None,
            token_type: None,
        }
    }

    fn build_ref(ref_name: &str) -> BuildRef {
        BuildRef {
            id: 1,
            build_id: 1,
            ref_name: ref_name.to_string(),
            commit: "0123456789abcdef".to_string(),
            build_log_url: None,
        }
    }

    fn assert_not_enough_permissions(result: Result<(), ApiError>, expected: &str) {
        match result {
            Err(ApiError::NotEnoughPermissions(message)) => assert_eq!(message, expected),
            other => panic!("Expected NotEnoughPermissions({expected:?}), got {other:?}"),
        }
    }

    fn assert_bad_ref(result: Result<(), ApiError>, ref_name: &str) {
        match result {
            Err(ApiError::BadRequest(message)) => {
                assert_eq!(message, format!("Invalid ref_name {ref_name}"));
            }
            other => panic!("Expected BadRequest for {ref_name:?}, got {other:?}"),
        }
    }

    #[test]
    fn screenshot_ref_uses_build_app_id() {
        let req = request_with_prefixes(&["org.example.App"]);
        let build = build_with_app_id(Some("org.example.App"));

        validate_ref("screenshots/x86_64", &req, &build, &[]).unwrap();
    }

    #[test]
    fn screenshot_ref_rejects_nonmatching_build_app_id() {
        let req = request_with_prefixes(&["org.other.App"]);
        let build = build_with_app_id(Some("org.example.App"));

        assert_not_enough_permissions(
            validate_ref("screenshots/x86_64", &req, &build, &[]),
            "Id org.example.App not matching prefix in token",
        );
    }

    #[test]
    fn legacy_build_infers_app_id_from_same_arch_app_ref() {
        let req = request_with_prefixes(&["org.example.App"]);
        let build = build_with_app_id(None);
        let existing_refs = vec![build_ref("app/org.example.App/x86_64/stable")];

        validate_ref("screenshots/x86_64", &req, &build, &existing_refs).unwrap();
    }

    #[test]
    fn legacy_build_rejects_app_scoped_token_without_same_arch_app_ref() {
        let req = request_with_prefixes(&["org.example.App"]);
        let build = build_with_app_id(None);
        let existing_refs = vec![build_ref("app/org.example.App/aarch64/stable")];

        assert_not_enough_permissions(
            validate_ref("screenshots/x86_64", &req, &build, &existing_refs),
            "Screenshot refs require a build app_id or matching app ref for app-scoped tokens",
        );
    }

    #[test]
    fn legacy_screenshot_only_build_rejects_app_scoped_token() {
        let req = request_with_prefixes(&["org.example.App"]);
        let build = build_with_app_id(None);

        assert_not_enough_permissions(
            validate_ref("screenshots/x86_64", &req, &build, &[]),
            "Screenshot refs require a build app_id or matching app ref for app-scoped tokens",
        );
    }

    #[test]
    fn legacy_screenshot_only_build_allows_global_token() {
        let req = request_with_prefixes(&[]);
        let build = build_with_app_id(None);

        validate_ref("screenshots/x86_64", &req, &build, &[]).unwrap();
    }

    #[test]
    fn legacy_screenshot_only_build_allows_empty_prefix_token() {
        let req = request_with_prefixes(&[""]);
        let build = build_with_app_id(None);

        validate_ref("screenshots/x86_64", &req, &build, &[]).unwrap();
    }

    #[test]
    fn legacy_build_rejects_ambiguous_same_arch_app_refs() {
        let req = request_with_prefixes(&["org.example"]);
        let build = build_with_app_id(None);
        let existing_refs = vec![
            build_ref("app/org.example.App/x86_64/stable"),
            build_ref("app/org.example.Other/x86_64/stable"),
        ];

        assert_not_enough_permissions(
            validate_ref("screenshots/x86_64", &req, &build, &existing_refs),
            "Screenshot ref matches multiple app IDs",
        );
    }

    #[test]
    fn app_and_runtime_refs_keep_existing_prefix_behavior() {
        let req = request_with_prefixes(&["org.example.App"]);
        let build = build_with_app_id(None);

        validate_ref("app/org.example.App/x86_64/stable", &req, &build, &[]).unwrap();
        validate_ref(
            "runtime/org.example.App.Locale/x86_64/stable",
            &req,
            &build,
            &[],
        )
        .unwrap();
        assert_not_enough_permissions(
            validate_ref("app/org.other.App/x86_64/stable", &req, &build, &[]),
            "Id org.other.App not matching prefix in token",
        );
    }

    #[test]
    fn malformed_refs_keep_existing_bad_request_behavior() {
        let req = request_with_prefixes(&["org.example.App"]);
        let build = build_with_app_id(Some("org.example.App"));

        assert_bad_ref(
            validate_ref("screenshots/org.example.App/x86_64", &req, &build, &[]),
            "screenshots/org.example.App/x86_64",
        );
        assert_bad_ref(
            validate_ref("app/org.example.App/x86_64", &req, &build, &[]),
            "app/org.example.App/x86_64",
        );
        assert_bad_ref(
            validate_ref(
                "runtime/org.example.App.Locale/x86_64/stable/extra",
                &req,
                &build,
                &[],
            ),
            "runtime/org.example.App.Locale/x86_64/stable/extra",
        );
    }

    #[test]
    fn empty_prefix_subset_requires_global_parent() {
        let app = vec!["org.example.App".to_string()];

        assert!(!prefix_is_subset(&Some(Vec::new()), &app));
        assert!(prefix_is_subset(&Some(Vec::new()), &[]));
        assert!(prefix_is_subset(&Some(Vec::new()), &["".to_string()]));
        assert!(prefix_is_subset(&Some(app.clone()), &app));
    }

    #[test]
    fn token_subset_args_reject_unknown_fields() {
        let args = r#"{"name":"upload","sub":"build/1","scope":["upload"],"duration":60"#;

        assert!(serde_json::from_str::<TokenSubsetArgs>(&format!(
            r#"{args},"prefixes":["org.example.App"]}}"#
        ))
        .is_ok());
        assert!(serde_json::from_str::<TokenSubsetArgs>(&format!(
            r#"{args},"prefix":["org.example.App"]}}"#
        ))
        .unwrap_err()
        .to_string()
        .contains("unknown field `prefix`"));
    }

    #[test]
    fn offers_published_scratch_delta_for_deep_refs() {
        let dir = tempfile::tempdir().unwrap();
        let (repo, tree) = (dir.path().join("repo"), dir.path().join("tree"));
        let ostree = |args: &[&str]| {
            let output = std::process::Command::new("ostree")
                .arg(format!("--repo={}", repo.display()))
                .args(args)
                .output()
                .unwrap();
            assert!(output.status.success(), "{args:?}: {output:?}");
            String::from_utf8(output.stdout).unwrap().trim().to_string()
        };
        ostree(&["init", "--mode=archive"]);
        fs::create_dir_all(&tree).unwrap();
        let tree_arg = format!("--tree=dir={}", tree.display());
        let deep = "app/org.test.Deep/x86_64/stable";
        let deep_runtime = "runtime/org.test.Deep/x86_64/stable";
        let mut commits = HashMap::new();
        for ref_name in [
            deep,
            "app/org.test.Shallow/x86_64/stable",
            "app/org.test.NoDelta/x86_64/stable",
            deep_runtime,
        ] {
            fs::write(tree.join("file"), ref_name).unwrap();
            let commit = ostree(&["commit", "-b", ref_name, &tree_arg]);
            if !ref_name.contains("NoDelta") {
                ostree(&[
                    "static-delta",
                    "generate",
                    "--empty",
                    &format!("--to={commit}"),
                ]);
            }
            commits.insert(ref_name, commit);
        }
        let repoconfig: RepoConfig = serde_json::from_value(serde_json::json!({
            "path": repo,
            "subsets": {},
            "deltas": [
                {"id": ["org.test.Deep", "org.test.NoDelta", "org.test.Missing"], "depth": 2},
                {"id": ["org.test.Shallow"], "depth": 1},
            ],
        }))
        .unwrap();

        let bases = delta_bases_for_refs(
            &repoconfig,
            [
                deep,
                "app/org.test.Shallow/x86_64/stable",
                "app/org.test.NoDelta/x86_64/stable",
                "app/org.test.Missing/x86_64/stable",
                deep_runtime,
            ]
            .map(String::from)
            .to_vec(),
        );

        assert_eq!(
            bases,
            HashMap::from([deep, deep_runtime].map(|r| (r.to_string(), commits[r].clone())))
        );
    }

    #[test]
    fn delta_bases_only_for_refs_matching_token_prefix() {
        let req = request_with_prefixes(&["org.test.App"]);
        let refs = refs_matching_token(
            &req,
            [
                "app/org.test.App/x86_64/stable",
                "runtime/org.test.App.Debug/x86_64/stable",
                "app/org.test.AppSuffix/x86_64/stable",
                "runtime/org.other.App/x86_64/stable",
            ]
            .map(String::from)
            .to_vec(),
        );

        assert_eq!(
            refs,
            [
                "app/org.test.App/x86_64/stable",
                "runtime/org.test.App.Debug/x86_64/stable",
            ]
        );
    }
}
