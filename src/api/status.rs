use actix_web::web::{Data, Path};
use actix_web::{HttpResponse, Result};

use std::env;

use crate::db::*;
use crate::errors::ApiError;
use crate::models::{Job, JobKind, JobStatus};

use super::build::JobPathParams;

struct JobStatusData {
    id: i32,
    kind: String,
    status: String,
    contents: String,
    results: String,
    log: String,
    finished: bool,
}

fn job_status_data(job: Job) -> JobStatusData {
    JobStatusData {
        id: job.id,
        kind: JobKind::from_db(job.kind).map_or("Unknown".to_string(), |k| format!("{k:?}")),
        status: JobStatus::from_db(job.status).map_or("Unknown".to_string(), |s| format!("{s:?}")),
        contents: job.contents,
        results: job.results.unwrap_or_default(),
        log: job.log,
        finished: job.status >= JobStatus::Ended as i16,
    }
}

fn escape_html(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#x27;"),
            _ => out.push(c),
        }
    }
    out
}

fn render_job(job: Job) -> String {
    let job = job_status_data(job);
    let refresh = if job.finished {
        ""
    } else {
        "  <meta http-equiv=\"refresh\" content=\"5\" >\n"
    };
    format!(
        r#"<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8" />
{refresh}  <title>Job {id}</title>
</head>
<body>
<h1>Job {id} - {kind}: {status}</h1>
<pre>{contents}</pre>
Output:
<pre>{log}</pre>
Results:
<pre>{results}</pre>
</body>
</html>
"#,
        id = job.id,
        kind = job.kind,
        status = job.status,
        contents = escape_html(&job.contents),
        log = escape_html(&job.log),
        results = escape_html(&job.results),
    )
}

pub async fn job_status(
    params: Path<JobPathParams>,
    db: Data<Db>,
) -> Result<HttpResponse, ApiError> {
    let s = render_job(db.lookup_job(params.id, None).await?);
    Ok(HttpResponse::Ok().content_type("text/html").body(s))
}

fn render_status(jobs: Vec<Job>) -> String {
    let jobs: String = jobs
        .into_iter()
        .map(job_status_data)
        .map(|job| {
            format!(
                "  <tr><td><a href=\"/status/{id}\">{id}</a></td><td>{kind}</td><td>{status}</td></tr>\n",
                id = job.id,
                kind = job.kind,
                status = job.status,
            )
        })
        .collect();
    format!(
        r#"<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8" />
  <meta http-equiv="refresh" content="5" >
  <title>Flat-manager status</title>
</head>
<body>
  flat-manager version: {version}<br>
  <h3>Active jobs</h3>
  <table>
{jobs}  </table>
</body>
</html>
"#,
        version = env!("CARGO_PKG_VERSION"),
    )
}

pub async fn status(db: Data<Db>) -> Result<HttpResponse, ApiError> {
    let s = render_status(db.list_active_jobs().await?);
    Ok(HttpResponse::Ok().content_type("text/html").body(s))
}
