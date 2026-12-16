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

#[cfg(test)]
mod tests {
    use super::*;

    fn job(id: i32, kind: i16, status: JobStatus, log: &str) -> Job {
        Job {
            id,
            kind,
            status: status as i16,
            contents: "{\"refs\": \"<b>\"}".to_string(),
            results: Some("<i>".to_string()),
            log: log.to_string(),
            start_after: None,
            repo: None,
        }
    }

    #[test]
    fn job_page_escapes_job_output() {
        let page = render_job(job(
            7,
            JobKind::Commit.to_db(),
            JobStatus::Started,
            "<script>alert('x')</script> & more",
        ));

        assert!(page.contains("<h1>Job 7 - Commit: Started</h1>"));
        assert!(!page.contains("<script>"));
        assert!(page
            .contains("<pre>&lt;script&gt;alert(&#x27;x&#x27;)&lt;/script&gt; &amp; more</pre>"));
        assert!(page.contains("<pre>{&quot;refs&quot;: &quot;&lt;b&gt;&quot;}</pre>"));
        assert!(page.contains("<pre>&lt;i&gt;</pre>"));
    }

    #[test]
    fn job_page_refreshes_until_job_finishes() {
        for (status, refreshes) in [
            (JobStatus::New, true),
            (JobStatus::Started, true),
            (JobStatus::Ended, false),
            (JobStatus::Broken, false),
        ] {
            let page = render_job(job(1, JobKind::Publish.to_db(), status, ""));
            assert_eq!(page.contains("http-equiv=\"refresh\""), refreshes);
        }
    }

    #[test]
    fn status_page_lists_active_jobs() {
        let page = render_status(vec![
            job(3, JobKind::Commit.to_db(), JobStatus::New, ""),
            job(5, 99, JobStatus::Started, ""),
        ]);

        assert!(page
            .contains("<tr><td><a href=\"/status/3\">3</a></td><td>Commit</td><td>New</td></tr>"));
        assert!(page.contains(
            "<tr><td><a href=\"/status/5\">5</a></td><td>Unknown</td><td>Started</td></tr>"
        ));
        assert!(page.contains(env!("CARGO_PKG_VERSION")));
    }
}
