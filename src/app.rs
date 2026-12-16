use actix::prelude::*;
use actix_service::Service;
use actix_web::dev::Server;
use actix_web::web::Data;
use actix_web::{self, middleware, web, App, HttpResponse, HttpServer};
use base64::{engine::general_purpose, Engine as _};
use std::io;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use crate::api;
use crate::api::repo::apply_extra_headers;
use crate::config::Config;
use crate::db::Db;
use crate::deltas::DeltaGenerator;
use crate::jobs::JobQueue;
use crate::logger::Logger;
use crate::metrics::Metrics;
use crate::tokens::TokenParser;
use crate::webhooks::WebhookQueue;
use crate::Pool;

fn load_gpg_key(
    maybe_gpg_homedir: &Option<String>,
    maybe_gpg_keys: &Option<Vec<String>>,
) -> io::Result<Option<String>> {
    match maybe_gpg_keys {
        Some(gpg_keys) => {
            let mut cmd = Command::new("gpg2");
            if let Some(gpg_homedir) = maybe_gpg_homedir {
                cmd.arg(format!("--homedir={gpg_homedir}"));
            }
            cmd.arg("--export").args(gpg_keys);

            let output = cmd.output()?;
            if output.status.success() {
                Ok(Some(general_purpose::STANDARD.encode(&output.stdout)))
            } else {
                Err(io::Error::other("gpg2 --export failed"))
            }
        }
        None => Ok(None),
    }
}

fn load_webhook_hmac_key(config: &Config) -> io::Result<Option<Vec<u8>>> {
    let Some(url) = &config.webhook_url else {
        if config.webhook_hmac_key_file.is_some() || config.webhook_hmac_key_inline.is_some() {
            return Err(io::Error::other(
                "webhook-url and webhook-hmac-key-file must be set together",
            ));
        }
        return Ok(None);
    };
    if config.webhook_hmac_key_file.is_none() && config.webhook_hmac_key_inline.is_none() {
        return Err(io::Error::other(
            "webhook-url needs webhook-hmac-key-file or webhook-hmac-key",
        ));
    }

    reqwest::Url::parse(url).map_err(|e| io::Error::other(format!("Invalid webhook-url: {e}")))?;
    if config.webhook_concurrency == 0 {
        return Err(io::Error::other("webhook-concurrency must be at least 1"));
    }
    if config.webhook_timeout_secs == 0 {
        return Err(io::Error::other("webhook-timeout-secs must be at least 1"));
    }

    let (name, encoded) = match (
        &config.webhook_hmac_key_file,
        &config.webhook_hmac_key_inline,
    ) {
        (Some(key_file), _) => (
            format!("webhook-hmac-key-file {key_file}"),
            std::fs::read_to_string(key_file).map_err(|e| {
                io::Error::other(format!(
                    "Failed to read webhook-hmac-key-file {key_file}: {e}"
                ))
            })?,
        ),
        (None, Some(inline)) => ("webhook-hmac-key".to_string(), inline.clone()),
        (None, None) => unreachable!(),
    };
    let key = general_purpose::STANDARD
        .decode(encoded.trim())
        .map_err(|e| io::Error::other(format!("Invalid {name}: {e}")))?;
    if key.is_empty() {
        return Err(io::Error::other(format!("Empty {name}")));
    }

    Ok(Some(key))
}

pub fn load_config<P: AsRef<Path>>(path: P) -> io::Result<Config> {
    let config_contents = std::fs::read_to_string(path)?;
    let mut config_data: Config =
        serde_json::from_str(&config_contents).map_err(io::Error::other)?;

    config_data.build_gpg_key_content =
        load_gpg_key(&config_data.gpg_homedir, &config_data.build_gpg_key)?;
    for (reponame, repoconfig) in &mut config_data.repos {
        reponame.clone_into(&mut repoconfig.name);
        repoconfig.gpg_key_content = load_gpg_key(&config_data.gpg_homedir, &repoconfig.gpg_key)?;
    }

    config_data.webhook_hmac_key = load_webhook_hmac_key(&config_data)?;

    if config_data.base_url.is_empty() {
        config_data.base_url = format!("http://{}:{}", config_data.host, config_data.port)
    }

    if let Ok(workers_str) = std::env::var("ACTIX_WORKERS") {
        if let Ok(workers) = workers_str.parse::<usize>() {
            config_data.workers = workers;
        }
    }

    Ok(config_data)
}

pub fn create_app(
    pool: Pool,
    config: &Arc<Config>,
    job_queue: Addr<JobQueue>,
    delta_generator: Addr<DeltaGenerator>,
    metrics: Arc<Metrics>,
    webhooks: Option<WebhookQueue>,
) -> Server {
    let c = config.clone();
    let secret = config.secret.clone();
    let repo_secret = config
        .repo_secret
        .as_ref()
        .unwrap_or_else(|| config.secret.as_ref())
        .clone();

    let db = Db {
        pool,
        metrics: Some(metrics.clone()),
    };

    let http_server = HttpServer::new(move || {
        App::new()
            .app_data(Data::new(job_queue.clone()))
            .app_data(Data::new(delta_generator.clone()))
            .app_data(Data::new((*c).clone()))
            .app_data(Data::new(db.clone()))
            .app_data(Data::new(metrics.clone()))
            .app_data(Data::new(webhooks.clone()))
            .wrap(Logger::default())
            .wrap(middleware::Compress::default())
            .service(
                web::scope("/api/v1")
                    .wrap(TokenParser::new(db.clone(), &c, &secret))
                    .service(
                        web::resource("/tokens/get_list")
                            .route(web::post().to(api::tokens::get_tokens)),
                    )
                    .service(
                        web::resource("/tokens/revoke")
                            .route(web::post().to(api::tokens::revoke_tokens)),
                    )
                    .service(web::resource("/token_subset").route(
                        web::post().to(|args, config, req| async move {
                            api::build::token_subset(args, config, req)
                        }),
                    ))
                    .service(
                        web::resource("/job/{id}")
                            .name("show_job")
                            .route(web::get().to(api::build::get_job)),
                    )
                    .service(
                        web::resource("/job/{id}/check/review")
                            .name("review_check")
                            .route(web::post().to(api::build::review_check)),
                    )
                    .service(
                        web::resource("/build")
                            .route(web::post().to(api::build::create_build))
                            .route(web::get().to(api::build::builds)),
                    )
                    .service(
                        web::resource("/build/{id}")
                            .name("show_build")
                            .route(web::get().to(api::build::get_build)),
                    )
                    .service(
                        web::resource("/build/{id}/extended")
                            .name("show_build_extended")
                            .route(web::get().to(api::build::get_build_extended)),
                    )
                    .service(
                        web::resource("/build/{id}/build_ref")
                            .route(web::post().to(api::build::create_build_ref)),
                    )
                    .service(
                        web::resource("/build/{id}/build_ref/{ref_id}")
                            .name("show_build_ref")
                            .route(web::get().to(api::build::get_build_ref)),
                    )
                    .service(
                        web::resource("/build/{id}/missing_objects")
                            .app_data(web::JsonConfig::default().limit(1024 * 1024 * 10))
                            .route(web::get().to(api::build::missing_objects)),
                    )
                    .service(
                        web::resource("/build/{id}/delta_bases")
                            .route(web::post().to(api::build::delta_bases)),
                    )
                    .service(
                        web::resource("/build/{id}/add_extra_ids")
                            .route(web::post().to(api::build::add_extra_ids)),
                    )
                    .service(
                        web::resource("/build/{id}/upload")
                            .route(web::post().to(api::build::upload)),
                    )
                    .service(
                        web::resource("/build/{id}/commit")
                            .name("show_commit_job")
                            .route(web::post().to(api::build::commit))
                            .route(web::get().to(api::build::get_commit_job)),
                    )
                    .service(
                        web::resource("/build/{id}/publish")
                            .name("show_publish_job")
                            .route(web::post().to(api::build::publish))
                            .route(web::get().to(api::build::get_publish_job)),
                    )
                    .service(
                        web::resource("/build/{id}/check/{check_name}/job")
                            .name("show_check_job")
                            .route(web::get().to(api::build::get_check_job)),
                    )
                    .service(
                        web::resource("/build/{id}/purge").route(web::post().to(api::build::purge)),
                    )
                    .service(
                        web::resource("/repo/{repo}/republish")
                            .route(web::post().to(api::build::republish)),
                    )
                    .service(
                        web::resource("/prune").route(web::post().to(api::prune::handle_prune)),
                    )
                    .service(
                        web::resource("/admin/webhooks/redeliver")
                            .route(web::post().to(api::webhooks::redeliver)),
                    ),
            )
            .service(
                web::scope("/repo")
                    .wrap(TokenParser::optional(db.clone(), &c, &repo_secret))
                    .wrap_fn(|req, srv| {
                        let fut = srv.call(req);
                        async move {
                            let mut resp = fut.await?.map_into_boxed_body();
                            apply_extra_headers(&mut resp);
                            Ok(resp)
                        }
                    })
                    .service(
                        web::resource("/{tail:.*}")
                            .name("repo")
                            .route(web::get().to(|config, req| async move {
                                api::repo::handle_repo(config, req)
                            }))
                            .route(web::head().to(|config, req| async move {
                                api::repo::handle_repo(config, req)
                            }))
                            .to(HttpResponse::MethodNotAllowed),
                    ),
            )
            .service(
                web::resource("/build-repo/{id}/{tail:.*}")
                    .wrap(TokenParser::optional(db.clone(), &c, &secret))
                    .route(web::get().to(api::repo::handle_build_repo))
                    .route(web::head().to(api::repo::handle_build_repo))
                    .to(HttpResponse::MethodNotAllowed),
            )
            .service(web::resource("/metrics").route(web::get().to(api::metrics::metrics)))
            .service(web::resource("/status").route(web::get().to(api::status::status)))
            .service(web::resource("/status/{id}").route(web::get().to(api::status::job_status)))
    });

    let bind_to = format!("{}:{}", config.host, config.port);
    let server = http_server
        .workers(config.workers)
        .bind(&bind_to)
        .unwrap()
        .disable_signals()
        .run();

    log::info!("Started http server: {}", bind_to);

    server
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn config(extra: &str) -> Config {
        serde_json::from_str(&format!(
            r#"{{
                "database-url": "postgres://example",
                "secret": "c2VjcmV0",
                "repos": {{}},
                "build-repo-base": "/tmp/build-repo"
                {extra}
            }}"#
        ))
        .unwrap()
    }

    fn webhook_config(key_file: &str, extra: &str) -> Config {
        config(&format!(
            r#","webhook-url": "https://example.org/hook", "webhook-hmac-key-file": {key_file:?} {extra}"#
        ))
    }

    fn key_file(contents: &str) -> tempfile::NamedTempFile {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(contents.as_bytes()).unwrap();
        file
    }

    fn load_error(config: &Config) -> String {
        load_webhook_hmac_key(config).unwrap_err().to_string()
    }

    #[test]
    fn webhook_key_is_not_loaded_when_webhooks_are_off() {
        assert_eq!(load_webhook_hmac_key(&config("")).unwrap(), None);
    }

    #[test]
    fn webhook_url_and_key_must_be_set_together() {
        let url_only = config(r#","webhook-url": "https://example.org/hook""#);
        assert_eq!(
            load_error(&url_only),
            "webhook-url needs webhook-hmac-key-file or webhook-hmac-key"
        );

        for extra in [
            r#","webhook-hmac-key-file": "/nonexistent""#,
            r#","webhook-hmac-key": "c2VjcmV0""#,
        ] {
            assert_eq!(
                load_error(&config(extra)),
                "webhook-url and webhook-hmac-key-file must be set together"
            );
        }
    }

    #[test]
    fn webhook_key_is_decoded_from_inline_config() {
        let config = config(
            r#","webhook-url": "https://example.org/hook", "webhook-hmac-key": "ZmxhdC1tYW5hZ2VyLXdlYmhvb2stdGVzdC1zZWNyZXQ=""#,
        );

        assert_eq!(
            load_webhook_hmac_key(&config).unwrap().unwrap(),
            b"flat-manager-webhook-test-secret"
        );
    }

    #[test]
    fn webhook_key_file_wins_over_inline_config() {
        let file = key_file("c2VjcmV0");
        let config = webhook_config(
            file.path().to_str().unwrap(),
            r#","webhook-hmac-key": "b3RoZXItc2VjcmV0""#,
        );

        assert_eq!(load_webhook_hmac_key(&config).unwrap().unwrap(), b"secret");
    }

    #[test]
    fn webhook_inline_key_must_be_base64() {
        for inline in ["not base64!", ""] {
            let config = config(&format!(
                r#","webhook-url": "https://example.org/hook", "webhook-hmac-key": "{inline}""#
            ));

            assert!(load_webhook_hmac_key(&config).is_err(), "{inline:?}");
        }
    }

    #[test]
    fn webhook_key_is_decoded_from_base64_file() {
        let file = key_file("ZmxhdC1tYW5hZ2VyLXdlYmhvb2stdGVzdC1zZWNyZXQ=\n");
        let config = webhook_config(file.path().to_str().unwrap(), "");

        assert_eq!(
            load_webhook_hmac_key(&config).unwrap().unwrap(),
            b"flat-manager-webhook-test-secret"
        );
    }

    #[test]
    fn webhook_key_file_must_hold_a_base64_key() {
        for contents in ["not base64!", "", "\n"] {
            let file = key_file(contents);
            let config = webhook_config(file.path().to_str().unwrap(), "");

            assert!(load_webhook_hmac_key(&config).is_err(), "{contents:?}");
        }

        let config = webhook_config("/nonexistent/hmac-key", "");
        assert!(load_error(&config).contains("Failed to read webhook-hmac-key-file"));
    }

    #[test]
    fn webhook_settings_are_validated() {
        let file = key_file("c2VjcmV0");
        let path = file.path().to_str().unwrap();

        let config = config(&format!(
            r#","webhook-url": "not a url", "webhook-hmac-key-file": {path:?}"#
        ));
        assert!(load_error(&config).contains("Invalid webhook-url"));

        let config = webhook_config(path, r#","webhook-concurrency": 0"#);
        assert_eq!(
            load_error(&config),
            "webhook-concurrency must be at least 1"
        );

        let config = webhook_config(path, r#","webhook-timeout-secs": 0"#);
        assert_eq!(
            load_error(&config),
            "webhook-timeout-secs must be at least 1"
        );

        let config = webhook_config(path, r#","webhook-concurrency": 2"#);
        assert_eq!(load_webhook_hmac_key(&config).unwrap().unwrap(), b"secret");
    }
}
