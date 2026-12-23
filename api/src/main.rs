use std::{sync::Arc, time::Duration};

use sd01_api::{AppState, config::Config, repo::PgProductRepo, router, search::EsClient};
use sqlx::postgres::PgPoolOptions;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // `sd01-api healthcheck`: used by the Docker healthcheck. The image is distroless (no curl,
    // no shell), so the binary itself queries /api/health and exits with 0 or 1.
    if std::env::args().nth(1).as_deref() == Some("healthcheck") {
        std::process::exit(healthcheck().await);
    }

    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info,tower_http=info".into()))
        .init();

    let cfg = Config::from_env();

    // "Lazy" pool: the API starts even if Postgres does not answer yet; connections are
    // opened on the first request and reused afterwards.
    let pool = PgPoolOptions::new()
        .max_connections(10)
        .acquire_timeout(Duration::from_secs(3))
        .connect_lazy(&cfg.database_url)?;

    let state = AppState {
        products: Arc::new(PgProductRepo::new(pool.clone())),
        search: Arc::new(EsClient::new(&cfg.es_url, &cfg.es_index)),
    };

    let listener = tokio::net::TcpListener::bind(&cfg.bind_addr).await?;
    tracing::info!("API listening on http://{}", listener.local_addr()?);
    axum::serve(listener, router(state)).with_graceful_shutdown(shutdown_signal()).await?;

    pool.close().await;
    tracing::info!("API detenida");
    Ok(())
}

/// Ctrl+C locally or SIGTERM from `docker compose stop`: finish in-flight requests and exit.
async fn shutdown_signal() {
    let ctrl_c = async { tokio::signal::ctrl_c().await.ok() };
    #[cfg(unix)]
    let term = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("SIGTERM handler").recv().await
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<Option<()>>();
    tokio::select! { _ = ctrl_c => {}, _ = term => {} }
}

async fn healthcheck() -> i32 {
    let bind = Config::from_env().bind_addr;
    let port = bind.rsplit(':').next().unwrap_or("8000");
    let url = format!("http://127.0.0.1:{port}/api/health");
    let client = reqwest::Client::builder().timeout(Duration::from_secs(2)).build().expect("cliente HTTP");
    match client.get(&url).send().await {
        Ok(res) if res.status().is_success() => 0,
        Ok(res) => {
            eprintln!("{url}: HTTP {}", res.status());
            1
        }
        Err(e) => {
            eprintln!("{url}: {e}");
            1
        }
    }
}
