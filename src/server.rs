//! The listeners: MQTT, and HTTP for /metrics, /ready and /live.

use crate::config::Config;
use crate::conn::{self, Shared};
use axum::{Router, extract::State, http::StatusCode, routing::get};
use rdkafka::ClientConfig;
use rdkafka::producer::{FutureProducer, Producer};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio_util::task::TaskTracker;
use tracing::{error, info, warn};

pub fn init_logging(json: bool) {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| "info,rdkafka=warn".into());
    let b = tracing_subscriber::fmt().with_env_filter(filter);
    if json {
        b.json().init();
    } else {
        b.init();
    }
}

pub fn producer(cfg: &Config) -> anyhow::Result<FutureProducer> {
    let mut c = ClientConfig::new();
    for (k, v) in &cfg.kafka {
        c.set(k, v);
    }
    Ok(c.create()?)
}

/// Binds both listeners, then serves until SIGINT or SIGTERM.
pub async fn run(cfg: Config) -> anyhow::Result<()> {
    let mqtt = TcpListener::bind(cfg.listen).await?;
    let http = TcpListener::bind(cfg.http_listen).await?;
    let shared = Arc::new(Shared::new(cfg.clone(), producer(&cfg)?));
    let s = shared.clone();
    tokio::spawn(async move {
        shutdown_signal().await;
        info!("shutting down: no new connections, sending the acks still due");
        s.shutdown.cancel();
    });
    serve(mqtt, http, shared).await
}

/// Serves on listeners already bound, until `shared.shutdown` is cancelled.
pub async fn serve(mqtt: TcpListener, http: TcpListener, s: Arc<Shared>) -> anyhow::Result<()> {
    info!(
        mqtt = %mqtt.local_addr()?, http = %http.local_addr()?,
        routes = ?s.cfg.routes.iter().map(|r| format!("{} -> {}", r.filter, r.kafka_topic)).collect::<Vec<_>>(),
        "listening"
    );
    tokio::spawn(watch_kafka(s.clone()));
    let app = Router::new()
        .route(
            "/metrics",
            get(|State(s): State<Arc<Shared>>| async move { s.metrics.render() }),
        )
        .route(
            "/ready",
            get(|State(s): State<Arc<Shared>>| async move {
                if s.metrics.kafka_ready.load(Relaxed) && !s.shutdown.is_cancelled() {
                    (StatusCode::OK, "ready\n")
                } else {
                    (StatusCode::SERVICE_UNAVAILABLE, "not ready\n")
                }
            }),
        )
        .route("/live", get(|| async { "ok\n" }))
        .with_state(s.clone());
    let stop = s.shutdown.clone();
    let http_task = tokio::spawn(async move {
        axum::serve(http, app)
            .with_graceful_shutdown(stop.cancelled_owned())
            .await
    });

    let slots = Arc::new(Semaphore::new(s.cfg.max_connections));
    let tasks = TaskTracker::new();
    loop {
        let (stream, peer) = tokio::select! {
            _ = s.shutdown.cancelled() => break,
            r = mqtt.accept() => match r {
                Ok(x) => x,
                Err(e) => {
                    // Out of file descriptors and the like: wait, don't exit.
                    warn!("accept: {e}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            },
        };
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            s.metrics.connects_refused.fetch_add(1, Relaxed);
            warn!(%peer, "MAX_CONNECTIONS reached; closed");
            continue;
        };
        let s = s.clone();
        tasks.spawn(async move {
            conn::serve(stream, peer, s).await;
            drop(slot);
        });
    }
    drop(mqtt);
    tasks.close();
    if tokio::time::timeout(s.cfg.drain_timeout + Duration::from_secs(5), tasks.wait())
        .await
        .is_err()
    {
        warn!("connections still open after the drain timeout");
    }
    let p = s.producer.clone();
    let flushed = tokio::task::spawn_blocking(move || p.flush(Duration::from_secs(10))).await?;
    if let Err(e) = flushed {
        error!("Kafka flush: {e}");
    }
    http_task.await??;
    info!("stopped");
    Ok(())
}

/// Ready while every routed topic is in Kafka's metadata, checked every 5 s.
async fn watch_kafka(s: Arc<Shared>) {
    let topics: Vec<String> = s.cfg.routes.iter().map(|r| r.kafka_topic.clone()).collect();
    let mut was = None;
    while !s.shutdown.is_cancelled() {
        let p = s.producer.clone();
        let t = topics.clone();
        let ok = tokio::task::spawn_blocking(move || -> Result<(), String> {
            let md = p
                .client()
                .fetch_metadata(None, Duration::from_secs(5))
                .map_err(|e| e.to_string())?;
            for name in &t {
                match md.topics().iter().find(|x| x.name() == name) {
                    Some(x) if x.error().is_none() && !x.partitions().is_empty() => {}
                    _ => return Err(format!("topic {name} not found")),
                }
            }
            Ok(())
        })
        .await
        .unwrap_or_else(|e| Err(e.to_string()));
        s.metrics.kafka_ready.store(ok.is_ok(), Relaxed);
        if was.as_ref() != Some(&ok) {
            match &ok {
                Ok(()) => info!("Kafka reachable, every routed topic exists"),
                Err(e) => warn!("not ready: {e}"),
            }
            was = Some(ok);
        }
        tokio::select! {
            _ = s.shutdown.cancelled() => break,
            _ = tokio::time::sleep(Duration::from_secs(5)) => {}
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("SIGTERM handler");
        tokio::select! {
            _ = ctrl_c => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = ctrl_c.await;
}
