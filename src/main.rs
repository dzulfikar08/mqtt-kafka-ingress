#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cfg = mqtt_kafka_ingress::config::from_env()?;
    mqtt_kafka_ingress::server::init_logging(cfg.log_json);
    mqtt_kafka_ingress::server::run(cfg).await
}
