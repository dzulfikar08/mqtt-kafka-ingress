//! Against a real Kafka when KAFKA_BROKERS is set (CI starts one); the dead-broker test
//! needs none.

use mqtt_kafka_ingress::{config, conn::Shared, server};
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::{Headers, Message};
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use rumqttc::{AsyncClient, ConnectReturnCode, Event, MqttOptions, Packet, QoS};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;

const PARTITIONS: i32 = 6;

fn brokers() -> Option<String> {
    std::env::var("KAFKA_BROKERS").ok()
}

async fn start(vars: &[(&str, &str)]) -> (SocketAddr, Arc<Shared>) {
    let m: HashMap<String, String> = vars
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    let cfg = config::from(|k| m.get(k).cloned()).unwrap();
    let mqtt = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = mqtt.local_addr().unwrap();
    let s = Arc::new(Shared::new(cfg.clone(), server::producer(&cfg).unwrap()));
    tokio::spawn(server::serve(mqtt, http, s.clone()));
    (addr, s)
}

async fn topic(brokers: &str) -> String {
    let name = format!("ingress-test-{}-{}", std::process::id(), rand_suffix());
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .unwrap();
    let r = admin
        .create_topics(
            &[NewTopic::new(&name, PARTITIONS, TopicReplication::Fixed(1))],
            &AdminOptions::new().operation_timeout(Some(Duration::from_secs(10))),
        )
        .await
        .unwrap();
    r[0].as_ref().unwrap();
    name
}

fn rand_suffix() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos()
        % 1_000_000
}

struct Record {
    partition: i32,
    key: Option<String>,
    gateway: Option<String>,
    payload: String,
}

fn read_all(brokers: &str, topic: &str, want: usize) -> Vec<Record> {
    let c: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", format!("{topic}-check"))
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    let mut tpl = TopicPartitionList::new();
    for p in 0..PARTITIONS {
        tpl.add_partition_offset(topic, p, Offset::Beginning)
            .unwrap();
    }
    c.assign(&tpl).unwrap();
    let mut out = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(30);
    while out.len() < want && Instant::now() < deadline {
        if let Some(m) = c.poll(Duration::from_millis(200)) {
            let m = m.unwrap();
            let gateway = m.headers().and_then(|h| {
                h.iter()
                    .find(|x| x.key == "gateway")
                    .and_then(|x| x.value.map(|v| String::from_utf8_lossy(v).into_owned()))
            });
            out.push(Record {
                partition: m.partition(),
                key: m.key().map(|k| String::from_utf8_lossy(k).into_owned()),
                gateway,
                payload: String::from_utf8_lossy(m.payload().unwrap_or_default()).into_owned(),
            });
        }
    }
    out
}

/// Kafka's Java client partitioner: murmur2 of the key, sign bit cleared.
fn java_partition(key: &[u8], n: i32) -> i32 {
    let (seed, m) = (0x9747_b28c_u32, 0x5bd1_e995_u32);
    let len = key.len();
    let mut h = seed ^ len as u32;
    for c in key.chunks_exact(4) {
        let mut k = u32::from_le_bytes(c.try_into().unwrap());
        k = k.wrapping_mul(m);
        k ^= k >> 24;
        k = k.wrapping_mul(m);
        h = h.wrapping_mul(m) ^ k;
    }
    let tail = &key[len & !3..];
    if tail.len() == 3 {
        h ^= (tail[2] as u32) << 16;
    }
    if tail.len() >= 2 {
        h ^= (tail[1] as u32) << 8;
    }
    if !tail.is_empty() {
        h ^= tail[0] as u32;
        h = h.wrapping_mul(m);
    }
    h ^= h >> 13;
    h = h.wrapping_mul(m);
    h ^= h >> 15;
    ((h & 0x7fff_ffff) % n as u32) as i32
}

fn sensorgrid_vars<'a>(brokers: &'a str, route: &'a str) -> Vec<(&'a str, &'a str)> {
    vec![
        ("KAFKA_BROKERS", brokers),
        ("ROUTES", route),
        ("KEY_FROM", "json:senderId"),
        ("KEY_UPPERCASE", "true"),
        ("KEY_HEX_LEN", "8"),
        ("HEADERS", "gateway=topic:1"),
        ("LISTEN", "127.0.0.1:0"),
        ("HTTP_LISTEN", "127.0.0.1:0"),
    ]
}

/// Publishes and counts acks until `want` arrive or `wait` passes.
async fn publish_all(
    addr: SocketAddr,
    id: &str,
    msgs: Vec<(String, QoS, String)>,
    want_acks: usize,
    wait: Duration,
) -> (usize, Vec<Event>) {
    let mut o = MqttOptions::new(id, addr.ip().to_string(), addr.port());
    o.set_keep_alive(Duration::from_secs(30));
    let (client, mut ev) = AsyncClient::new(o, 1000);
    tokio::spawn(async move {
        for (t, q, p) in msgs {
            client.publish(t, q, false, p).await.unwrap();
        }
        std::future::pending::<()>().await; // keep the client alive
    });
    let mut acks = 0;
    let mut seen = Vec::new();
    let deadline = tokio::time::Instant::now() + wait;
    while acks < want_acks {
        match tokio::time::timeout_at(deadline, ev.poll()).await {
            Err(_) => break,
            Ok(Err(e)) => {
                seen.push(Event::Outgoing(rumqttc::Outgoing::Disconnect));
                eprintln!("client: {e}");
                break;
            }
            Ok(Ok(e)) => {
                if matches!(e, Event::Incoming(Packet::PubAck(_) | Packet::PubComp(_))) {
                    acks += 1;
                }
                seen.push(e);
            }
        }
    }
    (acks, seen)
}

#[tokio::test(flavor = "multi_thread")]
async fn telegrams_reach_kafka_keyed_in_order_then_acked() {
    let Some(b) = brokers() else {
        eprintln!("KAFKA_BROKERS not set; skipped");
        return;
    };
    let t = topic(&b).await;
    let route = format!("gateways/+/telegrams={t}");
    let (addr, s) = start(&sensorgrid_vars(&b, &route)).await;

    // 40 devices x 25 telegrams, QoS 1, from two gateways; plus unkeyable and unrouted ones.
    let mut msgs = Vec::new();
    for seq in 0..25 {
        for d in 0..40 {
            let gw = if d % 2 == 0 { "gw-a" } else { "gw-b" };
            msgs.push((
                format!("gateways/{gw}/telegrams"),
                QoS::AtLeastOnce,
                format!(r#"{{"senderId":"{:08x}","seq":{seq}}}"#, 0x0181_a200 + d),
            ));
        }
    }
    msgs.push((
        "gateways/gw-a/telegrams".into(),
        QoS::AtLeastOnce,
        "not json".into(),
    ));
    msgs.push(("elsewhere/x".into(), QoS::AtLeastOnce, "{}".into()));
    let (acks, _) = publish_all(addr, "it-1", msgs, 1002, Duration::from_secs(30)).await;
    assert_eq!(acks, 1002);
    // Every ack came after Kafka had the record.
    let m = &s.metrics;
    use std::sync::atomic::Ordering::Relaxed;
    assert_eq!(m.produced.load(Relaxed), 1001);
    assert_eq!(m.unrouted.load(Relaxed), 1);

    let recs = read_all(&b, &t, 1001);
    assert_eq!(recs.len(), 1001);
    let mut last_seq: HashMap<String, i64> = HashMap::new();
    let mut unkeyed = 0;
    for r in &recs {
        let Some(k) = &r.key else {
            unkeyed += 1;
            assert_eq!(r.payload, "not json");
            continue;
        };
        assert_eq!(k, &k.to_uppercase());
        assert_eq!(
            r.partition,
            java_partition(k.as_bytes(), PARTITIONS),
            "key {k}"
        );
        let d = u32::from_str_radix(k, 16).unwrap() - 0x0181_a200;
        assert_eq!(
            r.gateway.as_deref(),
            Some(if d % 2 == 0 { "gw-a" } else { "gw-b" })
        );
        let v: serde_json::Value = serde_json::from_str(&r.payload).unwrap();
        let seq = v["seq"].as_i64().unwrap();
        // Within a partition, each device's telegrams are in the order they were sent.
        let prev = last_seq.insert(k.clone(), seq);
        assert_eq!(prev.map_or(0, |p| p + 1), seq, "device {k} out of order");
    }
    assert_eq!(unkeyed, 1);
    assert_eq!(last_seq.len(), 40);
    s.shutdown.cancel();
}

#[tokio::test(flavor = "multi_thread")]
async fn qos2_and_refusals() {
    let Some(b) = brokers() else {
        return;
    };
    let t = topic(&b).await;
    let route = format!("gateways/+/telegrams={t}");
    let dir = std::env::temp_dir().join(format!("ingress-users-{}", rand_suffix()));
    // sha256("secret")
    std::fs::write(
        &dir,
        "gw:2bb80d537b1da3e38bd30361aa855686bde0eacd7162fef6a25fe97bf527a25b\n",
    )
    .unwrap();
    let mut vars = sensorgrid_vars(&b, &route);
    let path = dir.to_string_lossy().into_owned();
    vars.push(("USERS_FILE", &path));
    let (addr, _s) = start(&vars).await;

    // Wrong password: CONNACK 4.
    let mut o = MqttOptions::new("bad", addr.ip().to_string(), addr.port());
    o.set_credentials("gw", "wrong");
    let (_c, mut ev) = AsyncClient::new(o, 10);
    match ev.poll().await {
        Err(rumqttc::ConnectionError::ConnectionRefused(code)) => {
            assert_eq!(code, ConnectReturnCode::BadUserNamePassword)
        }
        other => panic!("{other:?}"),
    }

    // Right password: QoS 2 completes, SUBSCRIBE is refused.
    let mut o = MqttOptions::new("good", addr.ip().to_string(), addr.port());
    o.set_credentials("gw", "secret");
    let (c, mut ev) = AsyncClient::new(o, 10);
    c.subscribe("gateways/#", QoS::AtLeastOnce).await.unwrap();
    c.publish(
        "gateways/gw-1/telegrams",
        QoS::ExactlyOnce,
        false,
        r#"{"senderId":"0181a2b3"}"#,
    )
    .await
    .unwrap();
    let (mut comp, mut suback) = (false, None);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while !(comp && suback.is_some()) {
        match tokio::time::timeout_at(deadline, ev.poll())
            .await
            .unwrap()
            .unwrap()
        {
            Event::Incoming(Packet::PubComp(_)) => comp = true,
            Event::Incoming(Packet::SubAck(s)) => suback = Some(s.return_codes),
            _ => {}
        }
    }
    assert_eq!(suback.unwrap(), [rumqttc::SubscribeReasonCode::Failure]);
    let recs = read_all(&b, &t, 1);
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].key.as_deref(), Some("0181A2B3"));
    let _ = std::fs::remove_file(dir);
}

/// Kafka unreachable: the publish is never acknowledged, and the connection is closed,
/// so the client keeps the message and sends it again.
#[tokio::test(flavor = "multi_thread")]
async fn no_ack_when_kafka_does_not_take_it() {
    let (addr, s) = start(&[
        ("KAFKA_BROKERS", "127.0.0.1:1"),
        ("ROUTES", "gateways/+/telegrams=t"),
        ("KAFKA_CONFIG", "message.timeout.ms=1500"),
        ("LISTEN", "127.0.0.1:0"),
        ("HTTP_LISTEN", "127.0.0.1:0"),
    ])
    .await;
    let msgs = vec![(
        "gateways/gw/telegrams".to_string(),
        QoS::AtLeastOnce,
        "{}".to_string(),
    )];
    let (acks, seen) = publish_all(addr, "dead", msgs, 1, Duration::from_secs(8)).await;
    assert_eq!(acks, 0);
    // The ingress closed the connection after the delivery timed out.
    assert!(
        seen.iter()
            .any(|e| matches!(e, Event::Outgoing(rumqttc::Outgoing::Disconnect))),
        "{seen:?}"
    );
    use std::sync::atomic::Ordering::Relaxed;
    assert_eq!(s.metrics.produce_failed.load(Relaxed), 1);
    assert!(!s.metrics.kafka_ready.load(Relaxed));
}
