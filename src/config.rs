//! Settings, all from environment variables (README, "Configuration").

use crate::route::{HeaderRule, KeyFrom, KeyRule, Route};
use anyhow::{Context, bail};
use std::{collections::HashMap, net::SocketAddr, time::Duration};

#[derive(Debug, Clone)]
pub struct Config {
    pub listen: SocketAddr,
    pub http_listen: SocketAddr,
    pub routes: Vec<Route>,
    pub key: KeyRule,
    pub headers: Vec<HeaderRule>,
    /// Kafka producer settings (librdkafka names), defaults overridden by KAFKA_CONFIG.
    pub kafka: Vec<(String, String)>,
    /// PUBLISHes read from one connection whose acknowledgement is still pending. When
    /// it's reached, the connection isn't read until an ack goes out (TCP back-pressure).
    pub max_inflight: usize,
    pub max_packet: usize,
    pub max_connections: usize,
    /// user -> SHA-256 of the password. Empty: no authentication.
    pub users: HashMap<String, [u8; 32]>,
    pub connect_timeout: Duration,
    pub drain_timeout: Duration,
    pub log_json: bool,
}

pub fn from_env() -> anyhow::Result<Config> {
    from(|k| std::env::var(k).ok())
}

pub fn from(get: impl Fn(&str) -> Option<String>) -> anyhow::Result<Config> {
    let var = |k: &str, d: &str| get(k).unwrap_or_else(|| d.to_owned());
    let num = |k: &str, d: usize| -> anyhow::Result<usize> {
        match get(k) {
            None => Ok(d),
            Some(v) => v
                .parse()
                .with_context(|| format!("{k}={v} is not a number")),
        }
    };
    let Some(brokers) = get("KAFKA_BROKERS") else {
        bail!("KAFKA_BROKERS must be set (host:port,...)");
    };

    let routes = var("ROUTES", "")
        .split(';')
        .filter(|r| !r.trim().is_empty())
        .map(|r| {
            let (filter, topic) = r
                .split_once('=')
                .with_context(|| format!("route {r:?} is not <mqtt filter>=<kafka topic>"))?;
            let filter = filter.trim();
            validate_filter(filter)?;
            Ok(Route {
                filter: filter.to_owned(),
                kafka_topic: topic.trim().to_owned(),
            })
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    if routes.is_empty() {
        bail!("ROUTES must name at least one route: <mqtt filter>=<kafka topic>[;...]");
    }

    let from = match var("KEY_FROM", "none").as_str() {
        "none" => KeyFrom::None,
        v => match v.split_once(':') {
            Some(("json", f)) if !f.is_empty() => KeyFrom::Json(f.to_owned()),
            Some(("topic", i)) => KeyFrom::Topic(i.parse().context("KEY_FROM topic:<level>")?),
            _ => bail!("KEY_FROM={v}: none, json:<field> or topic:<level>"),
        },
    };
    let key = KeyRule {
        from,
        uppercase: flag(get("KEY_UPPERCASE"))?,
        hex_len: get("KEY_HEX_LEN")
            .map(|v| v.parse().context("KEY_HEX_LEN"))
            .transpose()?,
    };

    let headers = var("HEADERS", "")
        .split(',')
        .filter(|h| !h.trim().is_empty())
        .map(|h| {
            let parse = || {
                let (name, src) = h.split_once('=')?;
                let level = src.trim().strip_prefix("topic:")?.parse().ok()?;
                Some(HeaderRule {
                    name: name.trim().to_owned(),
                    topic_level: level,
                })
            };
            parse().with_context(|| format!("header {h:?} is not <name>=topic:<level>"))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;

    let mut kafka: Vec<(String, String)> = [
        ("bootstrap.servers", brokers.as_str()),
        // Idempotent: retries can't duplicate or reorder; implies acks=all.
        ("enable.idempotence", "true"),
        ("acks", "all"),
        // Measured (README, "Benchmarks"): 1 ms took the median publish-to-Kafka time
        // from 8 to 3 ms against 5 ms, with the same CPU, up to 40,000 publishes/s.
        ("linger.ms", "1"),
        // Java's partitioner (murmur2 of the key), so a key lands where Kafka's own
        // clients and Kafka Streams would put it. librdkafka's default is CRC32.
        ("partitioner", "murmur2_random"),
        // After this, a send fails and the connection is closed without its ack.
        ("message.timeout.ms", "30000"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v.to_owned()))
    .collect();
    for kv in var("KAFKA_CONFIG", "")
        .split(',')
        .filter(|s| !s.trim().is_empty())
    {
        let (k, v) = kv
            .split_once('=')
            .with_context(|| format!("KAFKA_CONFIG entry {kv:?} is not key=value"))?;
        let k = k.trim().to_owned();
        kafka.retain(|(old, _)| *old != k);
        kafka.push((k, v.trim().to_owned()));
    }

    let mut users = HashMap::new();
    if let Some(path) = get("USERS_FILE") {
        let text = std::fs::read_to_string(&path).with_context(|| format!("USERS_FILE {path}"))?;
        for (n, line) in text.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let (user, hash) = line
                .split_once(':')
                .with_context(|| format!("{path}:{}: not <user>:<sha256 hex>", n + 1))?;
            let mut h = [0u8; 32];
            hex::decode_to_slice(hash.trim(), &mut h)
                .with_context(|| format!("{path}:{}: not a SHA-256 in hex", n + 1))?;
            users.insert(user.to_owned(), h);
        }
        if users.is_empty() {
            bail!("USERS_FILE {path} has no users");
        }
    }

    Ok(Config {
        listen: var("LISTEN", "0.0.0.0:1883").parse().context("LISTEN")?,
        http_listen: var("HTTP_LISTEN", "0.0.0.0:9090")
            .parse()
            .context("HTTP_LISTEN")?,
        routes,
        key,
        headers,
        kafka,
        max_inflight: num("MAX_INFLIGHT", 1000)?.max(1),
        max_packet: num("MAX_PACKET", 64 * 1024)?,
        max_connections: num("MAX_CONNECTIONS", 10_000)?,
        users,
        connect_timeout: Duration::from_secs(num("CONNECT_TIMEOUT_S", 10)? as u64),
        drain_timeout: Duration::from_secs(num("DRAIN_TIMEOUT_S", 30)? as u64),
        log_json: var("LOG_FORMAT", "text") == "json",
    })
}

fn flag(v: Option<String>) -> anyhow::Result<bool> {
    match v.as_deref() {
        None | Some("0" | "false" | "") => Ok(false),
        Some("1" | "true") => Ok(true),
        Some(v) => bail!("expected true or false, got {v}"),
    }
}

fn validate_filter(f: &str) -> anyhow::Result<()> {
    let levels: Vec<_> = f.split('/').collect();
    for (i, l) in levels.iter().enumerate() {
        let bad = (l.contains('#') && (*l != "#" || i + 1 != levels.len()))
            || (l.contains('+') && *l != "+");
        if bad {
            bail!("MQTT filter {f:?}: + and # must be whole levels, # only last");
        }
    }
    if f.is_empty() {
        bail!("empty MQTT filter");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(vars: &[(&str, &str)]) -> anyhow::Result<Config> {
        let m: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        from(|k| m.get(k).cloned())
    }

    #[test]
    fn sensorgrid_setup() {
        let c = cfg(&[
            ("KAFKA_BROKERS", "kafka:9092"),
            ("ROUTES", "gateways/+/telegrams=sensorgrid.telegrams"),
            ("KEY_FROM", "json:senderId"),
            ("KEY_UPPERCASE", "true"),
            ("KEY_HEX_LEN", "8"),
            ("HEADERS", "gateway=topic:1"),
            ("KAFKA_CONFIG", "linger.ms=10, compression.type=lz4"),
        ])
        .unwrap();
        assert_eq!(c.routes[0].kafka_topic, "sensorgrid.telegrams");
        assert_eq!(c.key.from, KeyFrom::Json("senderId".into()));
        assert_eq!(c.headers[0].topic_level, 1);
        let get = |k: &str| {
            c.kafka
                .iter()
                .find(|(n, _)| n == k)
                .map(|(_, v)| v.as_str())
        };
        assert_eq!(get("linger.ms"), Some("10"));
        assert_eq!(get("compression.type"), Some("lz4"));
        assert_eq!(get("enable.idempotence"), Some("true"));
        assert_eq!(c.max_inflight, 1000);
    }

    #[test]
    fn refuses_bad_settings() {
        assert!(cfg(&[("ROUTES", "a=b")]).is_err());
        assert!(cfg(&[("KAFKA_BROKERS", "k:9092")]).is_err());
        let base = [("KAFKA_BROKERS", "k:9092")];
        for routes in ["a/#/b=t", "a/x+=t", "no-equals", "=t"] {
            let mut v = base.to_vec();
            v.push(("ROUTES", routes));
            assert!(cfg(&v).is_err(), "{routes}");
        }
        let mut v = base.to_vec();
        v.extend([("ROUTES", "a=t"), ("KEY_FROM", "header:x")]);
        assert!(cfg(&v).is_err());
    }
}
