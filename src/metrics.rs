//! Counters for /metrics, in Prometheus text format.

use std::fmt::Write;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::Relaxed};
use std::time::Duration;

/// Upper bounds of the ack-latency buckets, in milliseconds.
const BUCKETS_MS: [u64; 12] = [1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 10_000];

#[derive(Default)]
pub struct Metrics {
    pub connections: AtomicI64,
    pub connects: AtomicU64,
    pub connects_refused: AtomicU64,
    pub publishes: AtomicU64,
    pub publish_bytes: AtomicU64,
    pub unrouted: AtomicU64,
    pub produced: AtomicU64,
    pub produce_failed: AtomicU64,
    pub acks: AtomicU64,
    pub inflight: AtomicI64,
    pub protocol_errors: AtomicU64,
    pub kafka_ready: AtomicBool,
    ack_buckets: [AtomicU64; BUCKETS_MS.len()],
    ack_count: AtomicU64,
    ack_sum_us: AtomicU64,
}

impl Metrics {
    /// Time from reading a PUBLISH to writing its PUBACK (or PUBREC).
    pub fn ack_latency(&self, d: Duration) {
        let us = d.as_micros() as u64;
        for (i, b) in BUCKETS_MS.iter().enumerate() {
            if us <= b * 1000 {
                self.ack_buckets[i].fetch_add(1, Relaxed);
                break;
            }
        }
        self.ack_count.fetch_add(1, Relaxed);
        self.ack_sum_us.fetch_add(d.as_micros() as u64, Relaxed);
    }

    pub fn render(&self) -> String {
        let mut o = String::new();
        let mut line = |name: &str, kind: &str, help: &str, v: String| {
            let _ = writeln!(o, "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {v}");
        };
        let g = |a: &AtomicI64| a.load(Relaxed).to_string();
        let c = |a: &AtomicU64| a.load(Relaxed).to_string();
        line(
            "mqtt_ingress_connections",
            "gauge",
            "Open MQTT connections.",
            g(&self.connections),
        );
        line(
            "mqtt_ingress_connects_total",
            "counter",
            "Accepted CONNECTs.",
            c(&self.connects),
        );
        line(
            "mqtt_ingress_connects_refused_total",
            "counter",
            "CONNECTs refused (protocol, credentials, limits).",
            c(&self.connects_refused),
        );
        line(
            "mqtt_ingress_publishes_total",
            "counter",
            "PUBLISH packets read.",
            c(&self.publishes),
        );
        line(
            "mqtt_ingress_publish_bytes_total",
            "counter",
            "Payload bytes read.",
            c(&self.publish_bytes),
        );
        line(
            "mqtt_ingress_unrouted_total",
            "counter",
            "Publishes on a topic no route matches (acknowledged and dropped).",
            c(&self.unrouted),
        );
        line(
            "mqtt_ingress_produced_total",
            "counter",
            "Records Kafka acknowledged.",
            c(&self.produced),
        );
        line(
            "mqtt_ingress_produce_failed_total",
            "counter",
            "Records Kafka did not take (the connection is closed without the ack).",
            c(&self.produce_failed),
        );
        line(
            "mqtt_ingress_acks_total",
            "counter",
            "PUBACKs and PUBRECs written.",
            c(&self.acks),
        );
        line(
            "mqtt_ingress_inflight",
            "gauge",
            "Publishes waiting for Kafka, all connections.",
            g(&self.inflight),
        );
        line(
            "mqtt_ingress_protocol_errors_total",
            "counter",
            "Connections closed for a malformed packet.",
            c(&self.protocol_errors),
        );
        line(
            "mqtt_ingress_kafka_ready",
            "gauge",
            "1 when every routed topic was found in Kafka's metadata.",
            (self.kafka_ready.load(Relaxed) as u8).to_string(),
        );

        let name = "mqtt_ingress_ack_latency_seconds";
        let _ = writeln!(
            o,
            "# HELP {name} PUBLISH read to PUBACK written.\n# TYPE {name} histogram"
        );
        let mut cum = 0;
        for (i, b) in BUCKETS_MS.iter().enumerate() {
            cum += self.ack_buckets[i].load(Relaxed);
            let _ = writeln!(o, "{name}_bucket{{le=\"{}\"}} {cum}", *b as f64 / 1000.0);
        }
        let count = self.ack_count.load(Relaxed);
        let _ = writeln!(o, "{name}_bucket{{le=\"+Inf\"}} {count}");
        let _ = writeln!(
            o,
            "{name}_sum {}",
            self.ack_sum_us.load(Relaxed) as f64 / 1e6
        );
        let _ = writeln!(o, "{name}_count {count}");
        o
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn histogram_is_cumulative() {
        let m = Metrics::default();
        m.ack_latency(Duration::from_micros(500));
        m.ack_latency(Duration::from_millis(2));
        m.ack_latency(Duration::from_millis(30));
        m.ack_latency(Duration::from_secs(60));
        let out = m.render();
        assert!(out.contains("mqtt_ingress_ack_latency_seconds_bucket{le=\"0.001\"} 1\n"));
        assert!(out.contains("mqtt_ingress_ack_latency_seconds_bucket{le=\"0.002\"} 2\n"));
        assert!(out.contains("mqtt_ingress_ack_latency_seconds_bucket{le=\"0.05\"} 3\n"));
        assert!(out.contains("mqtt_ingress_ack_latency_seconds_bucket{le=\"10\"} 3\n"));
        assert!(out.contains("mqtt_ingress_ack_latency_seconds_bucket{le=\"+Inf\"} 4\n"));
        assert!(out.contains("mqtt_ingress_ack_latency_seconds_count 4\n"));
    }
}
