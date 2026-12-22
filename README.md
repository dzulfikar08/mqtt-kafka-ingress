# mqtt-kafka-ingress

An MQTT 3.1.1 front door for Kafka, in Rust. Devices and gateways publish over MQTT as they would to any broker; each publish is written to a Kafka topic, and its PUBACK goes out only once Kafka has the record (idempotent producer, `acks=all`). There's no broker and no bridge in between.

It is not a broker: nothing can subscribe. It's the ingest end of an MQTT → Kafka pipeline, the job a Kafka Connect MQTT source or a broker's Kafka integration does, as one small process.

Built for [nestjs-mongodb-sensor-lab](https://github.com/dzulfikar08/nestjs-mongodb-sensor-lab), my sensor lab. There, gateways publish to Mosquitto, and a Node bridge forwards to Kafka, holding each MQTT ack until Kafka has the telegram. Mosquitto's in-flight window then limits the whole path: at 3,000 telegrams/s, the median latency was 1.35 s with its default of 20 unacknowledged messages per client, and 98 ms with 1,000. This replaces both pieces. A personal project, not production software.

Why it was needed, and how MQTT, RabbitMQ and Kafka compare in front of the same ingest code, is on my blog: [Three front doors: MQTT, RabbitMQ and Kafka](https://dzulfikar.com/articles/sensor-lab-three-front-doors/).

## How a publish is handled

```
gateway ──PUBLISH (QoS 1)──▶ reader ──enqueue──▶ librdkafka ──▶ Kafka (acks=all)
                                │                                  │
                                └──▶ writer: waits for the delivery ┘──▶ PUBACK
```

- **Acknowledged only once Kafka has it.** The reader enqueues each record at once, in the order the publishes came in, so each key's records keep that order. The writer waits for each delivery and then writes the PUBACK. MQTT 3.1.1 (4.6.0-2) requires PUBACKs in the order of the PUBLISHes, so it waits in order too, but batches the acks that are already done into one write.
- **Kafka says no: no ack, connection closed.** The client keeps the message and sends it again after reconnecting. A crash of the ingress loses nothing a client was told is stored. The cost is duplicates: records Kafka took whose acks didn't go out. The downstream consumer has to tolerate them (sensorgrid drops them by key).
- **Back-pressure.** At most `MAX_INFLIGHT` publishes per connection wait for Kafka. Beyond that, the connection isn't read, and TCP slows the client down. Nothing is buffered without a bound.
- **Keys and headers** come from the payload or the topic. For sensorgrid: the key is the JSON payload's `senderId` (8 hex digits, upper-cased), and the header `gateway` is the second topic level. The output is the same as sensorgrid's bridge's, so the ingest reads either without a change.
- **Partitioning compatible with Java clients.** librdkafka's default partitioner hashes keys with CRC32; Kafka's Java client, Kafka Streams and Flink's Kafka sink use murmur2. With `partitioner=murmur2_random` a key lands on the same partition as with those, checked against a reimplementation of the Java hash in the tests.
- **QoS 0 and 2 too.** QoS 0 is sent and not acknowledged. QoS 2 gets PUBREC once Kafka has the record, and a resent PUBLISH with the same packet id before PUBREL is answered without sending it again (within one connection).
- **SUBSCRIBE is refused** (SUBACK 0x80 per filter), and publishes on a topic no route matches are acknowledged and dropped (counted in `mqtt_ingress_unrouted_total`).

## Run

```bash
docker build -t mqtt-kafka-ingress .
docker run --rm -p 1883:1883 -p 9090:9090 \
  -e KAFKA_BROKERS=kafka:9092 \
  -e ROUTES='gateways/+/telegrams=sensorgrid.telegrams' \
  -e KEY_FROM=json:senderId -e KEY_UPPERCASE=true -e KEY_HEX_LEN=8 \
  -e HEADERS=gateway=topic:1 \
  mqtt-kafka-ingress
```

Or `cargo run --release` with the same variables. It needs CMake to build librdkafka. The topics must exist: `/ready` stays 503 until every routed topic is in Kafka's metadata.

## Configuration

| Variable | Default | |
| --- | --- | --- |
| `KAFKA_BROKERS` | required | `host:port,...` |
| `ROUTES` | required | `<MQTT filter>=<Kafka topic>`, separated by `;`. The first match wins; `+` and `#` work as in MQTT |
| `KEY_FROM` | `none` | `json:<field>` (a top-level string field of the payload; the rest of the JSON is skipped, not built), `topic:<level>` (from 0), or `none` |
| `KEY_UPPERCASE` | `false` | |
| `KEY_HEX_LEN` | unset | When set, a key must be exactly that many hex digits, or the record gets no key |
| `HEADERS` | none | `<name>=topic:<level>`, separated by `,` |
| `KAFKA_CONFIG` | | librdkafka settings, `key=value,...`, over the defaults: `enable.idempotence=true`, `acks=all`, `linger.ms=1`, `partitioner=murmur2_random`, `message.timeout.ms=30000` |
| `MAX_INFLIGHT` | 1000 | Publishes per connection waiting for Kafka |
| `MAX_PACKET` | 65536 | Bytes. Keep it under Kafka's `message.max.bytes`, or a record Kafka refuses is refused again on every resend |
| `MAX_CONNECTIONS` | 10000 | |
| `USERS_FILE` | unset | Lines of `<user>:<SHA-256 of the password, hex>`. Unset: no authentication. Meant for long random device secrets; SHA-256 is too fast for passwords people choose |
| `LISTEN`, `HTTP_LISTEN` | `0.0.0.0:1883`, `0.0.0.0:9090` | MQTT; and HTTP for `/metrics` (Prometheus), `/ready`, `/live` |
| `CONNECT_TIMEOUT_S`, `DRAIN_TIMEOUT_S` | 10, 30 | Time to send CONNECT; time to send the acks still due when a connection or the process stops |
| `LOG_FORMAT`, `RUST_LOG` | `text`, `info` | `json` for one JSON object per line |

On SIGTERM it stops accepting, stops reading, sends the acks still due (up to `DRAIN_TIMEOUT_S`), flushes the producer and exits.

## Benchmarks

Measured with sensorgrid's latency benchmark ([`scripts/bench-kafka.ts`](https://github.com/dzulfikar08/nestjs-mongodb-sensor-lab/blob/main/scripts/bench-kafka.ts) `latency --ingress <binary>`). One mqtt.js client publishes telegrams at QoS 1 at a steady rate for 20 s, spread over 1,000 devices. Time to Kafka is from the publish until a consumer on the same host reads the telegram back from Kafka (so it includes one fetch). Kafka's own timestamps came from the Docker VM's clock, about 140 ms off the host's, so they weren't used.

The comparison is sensorgrid's current path: Mosquitto 2 with 1,000 messages in flight per client (its Kubernetes setting), and the Node bridge (`@platformatic/kafka`, idempotent, `acks=all`, 5 ms linger). CPU is the bridge or ingress process while publishing, plus the Mosquitto container's cgroup. Machine: an Apple M6 Mac (12 cores) in my home lab; Kafka 4.2.2 (one node) and Mosquitto in Docker on a VM with 8 CPUs; the ingress, bridge and publisher on the host. Raw results are in sensorgrid's [`docs/results/kafka.jsonl`](https://github.com/dzulfikar08/nestjs-mongodb-sensor-lab/blob/main/docs/results/kafka.jsonl), one line per run.

| Rate | Front door | Time to Kafka, median / p99 (ms) | CPU (cores) |
| --- | --- | --- | --- |
| 3,000/s | Mosquitto + bridge | 8 / 11, 8 / 11 | 0.12 to 0.13 + 0.01 to 0.02 |
| | ingress, `linger.ms=5` | 8 / 11, 8 / 11 | 0.08 |
| | ingress, `linger.ms=1` (default) | 3 / 7, 3 / 6 | 0.07 |
| 10,000/s | Mosquitto + bridge | 8 / 14, 8 / 12 | 0.19 + 0.03 to 0.04 |
| | ingress, `linger.ms=5` | 8 / 13, 8 / 12 | 0.09 |
| 20,000/s | Mosquitto + bridge | 3 / 12, 3 / 11 | 0.22 + 0.08 |
| | ingress, `linger.ms=5` | 8 / 15, 8 / 14 | 0.08 |
| | ingress, `linger.ms=1` | 3 / 8, 3 / 8 | 0.07 |
| 40,000/s | Mosquitto + bridge | 3 / 13, 5 / 136 | 0.28 + 0.20, 0.40 + 0.29 |
| | ingress, `linger.ms=5` | 9 / 47, 8 / 16 | 0.08 to 0.10 |
| | ingress, `linger.ms=1` | 3 / 13, 9 / 752, 3 / 14 | 0.08 to 0.11 |

What it shows:

- **Latency is a tie.** With 1,000 messages in flight, Mosquitto and the bridge were never the slow part; time to Kafka stayed in single-digit milliseconds on both paths. The 1.35 s that started this was Mosquitto's default window of 20. The window, not Mosquitto, was the problem.
- **CPU is not.** At 40,000/s the bridge and Mosquitto used 0.48 to 0.69 cores together; the ingress, 0.08 to 0.11. At 3,000/s, 0.13 to 0.15 against 0.07 to 0.08. One process instead of two also means one less hop to run, watch and configure.
- **The linger setting mattered more than the language.** At 5 ms, the ingress sat at an 8 ms median at every rate, most likely waiting out the linger. At 1 ms, 3 ms, at the same CPU. Hence the default.
- **One run I can't explain:** at 40,000/s with 1 ms linger, one of three runs had a 752 ms p99 (median 9 ms). The other two were 13 and 14 ms. Not investigated yet.

End to end, from publish to the reading stored in MongoDB and published again, both paths measured the same (about 65 ms median at 10,000/s with a 100 ms flush): there, the ingest's batching decides.

Not measured: many connections (here one client did all the publishing), TLS, Kafka with more than one broker, and the ingress restarting under load.

## Tests

`cargo test`: unit tests for the packet codec, topic filters, key extraction, configuration and metrics. With `KAFKA_BROKERS` set (CI runs a Kafka service container), integration tests check, against a real broker:

- 1,002 QoS 1 publishes acknowledged, and 1,001 records in Kafka, with keys, headers and Java-compatible partitions; each device's records in the order they were sent; the unkeyable one with no key; the unrouted one dropped.
- QoS 2 completes; a wrong password gets CONNACK 4; SUBSCRIBE is refused.
- With Kafka unreachable, a publish gets no PUBACK, and the connection is closed when the delivery times out.

## Not done

- MQTT 5. Its PUBACK reason codes would let the ingress refuse one publish without closing the connection.
- TLS on MQTT, and SASL/TLS to Kafka (librdkafka is built without OpenSSL here). Put a TLS-terminating proxy in front for now.
- Topic ACLs per user (a gateway may publish only to its own `gateways/<user>/...`).
- Sessions: `clean_session=0` is accepted, but nothing is kept between connections (there's nothing to deliver), and the QoS 2 resend check is per connection. Wills and the retain flag are ignored.

## Licence

MIT, see [LICENSE](LICENSE).
