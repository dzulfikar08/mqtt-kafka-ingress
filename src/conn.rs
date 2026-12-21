//! One MQTT connection: a reader that sends each PUBLISH to Kafka, and a writer that
//! acknowledges it once Kafka has it, in the order the PUBLISHes came in.

use crate::codec::{self, Packet, connack};
use crate::config::Config;
use crate::metrics::Metrics;
use crate::route;
use anyhow::{Context, bail};
use bytes::BytesMut;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{DeliveryFuture, FutureProducer, FutureRecord};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

pub struct Shared {
    pub cfg: Config,
    pub producer: FutureProducer,
    pub metrics: Metrics,
    pub shutdown: CancellationToken,
    /// client id -> (connection number, its cancel token), for session takeover.
    sessions: Mutex<HashMap<String, (u64, CancellationToken)>>,
    next_conn: AtomicU64,
}

impl Shared {
    pub fn new(cfg: Config, producer: FutureProducer) -> Self {
        Shared {
            cfg,
            producer,
            metrics: Metrics::default(),
            shutdown: CancellationToken::new(),
            sessions: Mutex::default(),
            next_conn: AtomicU64::new(1),
        }
    }

    fn check(&self, c: &codec::Connect) -> u8 {
        if c.level != 4 && c.level != 3 {
            return connack::BAD_PROTOCOL;
        }
        if c.client_id.is_empty() && !c.clean_session {
            return connack::IDENTIFIER_REJECTED;
        }
        if self.cfg.users.is_empty() {
            return connack::ACCEPTED;
        }
        let (Some(user), Some(pass)) = (&c.username, &c.password) else {
            return connack::NOT_AUTHORIZED;
        };
        let Some(want) = self.cfg.users.get(user) else {
            return connack::BAD_CREDENTIALS;
        };
        let got: [u8; 32] = Sha256::digest(pass).into();
        // Compare every byte, so the time taken says nothing about where they differ.
        if got.iter().zip(want).fold(0, |acc, (a, b)| acc | (a ^ b)) == 0 {
            connack::ACCEPTED
        } else {
            connack::BAD_CREDENTIALS
        }
    }
}

/// What the writer sends, in order.
enum Out {
    Now(Ctl),
    Produce {
        ack: Option<Ctl>,
        delivery: DeliveryFuture,
        read_at: Instant,
        _inflight: InFlight,
    },
}

enum Ctl {
    PubAck(u16),
    PubRec(u16),
    PubComp(u16),
    SubAckRefused(u16, usize),
    UnsubAck(u16),
    PingResp,
}

impl Ctl {
    fn encode(&self, out: &mut BytesMut) {
        match *self {
            Ctl::PubAck(id) => codec::puback(out, id),
            Ctl::PubRec(id) => codec::pubrec(out, id),
            Ctl::PubComp(id) => codec::pubcomp(out, id),
            Ctl::SubAckRefused(id, n) => codec::suback_refused(out, id, n),
            Ctl::UnsubAck(id) => codec::unsuback(out, id),
            Ctl::PingResp => codec::pingresp(out),
        }
    }
}

/// Counts a publish as in flight until its item is handled or dropped.
struct InFlight(Arc<Shared>);

impl InFlight {
    fn new(s: &Arc<Shared>) -> Self {
        s.metrics.inflight.fetch_add(1, Relaxed);
        InFlight(s.clone())
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0.metrics.inflight.fetch_sub(1, Relaxed);
    }
}

pub async fn serve(stream: TcpStream, peer: SocketAddr, s: Arc<Shared>) {
    let _ = stream.set_nodelay(true);
    let (rd, wr) = stream.into_split();
    if let Err(e) = session(rd, wr, peer, &s).await {
        debug!(%peer, "connection ended: {e:#}");
    }
}

/// Runs one connection over any byte stream (the tests use in-memory pipes).
pub async fn session<R, W>(
    mut rd: R,
    mut wr: W,
    peer: SocketAddr,
    s: &Arc<Shared>,
) -> anyhow::Result<()>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let mut buf = BytesMut::with_capacity(16 * 1024);
    let first = tokio::time::timeout(
        s.cfg.connect_timeout,
        read_packet(&mut rd, &mut buf, s.cfg.max_packet),
    )
    .await
    .context("no CONNECT in time")?;
    let mut c = match first {
        Ok(Some(Packet::Connect(c))) => c,
        Ok(None) => return Ok(()),
        Ok(Some(_)) => {
            s.metrics.protocol_errors.fetch_add(1, Relaxed);
            bail!("first packet is not CONNECT");
        }
        Err(e) => {
            s.metrics.protocol_errors.fetch_add(1, Relaxed);
            return Err(e);
        }
    };
    let code = s.check(&c);
    let mut out = BytesMut::new();
    codec::connack(&mut out, code);
    wr.write_all(&out).await?;
    if code != connack::ACCEPTED {
        s.metrics.connects_refused.fetch_add(1, Relaxed);
        warn!(%peer, client = %c.client_id, user = ?c.username, code, "CONNECT refused");
        return Ok(());
    }
    let conn_no = s.next_conn.fetch_add(1, Relaxed);
    if c.client_id.is_empty() {
        c.client_id = format!("auto-{conn_no}");
    }
    let cancel = s.shutdown.child_token();
    // Session takeover (MQTT 3.1.1, 3.1.4-2): a second connection with the same client
    // id closes the first.
    if let Some((_, old)) = s
        .sessions
        .lock()
        .unwrap()
        .insert(c.client_id.clone(), (conn_no, cancel.clone()))
    {
        old.cancel();
    }
    s.metrics.connects.fetch_add(1, Relaxed);
    s.metrics.connections.fetch_add(1, Relaxed);
    debug!(%peer, client = %c.client_id, "connected");

    let (tx, rx) = mpsc::channel(s.cfg.max_inflight);
    let mut writer = tokio::spawn(writer(wr, rx, s.clone()));
    let keep_alive = (c.keep_alive > 0).then(|| Duration::from_millis(c.keep_alive as u64 * 1500));
    let result = tokio::select! {
        r = reader(&mut rd, buf, tx, s, &cancel, keep_alive) => {
            // The reader dropped its sender: the writer sends the acks still due, then ends.
            match tokio::time::timeout(s.cfg.drain_timeout, &mut writer).await {
                Ok(Ok(w)) => r.and(w),
                Ok(Err(join)) => Err(join.into()),
                Err(_) => {
                    writer.abort();
                    r.and(Err(anyhow::anyhow!("acks not sent within the drain timeout")))
                }
            }
        }
        w = &mut writer => w.map_err(anyhow::Error::from).and_then(|w| w),
    };

    s.metrics.connections.fetch_sub(1, Relaxed);
    let mut sessions = s.sessions.lock().unwrap();
    if sessions
        .get(&c.client_id)
        .is_some_and(|(n, _)| *n == conn_no)
    {
        sessions.remove(&c.client_id);
    }
    drop(sessions);
    if let Err(e) = &result {
        info!(%peer, client = %c.client_id, "closed: {e:#}");
    }
    result
}

async fn read_packet<R: AsyncRead + Unpin>(
    rd: &mut R,
    buf: &mut BytesMut,
    max: usize,
) -> anyhow::Result<Option<Packet>> {
    loop {
        if let Some(p) = codec::decode(buf, max)? {
            return Ok(Some(p));
        }
        if rd.read_buf(buf).await? == 0 {
            return Ok(None);
        }
    }
}

async fn reader<R: AsyncRead + Unpin>(
    rd: &mut R,
    mut buf: BytesMut,
    tx: mpsc::Sender<Out>,
    s: &Arc<Shared>,
    cancel: &CancellationToken,
    keep_alive: Option<Duration>,
) -> anyhow::Result<()> {
    // QoS 2 packet ids whose PUBREC went out (or is due) and whose PUBREL hasn't come.
    let mut awaiting_rel = HashSet::new();
    loop {
        loop {
            let p = match codec::decode(&mut buf, s.cfg.max_packet) {
                Ok(Some(p)) => p,
                Ok(None) => break,
                Err(e) => {
                    s.metrics.protocol_errors.fetch_add(1, Relaxed);
                    return Err(e.into());
                }
            };
            let out = match p {
                Packet::Publish(p) => publish(p, s, &mut awaiting_rel).await?,
                Packet::PubRel(id) => {
                    awaiting_rel.remove(&id);
                    Some(Out::Now(Ctl::PubComp(id)))
                }
                Packet::Subscribe { id, filters } => {
                    Some(Out::Now(Ctl::SubAckRefused(id, filters)))
                }
                Packet::Unsubscribe(id) => Some(Out::Now(Ctl::UnsubAck(id))),
                Packet::PingReq => Some(Out::Now(Ctl::PingResp)),
                Packet::Disconnect => return Ok(()),
                Packet::Connect(_) => {
                    s.metrics.protocol_errors.fetch_add(1, Relaxed);
                    bail!("second CONNECT");
                }
            };
            if let Some(out) = out {
                // Waits while max_inflight publishes are pending: the socket isn't read,
                // and TCP pushes back on the client.
                if tx.send(out).await.is_err() {
                    return Ok(()); // the writer has stopped; its result explains why
                }
            }
        }
        let read = rd.read_buf(&mut buf);
        let n = tokio::select! {
            _ = cancel.cancelled() => return Ok(()),
            r = async {
                match keep_alive {
                    Some(d) => tokio::time::timeout(d, read).await.map_err(|_| anyhow::anyhow!("keep-alive expired"))?,
                    None => read.await,
                }.map_err(anyhow::Error::from)
            } => r?,
        };
        if n == 0 {
            return Ok(());
        }
    }
}

async fn publish(
    p: codec::Publish,
    s: &Arc<Shared>,
    awaiting_rel: &mut HashSet<u16>,
) -> anyhow::Result<Option<Out>> {
    let m = &s.metrics;
    m.publishes.fetch_add(1, Relaxed);
    m.publish_bytes.fetch_add(p.payload.len() as u64, Relaxed);
    let ack = match (p.qos, p.id) {
        (1, Some(id)) => Some(Ctl::PubAck(id)),
        (2, Some(id)) => {
            // A resent QoS 2 publish already in Kafka: answer it, don't send it again.
            if !awaiting_rel.insert(id) {
                return Ok(Some(Out::Now(Ctl::PubRec(id))));
            }
            Some(Ctl::PubRec(id))
        }
        _ => None,
    };
    let Some(route) = route::find(&s.cfg.routes, &p.topic) else {
        m.unrouted.fetch_add(1, Relaxed);
        debug!(topic = %p.topic, "no route; dropped");
        return Ok(ack.map(Out::Now));
    };
    let key = s.cfg.key.key(&p.topic, &p.payload);
    let mut headers = OwnedHeaders::new_with_capacity(s.cfg.headers.len());
    for (name, value) in route::headers(&s.cfg.headers, &p.topic) {
        headers = headers.insert(Header {
            key: name,
            value: Some(value),
        });
    }
    let mut record = FutureRecord::to(&route.kafka_topic)
        .payload(&p.payload[..])
        .headers(headers);
    if let Some(k) = &key {
        record = record.key(k.as_str());
    }
    // Enqueue now, in the order the publishes came in, so the idempotent producer keeps
    // each key's records in that order. The writer waits for the delivery.
    let delivery = loop {
        match s.producer.send_result(record) {
            Ok(d) => break d,
            Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), r)) => {
                record = r;
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            Err((e, _)) => {
                m.produce_failed.fetch_add(1, Relaxed);
                bail!("could not enqueue for Kafka: {e}");
            }
        }
    };
    Ok(Some(Out::Produce {
        ack,
        delivery,
        read_at: Instant::now(),
        _inflight: InFlight::new(s),
    }))
}

async fn writer<W: AsyncWrite + Unpin>(
    mut wr: W,
    mut rx: mpsc::Receiver<Out>,
    s: Arc<Shared>,
) -> anyhow::Result<()> {
    let m = &s.metrics;
    let mut out = BytesMut::with_capacity(4096);
    loop {
        let item = match rx.try_recv() {
            Ok(item) => item,
            Err(mpsc::error::TryRecvError::Disconnected) => break,
            Err(mpsc::error::TryRecvError::Empty) => {
                flush(&mut wr, &mut out).await?;
                match rx.recv().await {
                    Some(item) => item,
                    None => break,
                }
            }
        };
        match item {
            Out::Now(ctl) => ctl.encode(&mut out),
            Out::Produce {
                ack,
                mut delivery,
                read_at,
                _inflight,
            } => {
                // Acks already encoded go out before waiting on Kafka for this one.
                let polled = std::future::poll_fn(|cx| {
                    Poll::Ready(std::pin::Pin::new(&mut delivery).poll(cx))
                })
                .await;
                let result = match polled {
                    Poll::Ready(r) => r,
                    Poll::Pending => {
                        flush(&mut wr, &mut out).await?;
                        delivery.await
                    }
                };
                match result {
                    Ok(Ok(_)) => {
                        m.produced.fetch_add(1, Relaxed);
                        if let Some(ctl) = ack {
                            ctl.encode(&mut out);
                            m.acks.fetch_add(1, Relaxed);
                            m.ack_latency(read_at.elapsed());
                        }
                    }
                    Ok(Err((e, _))) => {
                        m.produce_failed.fetch_add(1, Relaxed);
                        if ack.is_some() {
                            // No ack: the client sends it again after reconnecting.
                            flush(&mut wr, &mut out).await?;
                            bail!("Kafka did not take a record: {e}");
                        }
                        warn!("QoS 0 publish lost: {e}");
                    }
                    Err(_) => bail!("the producer dropped a delivery"),
                }
            }
        }
        if out.len() >= 16 * 1024 {
            flush(&mut wr, &mut out).await?;
        }
    }
    flush(&mut wr, &mut out).await?;
    let _ = wr.shutdown().await;
    Ok(())
}

async fn flush<W: AsyncWrite + Unpin>(wr: &mut W, out: &mut BytesMut) -> std::io::Result<()> {
    if !out.is_empty() {
        wr.write_all(out).await?;
        out.clear();
    }
    Ok(())
}

use std::future::Future as _;
