//! The part of MQTT 3.1.1 an ingress needs: it reads CONNECT, PUBLISH, PUBREL,
//! SUBSCRIBE, UNSUBSCRIBE, PINGREQ and DISCONNECT, and writes their answers. It never
//! sends a PUBLISH, so it never reads PUBACK, PUBREC or PUBCOMP.

use bytes::{Buf, Bytes, BytesMut};

#[derive(Debug, PartialEq)]
pub enum Packet {
    Connect(Connect),
    Publish(Publish),
    PubRel(u16),
    Subscribe { id: u16, filters: usize },
    Unsubscribe(u16),
    PingReq,
    Disconnect,
}

#[derive(Debug, PartialEq)]
pub struct Connect {
    /// 4 for MQTT 3.1.1, 3 for MQTT 3.1.
    pub level: u8,
    pub client_id: String,
    pub clean_session: bool,
    pub keep_alive: u16,
    pub username: Option<String>,
    pub password: Option<Bytes>,
}

#[derive(Debug, PartialEq)]
pub struct Publish {
    pub topic: String,
    pub qos: u8,
    pub dup: bool,
    pub retain: bool,
    /// Present for QoS 1 and 2.
    pub id: Option<u16>,
    pub payload: Bytes,
}

#[derive(Debug, PartialEq)]
pub enum Error {
    /// The packet is malformed or not allowed from a client: close the connection.
    Malformed(&'static str),
    /// Longer than the configured maximum.
    TooLarge(usize),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Malformed(why) => write!(f, "malformed packet: {why}"),
            Error::TooLarge(n) => write!(f, "packet of {n} bytes is over the limit"),
        }
    }
}

impl std::error::Error for Error {}

/// Takes one whole packet off the front of `buf`. `Ok(None)` means more bytes are needed.
pub fn decode(buf: &mut BytesMut, max_packet: usize) -> Result<Option<Packet>, Error> {
    if buf.len() < 2 {
        return Ok(None);
    }
    // Remaining length: 1 to 4 bytes, 7 bits each.
    let mut len = 0usize;
    let mut header_len = 1;
    loop {
        if header_len > 4 {
            return Err(Error::Malformed("remaining length over 4 bytes"));
        }
        let Some(&b) = buf.get(header_len) else {
            return Ok(None);
        };
        len |= ((b & 0x7f) as usize) << (7 * (header_len - 1));
        header_len += 1;
        if b & 0x80 == 0 {
            break;
        }
    }
    let total = header_len + len;
    if total > max_packet {
        return Err(Error::TooLarge(total));
    }
    if buf.len() < total {
        buf.reserve(total - buf.len());
        return Ok(None);
    }
    let first = buf[0];
    let mut body = buf.split_to(total).freeze();
    body.advance(header_len);
    let flags = first & 0x0f;
    let packet = match first >> 4 {
        1 => Packet::Connect(connect(&mut body)?),
        3 => Packet::Publish(publish(flags, &mut body)?),
        6 => {
            expect_flags(flags, 0b0010)?;
            Packet::PubRel(id(&mut body)?)
        }
        8 => {
            expect_flags(flags, 0b0010)?;
            let id = id(&mut body)?;
            let mut filters = 0;
            while body.has_remaining() {
                string(&mut body)?;
                let qos = u8(&mut body)?;
                if qos > 2 {
                    return Err(Error::Malformed("subscription QoS over 2"));
                }
                filters += 1;
            }
            if filters == 0 {
                return Err(Error::Malformed("SUBSCRIBE without a filter"));
            }
            Packet::Subscribe { id, filters }
        }
        10 => {
            expect_flags(flags, 0b0010)?;
            let id = id(&mut body)?;
            while body.has_remaining() {
                string(&mut body)?;
            }
            Packet::Unsubscribe(id)
        }
        12 => Packet::PingReq,
        14 => Packet::Disconnect,
        _ => return Err(Error::Malformed("packet type not accepted from a client")),
    };
    Ok(Some(packet))
}

fn expect_flags(flags: u8, want: u8) -> Result<(), Error> {
    if flags == want {
        Ok(())
    } else {
        Err(Error::Malformed("reserved header flags"))
    }
}

fn u8(b: &mut Bytes) -> Result<u8, Error> {
    if b.remaining() < 1 {
        return Err(Error::Malformed("truncated"));
    }
    Ok(b.get_u8())
}

fn u16(b: &mut Bytes) -> Result<u16, Error> {
    if b.remaining() < 2 {
        return Err(Error::Malformed("truncated"));
    }
    Ok(b.get_u16())
}

fn id(b: &mut Bytes) -> Result<u16, Error> {
    match u16(b)? {
        0 => Err(Error::Malformed("packet identifier 0")),
        id => Ok(id),
    }
}

fn binary(b: &mut Bytes) -> Result<Bytes, Error> {
    let n = u16(b)? as usize;
    if b.remaining() < n {
        return Err(Error::Malformed("truncated"));
    }
    Ok(b.split_to(n))
}

fn string(b: &mut Bytes) -> Result<String, Error> {
    let raw = binary(b)?;
    let s = std::str::from_utf8(&raw).map_err(|_| Error::Malformed("string is not UTF-8"))?;
    if s.contains('\0') {
        return Err(Error::Malformed("string contains U+0000"));
    }
    Ok(s.to_owned())
}

fn connect(b: &mut Bytes) -> Result<Connect, Error> {
    let name = binary(b)?;
    let level = u8(b)?;
    match (&name[..], level) {
        (b"MQTT", 4) | (b"MQIsdp", 3) => {}
        // Answered with CONNACK 0x01 (unacceptable protocol version) by the caller.
        (b"MQTT", _) | (b"MQIsdp", _) => {}
        _ => return Err(Error::Malformed("protocol name")),
    }
    let flags = u8(b)?;
    if flags & 0x01 != 0 {
        return Err(Error::Malformed("reserved CONNECT flag"));
    }
    let keep_alive = u16(b)?;
    let client_id = string(b)?;
    if flags & 0x04 != 0 {
        // A will message: read and ignored (an ingress has no subscribers to send it to).
        string(b)?;
        binary(b)?;
    } else if flags & 0x38 != 0 {
        return Err(Error::Malformed("will QoS or retain without a will"));
    }
    let username = if flags & 0x80 != 0 {
        Some(string(b)?)
    } else {
        None
    };
    let password = if flags & 0x40 != 0 {
        Some(binary(b)?)
    } else {
        None
    };
    if password.is_some() && username.is_none() {
        return Err(Error::Malformed("password without a user name"));
    }
    Ok(Connect {
        level,
        client_id,
        clean_session: flags & 0x02 != 0,
        keep_alive,
        username,
        password,
    })
}

fn publish(flags: u8, b: &mut Bytes) -> Result<Publish, Error> {
    let qos = (flags >> 1) & 0b11;
    if qos == 3 {
        return Err(Error::Malformed("QoS 3"));
    }
    let topic = string(b)?;
    if topic.is_empty() || topic.contains(['+', '#']) {
        return Err(Error::Malformed("topic name"));
    }
    let id = if qos > 0 { Some(id(b)?) } else { None };
    Ok(Publish {
        topic,
        qos,
        dup: flags & 0b1000 != 0,
        retain: flags & 0b0001 != 0,
        id,
        payload: b.split_to(b.remaining()),
    })
}

/// CONNACK return codes (MQTT 3.1.1, 3.2.2.3).
pub mod connack {
    pub const ACCEPTED: u8 = 0;
    pub const BAD_PROTOCOL: u8 = 1;
    pub const IDENTIFIER_REJECTED: u8 = 2;
    pub const BAD_CREDENTIALS: u8 = 4;
    pub const NOT_AUTHORIZED: u8 = 5;
}

pub fn connack(out: &mut BytesMut, code: u8) {
    // Session present is always 0: the ingress keeps no session state across connections.
    out.extend_from_slice(&[0x20, 0x02, 0x00, code]);
}

pub fn puback(out: &mut BytesMut, id: u16) {
    ack(out, 0x40, id)
}

pub fn pubrec(out: &mut BytesMut, id: u16) {
    ack(out, 0x50, id)
}

pub fn pubcomp(out: &mut BytesMut, id: u16) {
    ack(out, 0x70, id)
}

pub fn unsuback(out: &mut BytesMut, id: u16) {
    ack(out, 0xb0, id)
}

fn ack(out: &mut BytesMut, kind: u8, id: u16) {
    let [hi, lo] = id.to_be_bytes();
    out.extend_from_slice(&[kind, 0x02, hi, lo]);
}

/// SUBACK refusing every filter (0x80): this server only takes publishes in.
pub fn suback_refused(out: &mut BytesMut, id: u16, filters: usize) {
    remaining(out, 0x90, 2 + filters);
    out.extend_from_slice(&id.to_be_bytes());
    out.extend(std::iter::repeat_n(0x80, filters));
}

pub fn pingresp(out: &mut BytesMut) {
    out.extend_from_slice(&[0xd0, 0x00]);
}

fn remaining(out: &mut BytesMut, first: u8, mut len: usize) {
    out.extend_from_slice(&[first]);
    loop {
        let mut b = (len % 128) as u8;
        len /= 128;
        if len > 0 {
            b |= 0x80;
        }
        out.extend_from_slice(&[b]);
        if len == 0 {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &str) -> Vec<u8> {
        let mut o = (v.len() as u16).to_be_bytes().to_vec();
        o.extend_from_slice(v.as_bytes());
        o
    }

    fn packet(first: u8, body: &[u8]) -> BytesMut {
        let mut out = BytesMut::new();
        remaining(&mut out, first, body.len());
        out.extend_from_slice(body);
        out
    }

    fn connect_body(flags: u8, extra: &[&str]) -> Vec<u8> {
        let mut b = s("MQTT");
        b.extend_from_slice(&[4, flags, 0, 60]);
        b.extend(s("gw-1"));
        for e in extra {
            b.extend(s(e));
        }
        b
    }

    #[test]
    fn connect_with_credentials() {
        let mut buf = packet(0x10, &connect_body(0xc2, &["gateway", "secret"]));
        let Some(Packet::Connect(c)) = decode(&mut buf, 1024).unwrap() else {
            panic!()
        };
        assert_eq!(c.client_id, "gw-1");
        assert!(c.clean_session);
        assert_eq!(c.keep_alive, 60);
        assert_eq!(c.username.as_deref(), Some("gateway"));
        assert_eq!(c.password.as_deref(), Some(&b"secret"[..]));
        assert!(buf.is_empty());
    }

    #[test]
    fn connect_skips_the_will() {
        // will flag, will QoS 1
        let mut buf = packet(0x10, &connect_body(0x0e, &["will/topic", "bye"]));
        let Some(Packet::Connect(c)) = decode(&mut buf, 1024).unwrap() else {
            panic!()
        };
        assert!(c.username.is_none());
    }

    #[test]
    fn connect_rejects_reserved_flag_and_password_alone() {
        let mut buf = packet(0x10, &connect_body(0x03, &[]));
        assert!(decode(&mut buf, 1024).is_err());
        let mut buf = packet(0x10, &connect_body(0x42, &["pw"]));
        assert!(decode(&mut buf, 1024).is_err());
    }

    #[test]
    fn publish_qos1_in_pieces() {
        let mut body = s("gateways/gw-1/telegrams");
        body.extend_from_slice(&[0x12, 0x34]);
        body.extend_from_slice(b"{\"senderId\":\"0181a2b3\"}");
        let whole = packet(0x3a, &body); // dup, QoS 1
        let mut buf = BytesMut::new();
        for (i, b) in whole.iter().enumerate() {
            buf.extend_from_slice(&[*b]);
            let r = decode(&mut buf, 1024).unwrap();
            if i + 1 < whole.len() {
                assert!(r.is_none());
            } else {
                let Some(Packet::Publish(p)) = r else {
                    panic!()
                };
                assert_eq!(p.topic, "gateways/gw-1/telegrams");
                assert_eq!(
                    (p.qos, p.dup, p.retain, p.id),
                    (1, true, false, Some(0x1234))
                );
                assert_eq!(&p.payload[..], b"{\"senderId\":\"0181a2b3\"}");
            }
        }
    }

    #[test]
    fn two_packets_in_one_read() {
        let mut buf = packet(0xc0, &[]);
        buf.extend_from_slice(&packet(0xe0, &[]));
        assert_eq!(decode(&mut buf, 16).unwrap(), Some(Packet::PingReq));
        assert_eq!(decode(&mut buf, 16).unwrap(), Some(Packet::Disconnect));
        assert_eq!(decode(&mut buf, 16).unwrap(), None);
    }

    #[test]
    fn publish_rejects_wildcards_qos3_and_id_0() {
        let mut buf = packet(0x30, &s("a/+/b"));
        assert!(decode(&mut buf, 64).is_err());
        let mut buf = packet(0x36, &s("a"));
        assert!(decode(&mut buf, 64).is_err());
        let mut body = s("a");
        body.extend_from_slice(&[0, 0]);
        let mut buf = packet(0x32, &body);
        assert!(decode(&mut buf, 64).is_err());
    }

    #[test]
    fn too_large_is_refused_before_it_arrives() {
        let mut buf = BytesMut::from(&[0x30, 0xff, 0xff, 0x03][..]); // 65,535 bytes follow
        assert_eq!(decode(&mut buf, 1024), Err(Error::TooLarge(65_539)));
    }

    #[test]
    fn remaining_length_over_4_bytes() {
        let mut buf = BytesMut::from(&[0x30, 0xff, 0xff, 0xff, 0xff, 0x01][..]);
        assert!(matches!(
            decode(&mut buf, usize::MAX),
            Err(Error::Malformed(_))
        ));
    }

    #[test]
    fn subscribe_is_refused_per_filter() {
        let mut body = vec![0, 7];
        body.extend(s("a/#"));
        body.push(1);
        body.extend(s("b"));
        body.push(0);
        let mut buf = packet(0x82, &body);
        assert_eq!(
            decode(&mut buf, 64).unwrap(),
            Some(Packet::Subscribe { id: 7, filters: 2 })
        );
        let mut out = BytesMut::new();
        suback_refused(&mut out, 7, 2);
        assert_eq!(&out[..], &[0x90, 4, 0, 7, 0x80, 0x80]);
    }

    #[test]
    fn long_remaining_length_round_trip() {
        let mut out = BytesMut::new();
        remaining(&mut out, 0x30, 321);
        assert_eq!(&out[..], &[0x30, 0xc1, 0x02]);
    }

    #[test]
    fn acks() {
        let mut out = BytesMut::new();
        puback(&mut out, 0x0102);
        pubrec(&mut out, 1);
        pubcomp(&mut out, 1);
        connack(&mut out, connack::BAD_CREDENTIALS);
        assert_eq!(
            &out[..],
            &[0x40, 2, 1, 2, 0x50, 2, 0, 1, 0x70, 2, 0, 1, 0x20, 2, 0, 4]
        );
    }
}
