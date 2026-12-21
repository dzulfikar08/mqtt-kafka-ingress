//! Where a publish goes in Kafka: the topic (by MQTT topic filter), the key and the headers.

use serde::de::{DeserializeSeed, Deserializer, IgnoredAny, MapAccess, Visitor};

#[derive(Debug, Clone)]
pub struct Route {
    pub filter: String,
    pub kafka_topic: String,
}

#[derive(Debug, Clone, PartialEq)]
pub enum KeyFrom {
    None,
    /// A top-level string field of the JSON payload.
    Json(String),
    /// A level of the MQTT topic, from 0.
    Topic(usize),
}

#[derive(Debug, Clone)]
pub struct KeyRule {
    pub from: KeyFrom,
    pub uppercase: bool,
    /// When set, a key must be exactly this many hex digits, or the record has no key.
    pub hex_len: Option<usize>,
}

/// One Kafka header filled from a level of the MQTT topic.
#[derive(Debug, Clone)]
pub struct HeaderRule {
    pub name: String,
    pub topic_level: usize,
}

/// MQTT topic filter matching, with `+` (one level) and `#` (the rest).
pub fn matches(filter: &str, topic: &str) -> bool {
    // Topics starting with $ (broker-internal) never match a leading wildcard.
    if topic.starts_with('$') && filter.starts_with(['+', '#']) {
        return false;
    }
    let mut t = topic.split('/');
    for f in filter.split('/') {
        match f {
            "#" => return true,
            "+" => {
                if t.next().is_none() {
                    return false;
                }
            }
            level => {
                if t.next() != Some(level) {
                    return false;
                }
            }
        }
    }
    t.next().is_none()
}

pub fn find<'a>(routes: &'a [Route], topic: &str) -> Option<&'a Route> {
    routes.iter().find(|r| matches(&r.filter, topic))
}

impl KeyRule {
    pub fn key(&self, topic: &str, payload: &[u8]) -> Option<String> {
        let raw = match &self.from {
            KeyFrom::None => return None,
            KeyFrom::Topic(i) => topic.split('/').nth(*i)?.to_owned(),
            KeyFrom::Json(field) => json_string_field(payload, field)?,
        };
        if let Some(n) = self.hex_len {
            if raw.len() != n || !raw.bytes().all(|b| b.is_ascii_hexdigit()) {
                return None;
            }
        }
        Some(if self.uppercase {
            raw.to_ascii_uppercase()
        } else {
            raw
        })
    }
}

/// The value of one top-level string field, without building the whole JSON document:
/// other fields are skipped. None when the payload isn't a JSON object, or the field is
/// missing or not a string.
pub fn json_string_field(payload: &[u8], field: &str) -> Option<String> {
    struct Find<'f>(&'f str);
    impl<'de> Visitor<'de> for Find<'_> {
        type Value = Option<String>;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a JSON object")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut found = None;
            while let Some(k) = map.next_key::<std::borrow::Cow<'de, str>>()? {
                if found.is_none() && k == self.0 {
                    found = map
                        .next_value::<serde_json::Value>()?
                        .as_str()
                        .map(str::to_owned);
                } else {
                    map.next_value::<IgnoredAny>()?;
                }
            }
            Ok(found)
        }
    }
    impl<'de> DeserializeSeed<'de> for Find<'_> {
        type Value = Option<String>;
        fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
            d.deserialize_map(self)
        }
    }
    let mut de = serde_json::Deserializer::from_slice(payload);
    let v = Find(field).deserialize(&mut de).ok()?;
    de.end().ok()?;
    v
}

pub fn headers<'t>(
    rules: &'t [HeaderRule],
    topic: &'t str,
) -> impl Iterator<Item = (&'t str, &'t str)> {
    rules.iter().map(move |h| {
        (
            h.name.as_str(),
            topic.split('/').nth(h.topic_level).unwrap_or(""),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters() {
        assert!(matches("gateways/+/telegrams", "gateways/gw-1/telegrams"));
        assert!(!matches(
            "gateways/+/telegrams",
            "gateways/gw-1/telegrams/x"
        ));
        assert!(!matches("gateways/+/telegrams", "gateways/telegrams"));
        assert!(matches("gateways/#", "gateways/gw-1/telegrams"));
        assert!(matches("gateways/#", "gateways"));
        assert!(matches("#", "a/b"));
        assert!(!matches("#", "$SYS/x"));
        assert!(!matches("+/x", "$SYS/x"));
        assert!(matches("a/+", "a/"));
        assert!(!matches("a/b", "a/b/"));
    }

    fn eurid() -> KeyRule {
        KeyRule {
            from: KeyFrom::Json("senderId".into()),
            uppercase: true,
            hex_len: Some(8),
        }
    }

    #[test]
    fn key_like_sensorgrids_bridge() {
        let k = eurid();
        let t = "gateways/gw-1/telegrams";
        assert_eq!(
            k.key(
                t,
                br#"{"data":{"x":[1,{"senderId":"no"}]},"senderId":"0181a2b3"}"#
            ),
            Some("0181A2B3".into())
        );
        assert_eq!(k.key(t, br#"{"senderId":"0181a2b"}"#), None);
        assert_eq!(k.key(t, br#"{"senderId":"0181a2bz"}"#), None);
        assert_eq!(k.key(t, br#"{"senderId":12345678}"#), None);
        assert_eq!(k.key(t, br#"{"senderId":"0181a2b3"} trailing"#), None);
        assert_eq!(k.key(t, b"not json"), None);
        assert_eq!(k.key(t, br#"["0181a2b3"]"#), None);
    }

    #[test]
    fn key_from_topic_and_headers() {
        let k = KeyRule {
            from: KeyFrom::Topic(1),
            uppercase: false,
            hex_len: None,
        };
        assert_eq!(k.key("gateways/gw-1/telegrams", b""), Some("gw-1".into()));
        assert_eq!(k.key("gateways", b""), None);
        let rules = [HeaderRule {
            name: "gateway".into(),
            topic_level: 1,
        }];
        assert_eq!(
            headers(&rules, "gateways/gw-9/telegrams").collect::<Vec<_>>(),
            [("gateway", "gw-9")]
        );
        assert_eq!(headers(&rules, "x").collect::<Vec<_>>(), [("gateway", "")]);
    }

    #[test]
    fn first_matching_route_wins() {
        let routes = [
            Route {
                filter: "gateways/test/#".into(),
                kafka_topic: "test".into(),
            },
            Route {
                filter: "gateways/+/telegrams".into(),
                kafka_topic: "telegrams".into(),
            },
        ];
        assert_eq!(
            find(&routes, "gateways/test/telegrams")
                .unwrap()
                .kafka_topic,
            "test"
        );
        assert_eq!(
            find(&routes, "gateways/a/telegrams").unwrap().kafka_topic,
            "telegrams"
        );
        assert!(find(&routes, "other").is_none());
    }
}
