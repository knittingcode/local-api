use anyhow::{Context, Result, ensure};
use serde::de::{self, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};
use std::{fmt, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    time::timeout,
};
use uuid::Uuid;

const FRAME: usize = 262_144;
pub const DEADLINE: Duration = Duration::from_secs(5);

struct Strict<const DEPTH: usize>(Value);

struct Tree(usize);

impl<'de> de::DeserializeSeed<'de> for Tree {
    type Value = Value;
    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        if self.0 > 32 {
            return Err(de::Error::custom("JSON nesting exceeds 32"));
        }
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Tree {
    type Value = Value;
    fn expecting(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str("bounded interoperable JSON")
    }
    fn visit_map<M: MapAccess<'de>>(self, mut source: M) -> Result<Value, M::Error> {
        let mut output = Map::new();
        while let Some(key) = source.next_key::<String>()? {
            if output.contains_key(&key) {
                return Err(de::Error::custom("duplicate JSON key"));
            }
            output.insert(key, source.next_value_seed(Tree(self.0 + 1))?);
        }
        Ok(Value::Object(output))
    }
    fn visit_seq<S: SeqAccess<'de>>(self, mut source: S) -> Result<Value, S::Error> {
        let mut output = Vec::new();
        while let Some(value) = source.next_element_seed(Tree(self.0 + 1))? {
            output.push(value);
        }
        Ok(Value::Array(output))
    }
    fn visit_unit<E: de::Error>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_str<E: de::Error>(self, value: &str) -> Result<Value, E> {
        Ok(Value::from(value))
    }
    fn visit_bool<E: de::Error>(self, value: bool) -> Result<Value, E> {
        Ok(Value::from(value))
    }
    fn visit_i64<E: de::Error>(self, value: i64) -> Result<Value, E> {
        if value.unsigned_abs() > (1 << 53) - 1 {
            return Err(E::custom("integer outside interoperable range"));
        }
        Ok(Value::from(value))
    }
    fn visit_u64<E: de::Error>(self, value: u64) -> Result<Value, E> {
        if value > (1 << 53) - 1 {
            return Err(E::custom("integer outside interoperable range"));
        }
        Ok(Value::from(value))
    }
    fn visit_f64<E: de::Error>(self, value: f64) -> Result<Value, E> {
        serde_json::Number::from_f64(value)
            .map(Value::Number)
            .ok_or_else(|| E::custom("nonfinite JSON number"))
    }
}

impl<'de, const DEPTH: usize> Deserialize<'de> for Strict<DEPTH> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        de::DeserializeSeed::deserialize(Tree(DEPTH), deserializer).map(Self)
    }
}

pub fn parse(bytes: &[u8], ipc_body: bool) -> Result<Value> {
    validate_integers(bytes)?;
    if ipc_body {
        Ok(serde_json::from_slice::<Strict<2>>(bytes)?.0)
    } else {
        Ok(serde_json::from_slice::<Strict<1>>(bytes)?.0)
    }
}

// serde_json represents integers beyond u64/i64 as floating-point values.
// Check integer tokens before that conversion loses their original magnitude.
fn validate_integers(bytes: &[u8]) -> Result<()> {
    let mut at = 0;
    while let Some(&byte) = bytes.get(at) {
        let start = at;
        at += 1;
        match byte {
            b'"' => {
                while let Some(&byte) = bytes.get(at) {
                    at += 1;
                    match byte {
                        b'"' => break,
                        b'\\' => at += 1,
                        _ => {}
                    }
                }
            }
            b'-' | b'0'..=b'9' => {
                while bytes.get(at).is_some_and(|byte| {
                    matches!(byte, b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-')
                }) {
                    at += 1;
                }
                let token = &bytes[start..at];
                if !token.iter().any(|byte| matches!(byte, b'.' | b'e' | b'E')) {
                    ensure!(
                        std::str::from_utf8(token)?
                            .parse::<i64>()
                            .is_ok_and(|value| value.unsigned_abs() <= (1 << 53) - 1),
                        "integer outside interoperable range"
                    );
                }
            }
            _ => {}
        }
    }
    Ok(())
}

#[derive(Debug, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum Worker {
    Hello {
        plugin_id: String,
        release: String,
        versions: Vec<String>,
    },
    Register {
        session_id: String,
        contract_sha256: String,
        operations: Vec<String>,
        topics: Vec<String>,
    },
    Result {
        session_id: String,
        id: String,
        status: u16,
        #[serde(default, deserialize_with = "present_body")]
        body: Option<Value>,
    },
    Failure {
        session_id: String,
        id: String,
        code: Failure,
    },
    Publish {
        session_id: String,
        topic: String,
        data: Value,
    },
    Pong {
        session_id: String,
        id: String,
    },
    Fatal {
        code: Fatal,
    },
}

fn present_body<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Failure {
    Unavailable,
    Timeout,
    Internal,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Fatal {
    ProtocolError,
    Incompatible,
    RegistrationDenied,
    LimitExceeded,
    ShuttingDown,
}

pub fn valid_id(value: &str) -> bool {
    Uuid::parse_str(value).is_ok_and(|id| id.to_string() == value)
}

pub async fn receive(reader: &mut (impl AsyncRead + Unpin)) -> Result<Worker> {
    let first = reader.read_u8().await?;
    timeout(DEADLINE, async {
        let mut header = [first, 0, 0, 0];
        reader.read_exact(&mut header[1..]).await?;
        let size = u32::from_be_bytes(header) as usize;
        ensure!((1..=FRAME).contains(&size), "invalid frame size");
        let mut data = vec![0; size];
        reader.read_exact(&mut data).await?;
        let mut value = parse(&data, false)?;
        let map = value.as_object_mut().context("expected frame object")?;
        if let Some(extensions) = map.remove("extensions") {
            ensure!(extensions.is_object(), "invalid extensions");
        }
        Ok(serde_json::from_value(value)?)
    })
    .await?
}

pub async fn send(writer: &mut (impl AsyncWrite + Unpin), message: &Value) -> Result<()> {
    let data = serde_json::to_vec(message)?;
    ensure!(
        (1..=FRAME).contains(&data.len()),
        "invalid outbound frame size"
    );
    timeout(DEADLINE, async {
        writer.write_u32(data.len() as u32).await?;
        writer.write_all(&data).await
    })
    .await??;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_duplicate_keys_and_large_integers() {
        assert!(parse(br#"{"a":{"b":1,"b":2}}"#, false).is_err());
        assert!(parse(b"9007199254740992", false).is_err());
        assert_eq!(parse(b"null", true).unwrap(), Value::Null);
    }

    #[tokio::test]
    async fn framed_result_distinguishes_null_from_absence() {
        let (mut writer, mut reader) = tokio::io::duplex(1024);
        send(
            &mut writer,
            &serde_json::json!({
                "type":"result", "sessionId":"a", "id":"b", "status":200, "body":null
            }),
        )
        .await
        .unwrap();
        assert!(matches!(
            receive(&mut reader).await.unwrap(),
            Worker::Result {
                body: Some(Value::Null),
                ..
            }
        ));
    }
}
