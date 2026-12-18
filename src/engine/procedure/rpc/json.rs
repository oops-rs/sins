//! Transport-free JSON-RPC 2.0 subset. Limit the complete document to 256 KiB,
//! at most 32 batch entries and IDs to 128 UTF-8 bytes or safe integers.
//! Each operation requires a reply ID. Ignore notifications without executing
//! them. Validate the whole document before handling any entry. A syntactically
//! valid batch runs in input order, with no rollback across entries.

use super::Fault;
use serde::de::{Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value, json};
use std::fmt;

const MAX_BYTES: usize = 256 * 1024;
const MAX_BATCH: usize = 32;
const MAX_ID_BYTES: usize = 128;
const MAX_INTEGER: u64 = (1 << 53) - 1;

// Decoding straight to Value silently overwrites duplicate members. Track
// invalid subtrees until we know where one batch entry ends.
enum Input {
    Value(Value),
    Array(Vec<Input>),
    Invalid,
}

impl Input {
    fn value(self) -> Option<Value> {
        match self {
            Self::Value(v) => Some(v),
            Self::Array(items) => items
                .into_iter()
                .map(Self::value)
                .collect::<Option<Vec<_>>>()
                .map(Value::Array),
            Self::Invalid => None,
        }
    }
}

impl<'de> Deserialize<'de> for Input {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(Decode)
    }
}

struct Decode;
impl<'de> Visitor<'de> for Decode {
    type Value = Input;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON value")
    }

    fn visit_unit<E>(self) -> Result<Input, E> {
        Ok(Input::Value(Value::Null))
    }
    fn visit_bool<E>(self, x: bool) -> Result<Input, E> {
        Ok(Input::Value(x.into()))
    }
    fn visit_i64<E>(self, x: i64) -> Result<Input, E> {
        Ok(Input::Value(x.into()))
    }
    fn visit_u64<E>(self, x: u64) -> Result<Input, E> {
        Ok(Input::Value(x.into()))
    }
    fn visit_f64<E>(self, x: f64) -> Result<Input, E> {
        Ok(Input::Value(x.into()))
    }
    fn visit_str<E>(self, x: &str) -> Result<Input, E> {
        Ok(Input::Value(x.into()))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Input, A::Error> {
        let mut items = Vec::new();
        while let Some(item) = seq.next_element()? {
            items.push(item);
        }
        Ok(Input::Array(items))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Input, A::Error> {
        let mut obj = Map::new();
        let mut valid = true;
        while let Some((key, item)) = map.next_entry::<String, Input>()? {
            valid &= item.value().is_some_and(|v| obj.insert(key, v).is_none());
        }
        Ok(if valid {
            Input::Value(Value::Object(obj))
        } else {
            Input::Invalid
        })
    }
}

fn error(id: Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
}

fn invalid() -> Value {
    error(Value::Null, -32600, "Invalid Request")
}

pub(super) async fn dispatch<F, Fut>(bytes: &[u8], handler: F) -> Option<Vec<u8>>
where
    F: Fn(String, Value) -> Fut,
    Fut: Future<Output = Result<Value, Fault>>,
{
    let encode = |v: Value| Some(v.to_string().into_bytes());
    if bytes.len() > MAX_BYTES {
        return encode(invalid());
    }
    let (items, batch) = match serde_json::from_slice::<Input>(bytes) {
        Err(_) => return encode(error(Value::Null, -32700, "Parse error")),
        Ok(Input::Array(items)) if (1..=MAX_BATCH).contains(&items.len()) => (items, true),
        Ok(Input::Array(_)) => return encode(invalid()),
        Ok(item) => (vec![item], false),
    };
    let mut replies = Vec::new();
    for item in items {
        if let Some(reply) = request(item, &handler).await {
            replies.push(reply);
        }
    }
    if replies.is_empty() {
        None
    } else if batch {
        encode(Value::Array(replies))
    } else {
        replies.pop().and_then(encode)
    }
}

async fn request<F, Fut>(item: Input, handler: &F) -> Option<Value>
where
    F: Fn(String, Value) -> Fut,
    Fut: Future<Output = Result<Value, Fault>>,
{
    let Input::Value(Value::Object(mut obj)) = item else {
        return Some(invalid());
    };
    let Some(Value::String(method)) = obj.remove("method") else {
        return Some(invalid());
    };
    let params = obj
        .remove("params")
        .unwrap_or_else(|| Value::Object(Map::new()));
    let id = obj.remove("id");
    if obj.remove("jsonrpc").as_ref().and_then(Value::as_str) != Some("2.0") || !obj.is_empty() {
        return Some(invalid());
    }
    let id = id?;
    let valid_id = match &id {
        Value::String(s) => s.len() <= MAX_ID_BYTES,
        Value::Number(n) => n.as_i64().is_some_and(|x| x.unsigned_abs() <= MAX_INTEGER),
        _ => false,
    };
    if !valid_id {
        return Some(invalid());
    }
    if !(params.is_object() || params.is_array()) {
        return Some(error(id, -32602, "Invalid params"));
    }
    Some(match handler(method, params).await {
        Ok(result) => json!({"jsonrpc":"2.0","id":id,"result":result}),
        Err(fault) => error(id, fault.code, fault.message),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    async fn run(raw: &str, expected_calls: usize) -> Option<Value> {
        let calls = Cell::new(0);
        let reply = dispatch(raw.as_bytes(), |method, params| {
            calls.set(calls.get() + 1);
            std::future::ready(if method == "echo" {
                Ok(params)
            } else {
                Err(Fault {
                    code: -32601,
                    message: "Method not found",
                })
            })
        })
        .await;
        assert_eq!(calls.get(), expected_calls);
        reply.map(|r| serde_json::from_slice(&r).unwrap())
    }

    #[tokio::test]
    async fn validates_before_dispatch_and_never_rounds_ids() {
        let good = json!({"jsonrpc":"2.0","method":"echo","id":MAX_INTEGER});
        assert_eq!(run(&good.to_string(), 1).await.unwrap()["id"], MAX_INTEGER);
        for id in [
            Value::Null,
            json!(MAX_INTEGER + 1),
            json!(1.5),
            json!("a".repeat(MAX_ID_BYTES + 1)),
        ] {
            let mut bad = good.clone();
            bad["id"] = id;
            assert_eq!(run(&bad.to_string(), 0).await, Some(invalid()));
        }
        let broken = format!("[{good},");
        assert_eq!(run(&broken, 0).await.unwrap()["error"]["code"], -32700);
        let large = json!(vec![good; MAX_BATCH + 1]);
        assert_eq!(run(&large.to_string(), 0).await, Some(invalid()));
        assert_eq!(run(&" ".repeat(MAX_BYTES + 1), 0).await, Some(invalid()));
    }

    #[tokio::test]
    async fn batch_rejects_duplicate_members_at_any_depth_and_skips_notifications() {
        assert!(
            run(r#"[{"jsonrpc":"2.0","method":"echo"}]"#, 0)
                .await
                .is_none()
        );
        let raw = r#"[
            {"jsonrpc":"2.0","method":"echo","id":2,"id":2},
            {"jsonrpc":"2.0","method":"echo","id":3,"params":[{"x":1,"\u0078":2}]},
            {"jsonrpc":"2.0","method":"echo"},
            {"jsonrpc":"2.0","method":"echo","id":"a","params":[1]},
            {"jsonrpc":"2.0","method":"missing","id":-1},
            {"jsonrpc":"2.0","method":"echo","id":4,"params":null}
        ]"#;
        let reply = run(raw, 2).await.unwrap();
        assert_eq!(
            reply,
            json!([invalid(),invalid(),
            {"jsonrpc":"2.0","id":"a","result":[1]},
            error(json!(-1),-32601,"Method not found"),
            error(json!(4),-32602,"Invalid params")])
        );
    }
}
