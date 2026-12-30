//! Safe built-in examples: CPU data transformations and bounded simulated I/O.
use crate::{HandlerError, Lane, Registry};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
fn invalid(msg: &str) -> HandlerError {
    HandlerError::permanent(msg)
}
pub fn registry() -> Registry {
    let mut r = Registry::default();
    r.register("echo", Lane::Cpu, |_, v| Ok(v)).unwrap();
    r.register("sha256", Lane::Cpu, |_, v| {
        let data = v
            .as_str()
            .ok_or_else(|| invalid("sha256 expects a string"))?;
        Ok(json!({"sha256":hex::encode(Sha256::digest(data.as_bytes()))}))
    })
    .unwrap();
    r.register("stats", Lane::Cpu, |_, v| {
        let a = v
            .as_array()
            .ok_or_else(|| invalid("stats expects an integer array"))?;
        if a.is_empty() || a.len() > 8192 {
            return Err(invalid("stats requires 1..8192 integers"));
        }
        let mut sum = 0i64;
        let mut min = i64::MAX;
        let mut max = i64::MIN;
        for x in a {
            let n = x.as_i64().ok_or_else(|| invalid("non-integer value"))?;
            sum = sum
                .checked_add(n)
                .ok_or_else(|| invalid("integer sum overflow"))?;
            min = min.min(n);
            max = max.max(n);
        }
        Ok(json!({"count":a.len(),"sum":sum,"min":min,"max":max,"mean":sum as f64/a.len() as f64}))
    })
    .unwrap();
    r.register("group_count", Lane::Cpu, |_, v| {
        let a = v
            .as_array()
            .ok_or_else(|| invalid("group_count expects a string array"))?;
        if a.len() > 8192 {
            return Err(invalid("too many elements"));
        }
        let mut counts: BTreeMap<&str, u64> = BTreeMap::new();
        for x in a {
            let s = x.as_str().ok_or_else(|| invalid("non-string value"))?;
            *counts.entry(s).or_default() += 1;
        }
        Ok(json!(counts))
    })
    .unwrap();
    r.register("project", Lane::Cpu, |_, v| {
        let fields = v
            .get("fields")
            .and_then(Value::as_array)
            .ok_or_else(|| invalid("project requires fields array"))?;
        let records = v
            .get("records")
            .and_then(Value::as_array)
            .ok_or_else(|| invalid("project requires records array"))?;
        if fields.len() > 128 || records.len() > 4096 {
            return Err(invalid("projection too large"));
        }
        let keys: Vec<&str> = fields
            .iter()
            .map(|x| x.as_str().ok_or_else(|| invalid("field must be string")))
            .collect::<Result<_, _>>()?;
        let mut out = Vec::with_capacity(records.len());
        for rec in records {
            let o = rec
                .as_object()
                .ok_or_else(|| invalid("record must be object"))?;
            let projected: serde_json::Map<String, Value> = keys
                .iter()
                .filter_map(|k| o.get(*k).map(|v| ((*k).to_owned(), v.clone())))
                .collect();
            out.push(Value::Object(projected));
        }
        Ok(Value::Array(out))
    })
    .unwrap();
    // Deliberately no arbitrary outbound URL or code execution handler.
    // This bounded synthetic I/O handler is useful to test pool isolation.
    r.register("sleep_echo", Lane::Io, |_, v| {
        let ms = v
            .get("ms")
            .and_then(Value::as_u64)
            .ok_or_else(|| invalid("sleep_echo requires ms"))?;
        if ms > 1000 {
            return Err(invalid("maximum simulated wait is 1000 ms"));
        }
        std::thread::sleep(std::time::Duration::from_millis(ms));
        Ok(v.get("value").cloned().unwrap_or(Value::Null))
    })
    .unwrap();
    r
}
