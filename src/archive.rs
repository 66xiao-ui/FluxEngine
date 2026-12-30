//! Compact in-memory terminal record only; never used as a durable format.
//! Exact integer/float representation and nested values. Oversized/deep data stays unpacked.
use crate::{Job, JobSpec, Lane, Status};
use serde_json::{Map, Number, Value};

pub(crate) struct PackedJob(Box<[u8]>);
const MAX_DEPTH: usize = 64;
fn u32v(b: &mut Vec<u8>, x: u32) {
    b.extend_from_slice(&x.to_le_bytes());
}
fn u64v(b: &mut Vec<u8>, x: u64) {
    b.extend_from_slice(&x.to_le_bytes());
}
fn count(b: &mut Vec<u8>, x: usize) -> Option<()> {
    u32v(b, u32::try_from(x).ok()?);
    Some(())
}
fn string(b: &mut Vec<u8>, x: &str) -> Option<()> {
    count(b, x.len())?;
    b.extend_from_slice(x.as_bytes());
    Some(())
}
fn optstr(b: &mut Vec<u8>, x: Option<&str>) -> Option<()> {
    b.push(u8::from(x.is_some()));
    if let Some(x) = x {
        string(b, x)?;
    }
    Some(())
}
fn value(b: &mut Vec<u8>, x: &Value, depth: usize) -> Option<()> {
    if depth > MAX_DEPTH {
        return None;
    }
    match x {
        Value::Null => b.push(0),
        Value::Bool(false) => b.push(1),
        Value::Bool(true) => b.push(2),
        Value::Number(n) => {
            if n.is_f64() {
                b.push(3);
                u64v(b, n.as_f64()?.to_bits());
            } else if let Some(i) = n.as_i64() {
                if let Ok(v) = i32::try_from(i) {
                    b.push(4);
                    u32v(b, v as u32);
                } else {
                    b.push(5);
                    u64v(b, i as u64);
                }
            } else {
                b.push(6);
                u64v(b, n.as_u64()?);
            }
        }
        Value::String(s) => {
            b.push(7);
            string(b, s)?;
        }
        Value::Array(a) => {
            b.push(8);
            count(b, a.len())?;
            for v in a {
                value(b, v, depth + 1)?;
            }
        }
        Value::Object(o) => {
            b.push(9);
            count(b, o.len())?;
            for (k, v) in o {
                string(b, k)?;
                value(b, v, depth + 1)?;
            }
        }
    }
    Some(())
}
struct Read<'a> {
    b: &'a [u8],
    at: usize,
}
impl<'a> Read<'a> {
    fn take(&mut self, n: usize) -> &'a [u8] {
        let end = self.at.checked_add(n).expect("packed length");
        let v = &self.b[self.at..end];
        self.at = end;
        v
    }
    fn b(&mut self) -> u8 {
        self.take(1)[0]
    }
    fn u32(&mut self) -> u32 {
        u32::from_le_bytes(self.take(4).try_into().unwrap())
    }
    fn u64(&mut self) -> u64 {
        u64::from_le_bytes(self.take(8).try_into().unwrap())
    }
    fn string(&mut self) -> String {
        let n = self.u32() as usize;
        std::str::from_utf8(self.take(n))
            .expect("validated UTF-8")
            .to_owned()
    }
    fn optstr(&mut self) -> Option<String> {
        if self.b() != 0 {
            Some(self.string())
        } else {
            None
        }
    }
    fn value(&mut self) -> Value {
        match self.b() {
            0 => Value::Null,
            1 => Value::Bool(false),
            2 => Value::Bool(true),
            3 => Value::Number(Number::from_f64(f64::from_bits(self.u64())).expect("finite")),
            4 => Value::Number(Number::from(self.u32() as i32)),
            5 => Value::Number(Number::from(self.u64() as i64)),
            6 => Value::Number(Number::from(self.u64())),
            7 => Value::String(self.string()),
            8 => {
                let n = self.u32();
                Value::Array((0..n).map(|_| self.value()).collect())
            }
            9 => {
                let n = self.u32();
                let mut m = Map::new();
                for _ in 0..n {
                    let k = self.string();
                    m.insert(k, self.value());
                }
                Value::Object(m)
            }
            _ => unreachable!("private packed representation"),
        }
    }
}
impl PackedJob {
    pub(crate) fn new(j: &Job) -> Option<Self> {
        if !j.status.terminal() {
            return None;
        }
        let mut b = Vec::with_capacity(160);
        u64v(&mut b, j.id);
        b.push(match j.status {
            Status::Succeeded => 0,
            Status::Failed => 1,
            Status::Cancelled => 2,
            _ => return None,
        });
        b.push(match j.lane {
            Lane::Cpu => 0,
            Lane::Io => 1,
        });
        u32v(&mut b, j.attempt);
        count(&mut b, j.shard)?;
        u64v(&mut b, j.submitted_ms);
        u64v(&mut b, j.updated_ms);
        u64v(&mut b, j.available_ms);
        string(&mut b, &j.spec.kind)?;
        string(&mut b, &j.spec.shard_key)?;
        optstr(&mut b, j.spec.idempotency_key.as_deref())?;
        u32v(&mut b, j.spec.max_attempts);
        value(&mut b, &j.spec.payload, 0)?;
        b.push(u8::from(j.result.is_some()));
        if let Some(r) = &j.result {
            value(&mut b, r, 0)?;
        }
        optstr(&mut b, j.error.as_deref())?;
        Some(Self(b.into_boxed_slice()))
    }
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }
    pub(crate) fn job(&self) -> Job {
        let mut r = Read { b: &self.0, at: 0 };
        let id = r.u64();
        let status = match r.b() {
            0 => Status::Succeeded,
            1 => Status::Failed,
            2 => Status::Cancelled,
            _ => unreachable!(),
        };
        let lane = if r.b() == 0 { Lane::Cpu } else { Lane::Io };
        let attempt = r.u32();
        let shard = r.u32() as usize;
        let submitted_ms = r.u64();
        let updated_ms = r.u64();
        let available_ms = r.u64();
        let kind = r.string();
        let shard_key = r.string();
        let idempotency_key = r.optstr();
        let max_attempts = r.u32();
        let payload = r.value();
        let result = if r.b() != 0 { Some(r.value()) } else { None };
        let error = r.optstr();
        debug_assert_eq!(r.at, self.0.len());
        Job {
            id,
            status,
            attempt,
            lane,
            shard,
            submitted_ms,
            updated_ms,
            available_ms,
            spec: JobSpec {
                kind,
                payload,
                shard_key,
                idempotency_key,
                max_attempts,
            },
            result,
            error,
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn exact_roundtrip() {
        let j = Job {
            id: 99,
            status: Status::Succeeded,
            attempt: 2,
            lane: Lane::Io,
            shard: 17,
            submitted_ms: 1,
            updated_ms: 3,
            available_ms: 2,
            spec: JobSpec {
                kind: "x".into(),
                payload: json!({"🧪":[null,false,true,-2147483649i64,i32::MIN,u64::MAX,0.1,-0.0,{"x":"\n"}]}),
                shard_key: "k".into(),
                idempotency_key: Some("idem".into()),
                max_attempts: 3,
            },
            result: Some(json!({"v":-0.003417906824813219})),
            error: None,
        };
        let p = PackedJob::new(&j).unwrap();
        let d = p.job();
        assert_eq!(j.spec, d.spec);
        assert_eq!(j.result, d.result);
        assert_eq!(
            serde_json::to_vec(&j).unwrap(),
            serde_json::to_vec(&d).unwrap()
        );
        assert!(p.len() < serde_json::to_vec(&j).unwrap().len());
    }
    #[test]
    fn deep_value_safe_fallback() {
        let mut v = Value::Null;
        for _ in 0..70 {
            v = Value::Array(vec![v]);
        }
        let j = Job {
            id: 1,
            status: Status::Cancelled,
            attempt: 0,
            lane: Lane::Cpu,
            shard: 0,
            submitted_ms: 0,
            updated_ms: 0,
            available_ms: 0,
            spec: JobSpec {
                kind: "x".into(),
                payload: v,
                shard_key: "x".into(),
                idempotency_key: None,
                max_attempts: 1,
            },
            result: None,
            error: None,
        };
        assert!(PackedJob::new(&j).is_none());
    }
}
