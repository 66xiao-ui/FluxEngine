use flux_engine::{Config, Engine, HandlerError, JobSpec, Lane, Registry};
use serde_json::json;
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut registry = Registry::default();
    registry.register("square", Lane::Cpu, |_, v| {
        let n = v
            .as_i64()
            .ok_or_else(|| HandlerError::permanent("expected integer"))?;
        n.checked_mul(n)
            .map(|x| json!(x))
            .ok_or_else(|| HandlerError::permanent("overflow"))
    })?;
    let engine = Engine::start(Config::default(), registry)?;
    let client = engine.client();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let ack = client
            .submit(JobSpec {
                kind: "square".into(),
                payload: json!(12),
                shard_key: "math".into(),
                idempotency_key: Some("example-1".into()),
                max_attempts: 3,
            })
            .await?;
        loop {
            let Some(j) = client
                .wait(ack.id, std::time::Duration::from_secs(1))
                .await?
            else {
                continue;
            };
            if j.status.terminal() {
                println!("{}", serde_json::to_string_pretty(&j)?);
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        Ok::<(), Box<dyn std::error::Error>>(())
    })?;
    engine.shutdown()?;
    Ok(())
}
