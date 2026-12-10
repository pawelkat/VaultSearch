//! One-shot Zenoh GET of vault/caps. Not part of the installed agent.
use std::time::Duration;

#[tokio::main]
async fn main() {
    let connect = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "tcp/n910c.tailf52603.ts.net:7447".to_string());
    let mut config = zenoh::Config::default();
    config.insert_json5("mode", "\"client\"").expect("mode");
    config
        .insert_json5("connect/endpoints", &format!("[\"{connect}\"]"))
        .expect("connect");
    config
        .insert_json5("scouting/multicast/enabled", "false")
        .expect("scout");
    let session = zenoh::open(config).await.expect("open");
    tokio::time::sleep(Duration::from_millis(500)).await;

    for key in ["vault/caps/towerx", "vault/caps/**", "vault/presence/towerx"] {
        let replies = session
            .get(key)
            .target(zenoh::query::QueryTarget::All)
            .consolidation(zenoh::query::ConsolidationMode::None)
            .timeout(Duration::from_secs(6))
            .await
            .expect("get");
        let mut n = 0u32;
        while let Ok(reply) = replies.recv_async().await {
            n += 1;
            match reply.result() {
                Ok(sample) => {
                    let body = sample.payload().to_bytes();
                    println!("SAMPLE {}", sample.key_expr().as_str());
                    println!("{}", String::from_utf8_lossy(&body));
                }
                Err(e) => println!("REPLY-ERR key={key} {e}"),
            }
        }
        println!("COUNT key={key} {n}");
    }

    let sub = session
        .declare_subscriber("vault/caps/**")
        .await
        .expect("sub");
    let updates = tokio::time::timeout(Duration::from_secs(3), sub.recv_async()).await;
    match updates {
        Ok(Ok(sample)) => println!(
            "SUBSCRIBE sample {}",
            String::from_utf8_lossy(&sample.payload().to_bytes())
        ),
        Ok(Err(e)) => println!("SUBSCRIBE err {e}"),
        Err(_) => println!("SUBSCRIBE 0 updates in 3s"),
    }
}
