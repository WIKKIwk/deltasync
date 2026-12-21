//! Local example only. An existing app can mount feed.route() on its router.
use axum::Router;
use deltasync::{Feed, Windows};
use serde_json::json;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut rows: Vec<_> = (1..=20)
        .map(|i| {
            json!({
                "id":format!("BOX-{i:03}"), "status":"queued"
            })
        })
        .collect();
    let feed = Feed::new(rows.clone())?;
    let depots = Feed::new(vec![json!({"id":"central","name":"Central depot"})])?;
    let windows = Windows::new()
        .with("parcels", feed.clone())
        .with("depots", depots);
    let app = Router::new()
        .route("/parcels", feed.route())
        .route("/windows", windows.route());
    // Pass 0 to have the OS choose an unused loopback port for tests.
    let port = std::env::args()
        .nth(1)
        .map(|p| p.parse::<u16>())
        .transpose()?
        .unwrap_or(8099);
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
    println!("Demo: ws://{}/parcels", listener.local_addr()?);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(2)).await;
            rows[0]["status"] = json!("loading");
            feed.publish(rows.clone()).unwrap();
            tokio::time::sleep(Duration::from_secs(2)).await;
            rows[0]["status"] = json!("queued");
            rows.rotate_left(1);
            feed.publish(rows.clone()).unwrap();
        }
    });
    axum::serve(listener, app).await?;
    Ok(())
}
