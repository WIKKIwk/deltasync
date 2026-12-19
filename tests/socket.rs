#![cfg(feature = "axum")]
mod common;
use axum::Router;
use common::{connect, read};
use deltasync::Feed;
use serde_json::{Value, json};

#[tokio::test]
async fn websocket_snapshot_live_update_and_reconnect() {
    let feed = Feed::new(vec![json!({"id":"a","state":"open"})]).unwrap();
    let mut first = connect(Router::new().route("/queue", feed.route()), Value::Null).await;
    let initial = read(&mut first).await;
    assert_eq!(initial["rows"][0]["state"], "open");
    feed.publish(vec![json!({"id":"a","state":"closed"})])
        .unwrap();
    let changed = read(&mut first).await;
    assert_eq!(changed["changes"][0]["set"]["a"]["state"], "closed");
    drop(first);
    let mut next = connect(
        Router::new().route("/queue", feed.route()),
        initial["cursor"].clone(),
    )
    .await;
    assert_eq!(read(&mut next).await, changed);
}
