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

#[tokio::test]
async fn full_size_hello_large_snapshot_and_control_frames() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;

    let row = json!({"id":"a","value":"x".repeat(256*1024)});
    let feed = Feed::new(vec![row.clone()]).unwrap();
    let mut socket = common::handshake(Router::new().route("/queue", feed.route())).await;
    socket
        .send(Message::text(format!("{:<4096}", r#"{"v":1}"#)))
        .await
        .unwrap();
    assert_eq!(read(&mut socket).await["rows"][0], row);
    socket
        .send(Message::Ping(vec![7; 125].into()))
        .await
        .unwrap();
    let pong = tokio::time::timeout(std::time::Duration::from_secs(2), socket.next())
        .await
        .unwrap();
    assert_eq!(pong.unwrap().unwrap(), Message::Pong(vec![7; 125].into()));
    feed.publish(vec![json!({"id":"a","value":"new"})]).unwrap();
    assert_eq!(
        read(&mut socket).await["changes"][0]["set"]["a"]["value"],
        "new"
    );
}

#[tokio::test]
async fn oversized_hello_gets_no_feed_data() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;

    let feed = Feed::new(vec![json!({"id":"a"})]).unwrap();
    let mut socket = common::handshake(Router::new().route("/queue", feed.route())).await;
    socket
        .send(Message::text(format!("{:<4097}", r#"{"v":1}"#)))
        .await
        .unwrap();
    let response = tokio::time::timeout(std::time::Duration::from_secs(2), socket.next())
        .await
        .unwrap();
    assert!(matches!(
        response,
        None | Some(Err(_)) | Some(Ok(Message::Close(_)))
    ));
}
