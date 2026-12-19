#![cfg(feature = "axum")]
use axum::Router;
use deltasync::Feed;
use futures_util::{SinkExt, StreamExt};
use hyper_util::{rt::TokioIo, service::TowerToHyperService};
use serde_json::{Value, json};
use tokio_tungstenite::{client_async, tungstenite::Message};

async fn connect(
    feed: &Feed,
    cursor: Value,
) -> tokio_tungstenite::WebSocketStream<tokio::io::DuplexStream> {
    let (client, server) = tokio::io::duplex(8192);
    let app = Router::new().route("/queue", feed.route());
    tokio::spawn(
        hyper::server::conn::http1::Builder::new()
            .serve_connection(TokioIo::new(server), TowerToHyperService::new(app))
            .with_upgrades(),
    );
    let (mut stream, _) = client_async("ws://example.test/queue", client)
        .await
        .unwrap();
    stream
        .send(Message::text(json!({"v":1,"cursor":cursor}).to_string()))
        .await
        .unwrap();
    stream
}
async fn read(stream: &mut tokio_tungstenite::WebSocketStream<tokio::io::DuplexStream>) -> Value {
    let msg = tokio::time::timeout(std::time::Duration::from_secs(2), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    serde_json::from_str(msg.to_text().unwrap()).unwrap()
}
#[tokio::test]
async fn websocket_snapshot_live_update_and_reconnect() {
    let feed = Feed::new(vec![json!({"id":"a","state":"open"})]).unwrap();
    let mut first = connect(&feed, Value::Null).await;
    let initial = read(&mut first).await;
    assert_eq!(initial["rows"][0]["state"], "open");
    feed.publish(vec![json!({"id":"a","state":"closed"})])
        .unwrap();
    let changed = read(&mut first).await;
    assert_eq!(changed["changes"][0]["set"]["a"]["state"], "closed");
    drop(first);
    let mut next = connect(&feed, initial["cursor"].clone()).await;
    assert_eq!(read(&mut next).await, changed);
}
