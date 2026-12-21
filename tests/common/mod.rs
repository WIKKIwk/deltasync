use axum::Router;
use futures_util::{SinkExt, StreamExt};
use hyper_util::{rt::TokioIo, service::TowerToHyperService};
use serde_json::{Value, json};
use tokio_tungstenite::{client_async, tungstenite::Message};

pub async fn connect(
    app: Router,
    cursor: Value,
) -> tokio_tungstenite::WebSocketStream<tokio::io::DuplexStream> {
    let mut stream = handshake(app).await;
    stream
        .send(Message::text(json!({"v":1,"cursor":cursor}).to_string()))
        .await
        .unwrap();
    stream
}

pub async fn handshake(app: Router) -> tokio_tungstenite::WebSocketStream<tokio::io::DuplexStream> {
    let (client, server) = tokio::io::duplex(8192);
    tokio::spawn(
        hyper::server::conn::http1::Builder::new()
            .serve_connection(TokioIo::new(server), TowerToHyperService::new(app))
            .with_upgrades(),
    );
    client_async("ws://example.test/queue", client)
        .await
        .unwrap()
        .0
}
pub async fn read(
    stream: &mut tokio_tungstenite::WebSocketStream<tokio::io::DuplexStream>,
) -> Value {
    let msg = tokio::time::timeout(std::time::Duration::from_secs(2), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    serde_json::from_str(msg.to_text().unwrap()).unwrap()
}
