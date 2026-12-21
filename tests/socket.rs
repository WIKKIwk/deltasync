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

#[tokio::test(start_paused = true)]
async fn initial_reply_needs_no_timer_and_heartbeat_still_enforces_pong() {
    use futures_util::{FutureExt, SinkExt, StreamExt};
    use tokio::time::{Duration, Instant, advance};
    use tokio_tungstenite::tungstenite::Message;

    let feed = Feed::new(vec![json!({"id":"a"})]).unwrap();
    let start = Instant::now();
    let mut socket = connect(Router::new().route("/queue", feed.route()), Value::Null).await;
    let first = read(&mut socket).await;
    assert_eq!(first["rows"][0]["id"], "a");
    assert_eq!(Instant::now(), start);
    let mut resumed = connect(
        Router::new().route("/queue", feed.route()),
        first["cursor"].clone(),
    )
    .await;
    assert_eq!(read(&mut resumed).await["changes"], json!([]));
    assert_eq!(Instant::now(), start);
    drop(resumed);
    advance(Duration::from_secs(24)).await;
    tokio::task::yield_now().await;
    assert!(socket.next().now_or_never().is_none());
    advance(Duration::from_secs(1)).await;
    assert!(matches!(socket.next().await, Some(Ok(Message::Ping(_)))));
    assert_eq!(start.elapsed(), Duration::from_secs(25));
    socket.flush().await.unwrap();
    // Delivery after the pong establishes that this socket is still live.
    tokio::task::yield_now().await;
    feed.publish(vec![]).unwrap();
    assert_eq!(read(&mut socket).await["cursor"]["rev"], 1);
    advance(Duration::from_secs(25)).await;
    assert!(matches!(socket.next().await, Some(Ok(Message::Ping(_)))));
    // Don't poll the client until the next deadline, leaving its pong unsent.
    advance(Duration::from_secs(25)).await;
    tokio::task::yield_now().await;
    assert!(matches!(socket.next().await, None | Some(Err(_))));
}

#[tokio::test(start_paused = true)]
async fn a_blocked_snapshot_still_times_out() {
    use futures_util::StreamExt;
    use tokio::time::{Duration, advance};

    // The duplex transport holds only 8 KiB. Leave the first write pending.
    let feed = Feed::new(vec![json!({"id":"a","value":"x".repeat(256*1024)})]).unwrap();
    let mut socket = connect(Router::new().route("/queue", feed.route()), Value::Null).await;
    tokio::task::yield_now().await;
    advance(Duration::from_secs(16)).await;
    tokio::task::yield_now().await;
    assert!(matches!(socket.next().await, Some(Err(_)) | None));
}

#[tokio::test]
async fn a_shared_feed_negotiates_batch_support_per_socket() {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;
    let rows = |s| {
        (1..=12)
            .map(|id| json!({"id":id.to_string(),"status":s}))
            .collect()
    };
    let feed = Feed::new(rows(0)).unwrap();
    let app = Router::new().route("/queue", feed.route());
    let mut original = connect(app.clone(), Value::Null).await;
    let start = read(&mut original).await;
    let mut compact = common::handshake(app).await;
    compact
        .send(Message::text(r#"{"v":1,"set_many":true}"#))
        .await
        .unwrap();
    assert_eq!(read(&mut compact).await, start);
    feed.publish(rows(4)).unwrap();
    let legacy = read(&mut original).await;
    let grouped = read(&mut compact).await;
    assert_eq!(legacy["cursor"], grouped["cursor"]);
    assert_eq!(legacy["base"], grouped["base"]);
    let patches = legacy["changes"][0]["set"].as_object().unwrap();
    let shared = &grouped["changes"][0]["set_many"];
    assert_eq!(shared["ids"], json!(patches.keys().collect::<Vec<_>>()));
    assert!(patches.values().all(|p| p == &shared["fields"]));
}

#[tokio::test]
async fn custom_and_legacy_upgrades_deliver_the_same_large_deltas() {
    use axum::{extract::ws::WebSocketUpgrade, routing::get};
    use deltasync::DeltaUpgrade;
    let feed = Feed::new(vec![json!({"id":"x","name":"a"})]).unwrap();
    let direct = feed.clone();
    let old = feed.clone();
    let mut one = connect(
        Router::new().route(
            "/queue",
            get(move |up: DeltaUpgrade| async move { direct.upgrade(up) }),
        ),
        Value::Null,
    )
    .await;
    let mut two = connect(
        Router::new().route(
            "/queue",
            get(move |up: WebSocketUpgrade| async move {
                deltasync::websocket_upgrade(up).on_upgrade(move |ws| old.serve(ws))
            }),
        ),
        Value::Null,
    )
    .await;
    assert_eq!(read(&mut one).await, read(&mut two).await);
    for n in [8192, 65536, 10] {
        let name = "x".repeat(n);
        feed.publish(vec![json!({"id":"x","name": name})]).unwrap();
        let direct = read(&mut one).await;
        assert_eq!(direct, read(&mut two).await);
        assert_eq!(direct["changes"][0]["set"]["x"]["name"], name);
    }
}

#[tokio::test]
async fn switching_authorized_feeds_uses_the_selected_snapshot_and_replay() {
    // The host selects a feed after authorization. The two users have
    // overlapping row IDs, the same endpoint and matching revision numbers.
    let route = |feed: &Feed| Router::new().route("/queue", feed.route());
    let a = Feed::new(vec![json!({"id":"1","label":"A"})]).unwrap();
    let b = Feed::new(vec![json!({"id":"1","label":"B"})]).unwrap();
    let mut first = connect(route(&a), Value::Null).await;
    let previous = read(&mut first).await;
    drop(first);
    let mut next = connect(route(&b), previous["cursor"].clone()).await;
    let snapshot = read(&mut next).await;
    assert_eq!(snapshot["rows"], json!([{"id":"1","label":"B"}]));
    assert_ne!(snapshot["cursor"]["epoch"], previous["cursor"]["epoch"]);
    assert!(snapshot.get("changes").is_none());

    a.publish(vec![json!({"id":"1","label":"A2"})]).unwrap();
    b.publish(vec![json!({"id":"1","label":"B2"})]).unwrap();
    let live = read(&mut next).await;
    assert_eq!(live["changes"], json!([{"set":{"1":{"label":"B2"}}}]));
    let mut resumed = connect(route(&b), snapshot["cursor"].clone()).await;
    assert_eq!(read(&mut resumed).await, live);
}

#[tokio::test(start_paused = true)]
async fn idle_connection_expires_before_any_feed_data_is_sent() {
    use futures_util::{FutureExt, StreamExt};
    use tokio::time::{Duration, advance};

    let feed = Feed::new(vec![json!({"id":"1"})]).unwrap();
    let mut client = common::handshake(Router::new().route("/queue", feed.route())).await;
    tokio::task::yield_now().await;
    advance(Duration::from_secs(9)).await;
    assert!(client.next().now_or_never().is_none());
    advance(Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert!(matches!(
        client.next().now_or_never(),
        Some(None | Some(Err(_)))
    ));
}
