#![cfg(feature = "axum")]
#[allow(dead_code)]
mod common;
use axum::Router;
use deltasync::{Feed, Windows};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::time::{Duration, timeout};
use tokio_tungstenite::{WebSocketStream, tungstenite::Message};

type Socket = WebSocketStream<tokio::io::DuplexStream>;
fn rows(n: u32) -> Vec<Value> {
    (1..=10)
        .map(|id| json!({"id":id.to_string(),"s":n}))
        .collect()
}
async fn open(s: &mut Socket, id: u32, name: &str, cursor: &Value) {
    s.send(Message::text(
        json!({"v":1,"op":"open","window":name,"id":id,"cursor":cursor,"set_many":true})
            .to_string(),
    ))
    .await
    .unwrap();
}
async fn read(s: &mut Socket, id: u32) -> String {
    let msg = timeout(Duration::from_secs(3), s.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let (tag, data) = msg.to_text().unwrap().split_once('\n').unwrap();
    assert_eq!(tag, id.to_string());
    data.to_owned()
}
async fn frame(s: &mut Socket, id: u32) -> Value {
    serde_json::from_str(&read(s, id).await).unwrap()
}
async fn connect(w: &Windows) -> Socket {
    common::handshake(Router::new().route("/queue", w.route())).await
}

#[tokio::test]
async fn independent_cursors_close_reopen_replay_and_denial() {
    let a = Feed::new(rows(0)).unwrap();
    let b = Feed::new(rows(10)).unwrap();
    let windows = Windows::new()
        .with("left", a.clone())
        .with("right", b.clone());
    let mut s = connect(&windows).await;
    open(&mut s, 1, "left", &Value::Null).await;
    let left = frame(&mut s, 1).await;
    open(&mut s, 2, "right", &left["cursor"]).await;
    let right = frame(&mut s, 2).await;
    assert_eq!(right["rows"], json!(rows(10)));
    open(&mut s, 3, "forbidden", &Value::Null).await;
    assert_eq!(read(&mut s, 3).await, "!denied");
    open(&mut s, 4, "left", &Value::Null).await;
    assert_eq!(read(&mut s, 4).await, "!busy");
    a.publish(rows(1)).unwrap();
    let changed = frame(&mut s, 1).await;
    assert_eq!(changed["changes"][0]["set_many"]["fields"]["s"], 1);
    s.send(Message::text(r#"{"v":1,"op":"close","id":1}"#))
        .await
        .unwrap();
    open(&mut s, 5, "unknown", &Value::Null).await;
    assert_eq!(read(&mut s, 5).await, "!denied");
    a.publish(rows(2)).unwrap();
    a.publish(rows(3)).unwrap();
    b.publish(rows(11)).unwrap();
    let latest = frame(&mut s, 2).await;
    assert_eq!(latest["base"], 0);
    open(&mut s, 6, "left", &changed["cursor"]).await;
    let replay = frame(&mut s, 6).await;
    assert_eq!(replay["changes"].as_array().unwrap().len(), 2);
    assert_eq!(replay["changes"][1]["set"]["1"]["s"], 3);
    drop(s);
    let mut s = connect(&windows).await;
    open(&mut s, 1, "right", &latest["cursor"]).await;
    open(&mut s, 2, "left", &right["cursor"]).await;
    assert_eq!(frame(&mut s, 1).await["changes"], json!([]));
    assert_eq!(frame(&mut s, 2).await["rows"], json!(rows(3)));
}

#[tokio::test]
async fn limit_and_reused_tag_do_not_expose_a_new_view() {
    let mut windows = Windows::new();
    for i in 1..=33 {
        windows = windows.with(i.to_string(), Feed::new(rows(i)).unwrap());
    }
    let mut s = connect(&windows).await;
    for i in 1..=32 {
        open(&mut s, i, &i.to_string(), &Value::Null).await;
        assert_eq!(frame(&mut s, i).await["rows"][0]["s"], i);
    }
    open(&mut s, 33, "33", &Value::Null).await;
    assert_eq!(read(&mut s, 33).await, "!busy");
    open(&mut s, 1, "33", &Value::Null).await;
    assert!(matches!(
        timeout(Duration::from_secs(2), s.next()).await.unwrap(),
        None | Some(Err(_)) | Some(Ok(Message::Close(_)))
    ));
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires disposable deltasync_test PostgreSQL"]
async fn losing_a_database_listener_leaves_other_windows_live() {
    use deltasync::postgres::PgSource;
    let db = sqlx::PgPool::connect(&std::env::var("DELTASYNC_TEST_DATABASE_URL").unwrap())
        .await
        .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT current_database()")
            .fetch_one(&db)
            .await
            .unwrap(),
        "deltasync_test"
    );
    let pg = PgSource::new("win_test", "SELECT 1 AS id")
        .unwrap()
        .start(&db)
        .await
        .unwrap();
    let b = Feed::new(rows(4)).unwrap();
    let windows = Windows::new().with("db", pg).with("memory", b.clone());
    let mut s = connect(&windows).await;
    open(&mut s, 1, "db", &Value::Null).await;
    open(&mut s, 2, "memory", &Value::Null).await;
    assert_eq!(frame(&mut s, 1).await["rows"][0]["id"], "1");
    assert_eq!(frame(&mut s, 2).await["rows"][0]["s"], 4);
    timeout(Duration::from_secs(4), db.close()).await.unwrap();
    assert_eq!(read(&mut s, 1).await, "!unavailable");
    open(&mut s, 3, "db", &Value::Null).await;
    assert_eq!(read(&mut s, 3).await, "!unavailable");
    b.publish(rows(5)).unwrap();
    assert_eq!(frame(&mut s, 2).await["cursor"]["rev"], 1);
}

#[tokio::test]
async fn idle_watch_survives_repeated_neighbor_updates_and_slot_removal() {
    let hot = Feed::new(rows(0)).unwrap();
    let idle = Feed::new(rows(90)).unwrap();
    let third = Feed::new(rows(100)).unwrap();
    let registry = Windows::new()
        .with("a", hot.clone())
        .with("b", idle.clone())
        .with("c", third.clone());
    let mut socket = connect(&registry).await;
    for (id, name) in [(1, "a"), (2, "b"), (3, "c")] {
        open(&mut socket, id, name, &Value::Null).await;
        assert_eq!(frame(&mut socket, id).await["cursor"]["rev"], 0);
    }
    for rev in 1..=24 {
        hot.publish(rows(rev)).unwrap();
        let delta = frame(&mut socket, 1).await;
        assert_eq!(delta["base"], rev - 1);
        assert_eq!(delta["cursor"]["rev"], rev);
    }
    socket
        .send(Message::text(r#"{"v":1,"op":"close","id":1}"#))
        .await
        .unwrap();
    open(&mut socket, 4, "absent", &Value::Null).await;
    assert_eq!(read(&mut socket, 4).await, "!denied");
    hot.publish(rows(25)).unwrap();
    idle.publish(rows(91)).unwrap();
    third.publish(rows(101)).unwrap();
    let mut tags = Vec::new();
    for _ in 0..2 {
        let msg = timeout(Duration::from_secs(2), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let (tag, body) = msg.to_text().unwrap().split_once('\n').unwrap();
        let delta: Value = serde_json::from_str(body).unwrap();
        assert_eq!(delta["base"], 0);
        assert_eq!(
            delta["changes"][0]["set_many"]["fields"]["s"],
            match tag {
                "2" => 91,
                "3" => 101,
                _ => panic!("stale window"),
            }
        );
        tags.push(tag.to_owned());
    }
    tags.sort();
    assert_eq!(tags, ["2", "3"]);
}

#[tokio::test]
async fn pipelined_resume_keeps_frames_independent_and_flushes_denials() {
    let a = Feed::new(rows(1)).unwrap();
    let b = Feed::new(rows(2)).unwrap();
    let left = json!(a.sync(None).cursor);
    let right = json!(b.sync(None).cursor);
    let registry = Windows::new().with("left", a.clone()).with("right", b);
    for name in ["right", "missing", "left"] {
        let mut s = connect(&registry).await;
        open(&mut s, 1, "left", &left).await;
        open(&mut s, 2, name, &right).await;
        assert_eq!(frame(&mut s, 1).await["changes"], json!([]));
        match name {
            "right" => assert_eq!(frame(&mut s, 2).await["cursor"], right),
            "left" => assert_eq!(read(&mut s, 2).await, "!busy"),
            _ => assert_eq!(read(&mut s, 2).await, "!denied"),
        }
    }
    let mut s = connect(&registry).await;
    open(&mut s, 1, "left", &left).await;
    assert_eq!(frame(&mut s, 1).await["cursor"], left);
    a.publish(rows(3)).unwrap();
    assert_eq!(frame(&mut s, 1).await["base"], 0);
}

#[tokio::test]
async fn negotiated_resume_checks_each_view_and_rejects_invalid_pairs() {
    let a = Feed::new(rows(0)).unwrap();
    let b = Feed::new(rows(1)).unwrap();
    let windows = Windows::new()
        .with("left", a.clone())
        .with("right", b.clone());
    let request = |id: u32, name: &str, feed: &Feed| {
        let cursor = json!(feed.sync(None).cursor);
        json!([id, name, cursor["epoch"], cursor["rev"], true])
    };
    let left = request(1, "left", &a);
    let right = request(2, "right", &b);
    let pair = |x: &Value, y: &Value| Message::text(json!([x, y]).to_string());
    let connect_pair = || {
        common::handshake_with_protocol(
            Router::new().route("/queue", windows.route()),
            Some("deltasync.resume.v1"),
        )
    };
    let mut s = connect_pair().await;
    s.send(pair(&left, &right)).await.unwrap();
    for (id, expected) in [(1, &left), (2, &right)] {
        let ack = frame(&mut s, id).await;
        assert_eq!(ack["cursor"]["epoch"], expected[2]);
        assert_eq!(ack["cursor"]["rev"], expected[3]);
        assert_eq!(ack["changes"], json!([]));
    }
    b.publish(rows(3)).unwrap();
    assert_eq!(frame(&mut s, 2).await["base"], 0);
    let mut s = connect_pair().await;
    s.send(pair(&request(1, "missing", &a), &right))
        .await
        .unwrap();
    assert_eq!(read(&mut s, 1).await, "!denied");
    assert_eq!(frame(&mut s, 2).await["base"], 0);
    let mut s = connect_pair().await;
    s.send(pair(&left, &request(2, "left", &a))).await.unwrap();
    assert_eq!(frame(&mut s, 1).await["cursor"]["epoch"], left[2]);
    assert_eq!(read(&mut s, 2).await, "!busy");
    for (mut client, message) in [
        (connect(&windows).await, pair(&left, &right)),
        (connect_pair().await, pair(&left, &left)),
        (
            connect_pair().await,
            pair(&left, &json!({"v":1,"op":"open","window":"right","id":2})),
        ),
        (
            connect_pair().await,
            Message::text(json!([left, right, right]).to_string()),
        ),
    ] {
        client.send(message).await.unwrap();
        assert!(matches!(
            timeout(Duration::from_secs(2), client.next())
                .await
                .unwrap(),
            None | Some(Err(_)) | Some(Ok(Message::Close(_)))
        ));
    }
}

#[tokio::test]
async fn queued_ack_precedes_large_fallback_and_both_windows_stay_live() {
    let a = Feed::new(rows(1)).unwrap();
    let big = json!({"id":"a", "note":"o‘zbek".repeat(20000)});
    let b = Feed::new(vec![big.clone()]).unwrap();
    let registry = Windows::new().with("a", a.clone()).with("b", b.clone());
    let mut s = common::handshake_with_protocol(
        Router::new().route("/queue", registry.route()),
        Some("deltasync.resume.v1"),
    )
    .await;
    // Valid on a, foreign on b. The second write must flush the first ACK.
    let c = json!(a.sync(None).cursor);
    let pair = json!([[1, "a", c["epoch"], 0, true], [2, "b", c["epoch"], 0, true]]);
    s.send(Message::text(pair.to_string())).await.unwrap();
    assert_eq!(frame(&mut s, 1).await["changes"], json!([]));
    assert_eq!(frame(&mut s, 2).await["rows"][0], big);
    a.publish(rows(3)).unwrap();
    assert_eq!(frame(&mut s, 1).await["base"], 0);
    b.publish(vec![]).unwrap();
    assert_eq!(frame(&mut s, 2).await["base"], 0);
}

#[tokio::test]
async fn dynamic_registration_preserves_the_original_feed_and_prior_registries() {
    use deltasync::WindowRegistrationError::{DuplicateName, InvalidName};
    let original = Feed::new(rows(1)).unwrap();
    let other = Feed::new(rows(2)).unwrap();
    let mut w = Windows::new().with("orders", original);
    let previous = w.clone();
    for name in [String::new(), " \t".to_owned(), "é".repeat(65)] {
        assert_eq!(w.try_register(name, other.clone()), Err(InvalidName));
    }
    assert_eq!(w.try_register("orders", other.clone()), Err(DuplicateName));
    let name = "é".repeat(64);
    w.try_register(&name, other).unwrap();

    let mut socket = connect(&w).await;
    open(&mut socket, 1, "orders", &Value::Null).await;
    assert_eq!(frame(&mut socket, 1).await["rows"], json!(rows(1)));
    open(&mut socket, 2, &name, &Value::Null).await;
    assert_eq!(frame(&mut socket, 2).await["rows"], json!(rows(2)));
    let mut previous_socket = connect(&previous).await;
    open(&mut previous_socket, 1, &name, &Value::Null).await;
    assert_eq!(read(&mut previous_socket, 1).await, "!denied");
}

#[test]
#[should_panic(expected = "duplicate window")]
fn fixed_registration_still_rejects_duplicates() {
    let feed = Feed::new(rows(1)).unwrap();
    Windows::new().with("a", feed.clone()).with("a", feed);
}
