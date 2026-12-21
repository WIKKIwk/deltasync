//! Keep one server alive through three full connect / deliver / disconnect waves.
use super::*;

fn verify_resume(frame: &Value, cursor: &Value, revision: usize) {
    assert_eq!(frame["cursor"], *cursor);
    if revision == 0 {
        assert_eq!(frame["changes"], json!([]));
    } else {
        Edit::Status.verify(frame, revision, revision);
    }
}

pub async fn run(db: PgPool, resources: Resources, mut cursor: Value) {
    let url = format!("ws://{ADDR}/orders");
    let mut waves = Vec::new();
    let mut resume = cursor.clone();
    metrics::reset(&db).await;
    let cold_mib = resources.server_mib();
    for rev in 1..=3 {
        // Simulate a checkpoint one delivery behind on subsequent reconnects.
        let hello = json!({"v":1,"cursor":resume}).to_string();
        let mut sockets = stream::iter(0..CLIENTS)
            .map(|_| {
                let (url, hello, cursor) = (&url, &hello, &cursor);
                async move {
                    let (mut ws, _) = connect_async(url.as_str()).await.unwrap();
                    ws.send(Message::text(hello.clone())).await.unwrap();
                    let ack = ws.next().await.unwrap().unwrap().into_text().unwrap();
                    verify_resume(&serde_json::from_str(&ack).unwrap(), cursor, rev - 1);
                    ws
                }
            })
            .buffer_unordered(48)
            .collect::<Vec<_>>()
            .await;
        assert_eq!(sockets.len(), CLIENTS);
        let connected = resources.server_mib();
        resume = cursor.clone();
        cursor["rev"] = json!(rev);
        let (id, value) = Edit::Status.params(rev);
        sqlx::query("UPDATE public.bench_orders SET status=$1 WHERE id=$2")
            .bind(value)
            .bind(id)
            .execute(&db)
            .await
            .unwrap();
        stream::iter(&mut sockets)
            .for_each_concurrent(None, |ws| {
                let cursor = &cursor;
                async move {
                    let data = ws.next().await.unwrap().unwrap().into_text().unwrap();
                    let frame: Value = serde_json::from_str(&data).unwrap();
                    assert_eq!(frame["cursor"], *cursor);
                    Edit::Status.verify(&frame, rev, rev);
                }
            })
            .await;
        let delivered = resources.server_mib();
        stream::iter(sockets)
            .for_each_concurrent(48, |mut ws| async move {
                ws.close(None).await.unwrap();
            })
            .await;
        tokio::time::sleep(Duration::from_millis(250)).await;
        waves.push(
            json!({"connected_mib": connected, "delivered_mib": delivered,
            "after_close_mib": resources.server_mib(), "revision": rev}),
        );
    }
    let result = json!({"rows":ROWS,"clients":CLIENTS,"cold_mib":cold_mib,"waves":waves,
        "sql": metrics::statements(&db,3,1,1).await});
    println!("BENCH_RESULT {result}");
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    #[should_panic]
    fn reconnect_requires_missing_update() {
        let cursor = json!({"rev":1});
        verify_resume(&json!({"base":0,"cursor":cursor,"changes":[]}), &cursor, 1);
    }
}
