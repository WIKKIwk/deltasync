#![cfg(feature = "postgres")]
use deltasync::postgres::{PgSource, Status};
use serde_json::{Value, json};
use sqlx::{
    PgPool,
    postgres::{PgListener, PgPoolOptions},
};
use std::time::Duration;
use tokio::time::timeout;

fn keyed_hint(payload: &str) -> (u64, &str) {
    let (tag, hint) = payload
        .strip_prefix("ds2:")
        .unwrap()
        .split_once(':')
        .unwrap();
    let id = tag.parse::<u64>().unwrap();
    assert_ne!(id, 0);
    (id, hint)
}

async fn database() -> PgPool {
    let url = std::env::var("DELTASYNC_TEST_DATABASE_URL")
        .expect("set a dedicated DELTASYNC_TEST_DATABASE_URL");
    let pool = PgPool::connect(&url).await.unwrap();
    let db: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(db, "deltasync_test", "use an isolated test database");
    pool
}

#[tokio::test]
#[ignore = "requires disposable deltasync_test PostgreSQL"]
async fn scoped_read_and_transactional_notifications() {
    let pool = database().await;
    let mut listener = PgListener::connect_with(&pool).await.unwrap();
    let channel = format!("queue_{}", rand::random::<u64>());
    listener.listen(&channel).await.unwrap();
    let mut conn = pool.acquire().await.unwrap();
    sqlx::query("CREATE TEMP TABLE parcel(id bigint, owner text, priority int)")
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query("INSERT INTO parcel VALUES (1,'A',8),(2,'B',1),(3,'A',5)")
        .execute(&mut *conn)
        .await
        .unwrap();
    let source = PgSource::new(
        &channel,
        "SELECT id, priority FROM parcel WHERE owner=$1 ORDER BY priority, id;",
    )
    .unwrap()
    .bind("A")
    .unwrap();
    assert_eq!(
        source.load(&mut *conn).await.unwrap(),
        vec![
            json!({"id":"3","priority":5}),
            json!({"id":"1","priority":8})
        ]
    );
    let mut tx = pool.begin().await.unwrap();
    source.notify(&mut *tx).await.unwrap();
    tx.rollback().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    source.notify(&mut *tx).await.unwrap();
    assert!(
        timeout(Duration::from_millis(120), listener.recv())
            .await
            .is_err()
    );
    tx.commit().await.unwrap();
    let event = timeout(Duration::from_secs(4), listener.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(event.channel(), channel);
    assert!(event.payload().is_empty());
}

#[tokio::test]
#[ignore = "requires disposable deltasync_test PostgreSQL"]
async fn committed_changes_drive_deltas_and_invalid_rows_recover_without_new_notify() {
    let pool = database().await;
    let table = format!("parcel_{}", rand::random::<u64>());
    sqlx::query(&format!("CREATE TABLE {table}(id int, status text)"))
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(&format!(
        "INSERT INTO {table} VALUES (1,'waiting'),(2,'waiting')"
    ))
    .execute(&pool)
    .await
    .unwrap();
    let src = PgSource::new(&table, &format!("SELECT * FROM {table} ORDER BY id")).unwrap();
    let view = src.start(&pool).await.unwrap();
    let mut updates = view.subscribe();
    let mut status = view.status();
    let base = view.sync(None);
    assert_eq!(
        serde_json::from_str::<Value>(&base.text).unwrap()["rows"][0]["id"],
        "1"
    );
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(&format!("UPDATE {table} SET status='ready' WHERE id=1"))
        .execute(&mut *tx)
        .await
        .unwrap();
    src.notify(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    timeout(Duration::from_secs(5), updates.changed())
        .await
        .unwrap()
        .unwrap();
    let next = view.sync(Some(base.cursor));
    assert_eq!(
        serde_json::from_str::<Value>(&next.text).unwrap()["changes"],
        json!([{"set":{"1":{"status":"ready"}}}])
    );
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(&format!("INSERT INTO {table} VALUES (1,'duplicate')"))
        .execute(&mut *tx)
        .await
        .unwrap();
    src.notify(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    timeout(
        Duration::from_secs(5),
        status.wait_for(|s| matches!(s, Status::Recovering(_))),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(view.sync(None).cursor, next.cursor);
    sqlx::query(&format!("DELETE FROM {table} WHERE status='duplicate'"))
        .execute(&pool)
        .await
        .unwrap();
    timeout(
        Duration::from_secs(5),
        status.wait_for(|s| matches!(s, Status::Live)),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!updates.has_changed().unwrap());
    sqlx::query(&format!("DROP TABLE {table}"))
        .execute(&pool)
        .await
        .unwrap();
    timeout(Duration::from_secs(5), pool.close()).await.unwrap();
    assert!(matches!(*status.borrow(), Status::Stopped));
}

#[tokio::test]
#[ignore = "requires disposable deltasync_test PostgreSQL"]
async fn lost_single_connection_reloads_even_without_a_notification() {
    let admin = database().await;
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with((*admin.connect_options()).clone())
        .await
        .unwrap();
    let source = PgSource::new(
        "pid_check",
        "SELECT 'listener' AS id,pg_backend_pid() AS pid",
    )
    .unwrap();
    let feed = timeout(Duration::from_secs(5), source.start(&pool))
        .await
        .unwrap()
        .unwrap();
    let mut changed = feed.subscribe();
    let pid = || {
        serde_json::from_str::<Value>(&feed.sync(None).text).unwrap()["rows"][0]["pid"]
            .as_i64()
            .unwrap() as i32
    };
    let original = pid();
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT pg_terminate_backend($1)")
            .bind(original)
            .fetch_one(&admin)
            .await
            .unwrap()
    );
    timeout(Duration::from_secs(10), changed.changed())
        .await
        .unwrap()
        .unwrap();
    assert_ne!(pid(), original);
    drop(feed);
    timeout(Duration::from_secs(5), pool.acquire())
        .await
        .unwrap()
        .unwrap();
}

#[cfg(feature = "axum")]
mod common;

#[cfg(feature = "axum")]
#[tokio::test]
#[ignore = "requires disposable deltasync_test PostgreSQL"]
async fn statement_trigger_to_websocket_tracks_an_ordered_window() {
    use common::{connect, read};
    let pool = database().await;
    let table = format!("delivery_{}", rand::random::<u64>());
    sqlx::query(&format!(
        "CREATE TABLE public.{table}(id int PRIMARY KEY, priority int)"
    ))
    .execute(&pool)
    .await
    .unwrap();
    let source = PgSource::new(
        &table,
        &format!("SELECT id,priority FROM public.{table} ORDER BY priority,id LIMIT 2"),
    )
    .unwrap();
    for _ in 0..2 {
        source
            .install_trigger(&pool, "public", &table)
            .await
            .unwrap();
    }
    let app = axum::Router::new().route("/queue", source.start(&pool).await.unwrap().route());
    let mut ws = connect(app, Value::Null).await;
    assert_eq!(read(&mut ws).await["rows"], json!([]));
    sqlx::query(&format!(
        "INSERT INTO public.{table} VALUES (1,2),(2,1),(3,3)"
    ))
    .execute(&pool)
    .await
    .unwrap();
    let insert = read(&mut ws).await;
    assert_eq!(insert["changes"][0]["order"], json!(["2", "1"]));
    sqlx::query(&format!("UPDATE public.{table} SET priority=0 WHERE id=3"))
        .execute(&pool)
        .await
        .unwrap();
    let reorder = read(&mut ws).await;
    assert_eq!(reorder["changes"][0]["order"], json!(["3", "2"]));
    assert_eq!(reorder["changes"][0]["remove"], json!(["1"]));
    sqlx::query(&format!("DELETE FROM public.{table} WHERE id=3"))
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        read(&mut ws).await["changes"][0]["order"],
        json!(["2", "1"])
    );
    sqlx::query(&format!("TRUNCATE public.{table}"))
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(read(&mut ws).await["changes"][0]["order"], json!([]));
    drop(ws);
    sqlx::query(&format!("DROP TABLE public.{table}"))
        .execute(&pool)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires disposable deltasync_test PostgreSQL"]
async fn keyed_refresh_skips_untouched_rows_and_refills_only_missing_slots() {
    let pool = database().await;
    let table = format!("keys_{}", rand::random::<u64>());
    sqlx::raw_sql(&format!(
        "CREATE TABLE {table}(id bigint PRIMARY KEY, priority int, tenant int, divisor int);
        INSERT INTO {table} VALUES (1,1,1,1),(2,2,1,1),(3,3,1,1),(4,4,1,1),(5,0,2,1)"
    ))
    .execute(&pool)
    .await
    .unwrap();
    let source = PgSource::keyed(
        &table,
        &format!("SELECT id, priority, 10/divisor AS val FROM {table} WHERE tenant=$1"),
        "priority",
        Some(2),
    )
    .unwrap()
    .bind(1i32)
    .unwrap();
    let feed = source.start(&pool).await.unwrap();
    let mut updates = feed.subscribe();
    let rows = || serde_json::from_str::<Value>(&feed.sync(None).text).unwrap()["rows"].clone();
    assert_eq!(
        rows(),
        json!([{"id":"1","priority":1,"val":10},{"id":"2","priority":2,"val":10}])
    );

    // An accidental full refresh now fails on row 1. A refill past one
    // replacement would also evaluate row 4 and fail.
    sqlx::query(&format!("UPDATE {table} SET divisor=0 WHERE id IN (1,4)"))
        .execute(&pool)
        .await
        .unwrap();
    assert!(source.load(&pool).await.is_err());
    for (statement, expected) in [
        (
            "UPDATE {table} SET divisor=2 WHERE id=2",
            json!({"id":"2","priority":2,"val":5}),
        ),
        (
            "UPDATE {table} SET priority=8 WHERE id=2",
            json!({"id":"3","priority":3,"val":10}),
        ),
        (
            "UPDATE {table} SET priority=2 WHERE id=2",
            json!({"id":"2","priority":2,"val":5}),
        ),
        (
            "UPDATE {table} SET tenant=2 WHERE id=2",
            json!({"id":"3","priority":3,"val":10}),
        ),
    ] {
        let mut tx = pool.begin().await.unwrap();
        sqlx::query(&statement.replace("{table}", &table))
            .execute(&mut *tx)
            .await
            .unwrap();
        source.notify_id(&mut *tx, 2).await.unwrap();
        source.notify_id(&mut *tx, 5).await.unwrap();
        tx.commit().await.unwrap();
        timeout(Duration::from_secs(4), updates.changed())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rows()[0]["id"], "1");
        assert_eq!(rows()[1], expected);
    }
    // An explicit full invalidation must override keyed hints.
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(&format!("UPDATE {table} SET divisor=5 WHERE id IN (1,4)"))
        .execute(&mut *tx)
        .await
        .unwrap();
    source.notify_id(&mut *tx, 2).await.unwrap();
    source.notify(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    timeout(Duration::from_secs(4), updates.changed())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rows()[0]["val"], 2);

    // Simulate seeing id 3's move in the database before its hint arrives.
    // It must not count as a new replacement for the deleted id 1.
    sqlx::raw_sql(&format!(
        "DELETE FROM {table} WHERE id=1;
        UPDATE {table} SET priority=4 WHERE id=3"
    ))
    .execute(&pool)
    .await
    .unwrap();
    source.notify_id(&pool, 1).await.unwrap();
    timeout(Duration::from_secs(4), updates.changed())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        rows(),
        json!([{"id":"3","priority":4,"val":10},{"id":"4","priority":4,"val":2}])
    );
    drop(feed);
    sqlx::query(&format!("DROP TABLE {table}"))
        .execute(&pool)
        .await
        .unwrap();
}

#[cfg(feature = "axum")]
#[tokio::test]
#[ignore = "requires disposable deltasync_test PostgreSQL"]
async fn keyed_trigger_tracks_primary_key_changes_deletes_and_truncate_over_websocket() {
    use common::{connect, read};
    let pool = database().await;
    let schema = format!("keyed_{}", rand::random::<u64>());
    sqlx::raw_sql(&format!(
        "CREATE SCHEMA {schema};
        CREATE TABLE {schema}.queue(id int PRIMARY KEY, priority int NOT NULL, status text)"
    ))
    .execute(&pool)
    .await
    .unwrap();
    let query = format!("SELECT id, priority, status FROM {schema}.queue");
    let old = PgSource::new(&schema, &query).unwrap();
    old.install_trigger(&pool, &schema, "queue").await.unwrap();
    let source = PgSource::keyed(&schema, &query, "priority", None).unwrap();
    for _ in 0..2 {
        source
            .install_trigger(&pool, &schema, "queue")
            .await
            .unwrap();
    }
    let mut monitor = PgListener::connect_with(&pool).await.unwrap();
    monitor.listen(&schema).await.unwrap();
    let feed = source.start(&pool).await.unwrap();
    let app = axum::Router::new().route("/queue", feed.route());
    let mut ws = connect(app, Value::Null).await;
    assert_eq!(read(&mut ws).await["rows"], json!([]));
    let write = |sql: &str| sql.replace("queue", &format!("{schema}.queue"));
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(&write("INSERT INTO queue VALUES (99,0,'rollback')"))
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    for (sql, key, expected) in [
        (
            "INSERT INTO queue VALUES (10,1,'queued')",
            json!("10"),
            json!(["10"]),
        ),
        (
            "INSERT INTO queue VALUES (2,1,'queued')",
            json!("2"),
            json!(["2", "10"]),
        ),
        (
            "UPDATE queue SET id=3, priority=0 WHERE id=10",
            json!(["10", "3"]),
            json!(["3", "2"]),
        ),
        ("DELETE FROM queue WHERE id=3", json!("3"), json!(["2"])),
    ] {
        sqlx::query(&write(sql)).execute(&pool).await.unwrap();
        let event = timeout(Duration::from_secs(3), monitor.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(keyed_hint(event.payload()).1).unwrap(),
            key
        );
        let frame = read(&mut ws).await;
        assert_eq!(frame["changes"][0]["order"], expected);
        assert_eq!(
            serde_json::from_str::<Value>(&feed.sync(None).text).unwrap()["rows"],
            json!(source.load(&pool).await.unwrap())
        );
    }
    sqlx::query(&write("UPDATE queue SET status='ready' WHERE id=2"))
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        read(&mut ws).await["changes"],
        json!([{"set":{"2":{"status":"ready"}}}])
    );
    sqlx::query(&write("TRUNCATE queue"))
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(read(&mut ws).await["changes"][0]["remove"], json!(["2"]));
    drop(ws);
    drop(feed);
    drop(monitor);
    old.install_trigger(&pool, &schema, "queue").await.unwrap();
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_trigger WHERE tgrelid = $1::regclass AND NOT tgisinternal",
    )
    .bind(format!("{schema}.queue"))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(count, 1);
    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&pool)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires disposable deltasync_test PostgreSQL"]
async fn keyed_manual_hints_detect_empty_projections_and_refill_by_native_id() {
    use sqlx::types::Uuid;
    let pool = database().await;
    for (ty, values) in [
        (
            "uuid",
            [
                "00000000-0000-0000-0000-000000000001",
                "a2345678-1234-1234-1234-123456789abc",
                "f0000000-0000-0000-0000-000000000000",
            ],
        ),
        ("text", ["001", "1", "10"]),
        ("varchar(64)", ["Z", "[1,2]", "é"]),
        ("int", ["2", "10", "20"]),
    ] {
        let table = format!("manual_{}", rand::random::<u64>());
        sqlx::query(&format!(
            "CREATE TABLE {table}(id {ty} PRIMARY KEY, owner int, divisor int)"
        ))
        .execute(&pool)
        .await
        .unwrap();
        let source = PgSource::keyed(
            &table,
            &format!("SELECT id, 10/divisor AS val FROM {table} WHERE owner=$1"),
            "id",
            Some(2),
        )
        .unwrap()
        .bind(1i32)
        .unwrap();
        let feed = source.start(&pool).await.unwrap();
        let mut changed = feed.subscribe();
        let rows = || serde_json::from_str::<Value>(&feed.sync(None).text).unwrap()["rows"].clone();
        assert_eq!(rows(), json!([]));
        let mut tx = pool.begin().await.unwrap();
        for id in values.iter().rev() {
            sqlx::query(&format!("INSERT INTO {table} VALUES ($1::{ty},1,1)"))
                .bind(id)
                .execute(&mut *tx)
                .await
                .unwrap();
            source.notify_id(&mut *tx, id).await.unwrap();
        }
        tx.commit().await.unwrap();
        timeout(Duration::from_secs(4), changed.changed())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rows(), json!(source.load(&pool).await.unwrap()), "{ty}");
        assert_eq!(rows()[0]["id"], values[0]);
        assert_eq!(rows()[1]["id"], values[1]);

        // Row zero must stay cached even when reading it would fail.
        sqlx::query(&format!("UPDATE {table} SET divisor=0 WHERE id=$1::{ty}"))
            .bind(values[0])
            .execute(&pool)
            .await
            .unwrap();
        assert!(source.load(&pool).await.is_err());
        for sql in ["UPDATE @ SET divisor=2", "DELETE FROM @"] {
            let mut tx = pool.begin().await.unwrap();
            sqlx::query(&format!("{} WHERE id=$1::{ty}", sql.replace('@', &table)))
                .bind(values[1])
                .execute(&mut *tx)
                .await
                .unwrap();
            if ty == "uuid" && sql.starts_with("UPDATE") {
                source
                    .notify_id(&mut *tx, Uuid::parse_str(values[1]).unwrap())
                    .await
                    .unwrap();
            } else if ty == "uuid" {
                source
                    .notify_id(&mut *tx, values[1].to_uppercase())
                    .await
                    .unwrap();
            } else {
                source.notify_id(&mut *tx, values[1]).await.unwrap();
            }
            tx.commit().await.unwrap();
            timeout(Duration::from_secs(4), changed.changed())
                .await
                .unwrap_or_else(|_| panic!("{ty} {sql} {:?}", feed.status().borrow()))
                .unwrap();
            assert_eq!(rows()[0], json!({"id":values[0],"val":10}));
            if sql.starts_with("UPDATE") {
                assert_eq!(rows()[1], json!({"id":values[1],"val":5}));
            } else {
                assert_eq!(rows()[1], json!({"id":values[2],"val":10}));
            }
        }
        drop(feed);
        sqlx::query(&format!("DROP TABLE {table}"))
            .execute(&pool)
            .await
            .unwrap();
    }
}

#[cfg(feature = "axum")]
#[tokio::test]
#[ignore = "requires disposable deltasync_test PostgreSQL"]
async fn keyed_trigger_preserves_uuid_and_escaped_text_renames_to_websocket() {
    use common::{connect, read};
    let pool = database().await;
    let schema = format!("typed_{}", rand::random::<u64>());
    sqlx::query(&format!("CREATE SCHEMA {schema}"))
        .execute(&pool)
        .await
        .unwrap();
    for (ty, [old, second, replacement]) in [
        (
            "uuid",
            [
                "90000000-0000-0000-0000-000000000001",
                "a0000000-0000-0000-0000-000000000002",
                "b0000000-0000-0000-0000-000000000003",
            ],
        ),
        ("text", ["[1,2]", "a\"\\\n'🧵", "o‘zbek"]),
    ] {
        let table = format!("{schema}.queue");
        sqlx::query(&format!(
            "CREATE TABLE {table}(id {ty} PRIMARY KEY, priority int NOT NULL)"
        ))
        .execute(&pool)
        .await
        .unwrap();
        let source = PgSource::keyed(
            &schema,
            &format!("SELECT id, priority FROM {table}"),
            "priority",
            Some(2),
        )
        .unwrap();
        source
            .install_trigger(&pool, &schema, "queue")
            .await
            .unwrap();
        let mut monitor = PgListener::connect_with(&pool).await.unwrap();
        monitor.listen(&schema).await.unwrap();
        let feed = source.start(&pool).await.unwrap();
        let mut ws = connect(
            axum::Router::new().route("/queue", feed.route()),
            Value::Null,
        )
        .await;
        assert_eq!(read(&mut ws).await["rows"], json!([]));
        for id in [second, old] {
            sqlx::query(&format!("INSERT INTO {table} VALUES ($1::{ty}, 1)"))
                .bind(id)
                .execute(&pool)
                .await
                .unwrap();
            let event = timeout(Duration::from_secs(3), monitor.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(keyed_hint(event.payload()).1).unwrap(),
                json!(id)
            );
            let frame = read(&mut ws).await;
            assert_eq!(frame["changes"][0]["add"][id]["id"], id);
        }
        sqlx::query(&format!("UPDATE {table} SET id=$2::{ty} WHERE id=$1::{ty}"))
            .bind(old)
            .bind(replacement)
            .execute(&pool)
            .await
            .unwrap();
        let event = timeout(Duration::from_secs(3), monitor.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(keyed_hint(event.payload()).1).unwrap(),
            json!([old, replacement])
        );
        let frame = read(&mut ws).await;
        assert_eq!(frame["changes"][0]["remove"], json!([old]));
        assert_eq!(frame["changes"][0]["order"], json!([second, replacement]));
        assert_eq!(
            serde_json::from_str::<Value>(&feed.sync(None).text).unwrap()["rows"],
            json!(source.load(&pool).await.unwrap())
        );
        sqlx::query(&format!("DELETE FROM {table} WHERE id=$1::{ty}"))
            .bind(second)
            .execute(&pool)
            .await
            .unwrap();
        let event = timeout(Duration::from_secs(3), monitor.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(keyed_hint(event.payload()).1).unwrap(),
            json!(second)
        );
        assert_eq!(read(&mut ws).await["changes"][0]["remove"], json!([second]));
        drop(ws);
        drop(feed);
        drop(monitor);
        sqlx::query(&format!("DROP TABLE {table}"))
            .execute(&pool)
            .await
            .unwrap();
    }
    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&pool)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires disposable deltasync_test PostgreSQL"]
async fn oversized_escaped_id_requests_a_snapshot_without_aborting_the_write() {
    let pool = database().await;
    let schema = format!("long_{}", rand::random::<u64>());
    sqlx::raw_sql(&format!(
        "CREATE SCHEMA {schema}; CREATE TABLE {schema}.queue(id text PRIMARY KEY)"
    ))
    .execute(&pool)
    .await
    .unwrap();
    let src = PgSource::keyed(
        &schema,
        &format!("SELECT id FROM {schema}.queue"),
        "id",
        None,
    )
    .unwrap();
    src.install_trigger(&pool, &schema, "queue").await.unwrap();
    let mut monitor = PgListener::connect_with(&pool).await.unwrap();
    monitor.listen(&schema).await.unwrap();
    let feed = src.start(&pool).await.unwrap();
    let mut changed = feed.subscribe();
    let long = "\u{1}".repeat(1400);
    sqlx::query(&format!("INSERT INTO {schema}.queue VALUES ($1)"))
        .bind(&long)
        .execute(&pool)
        .await
        .unwrap();
    timeout(Duration::from_secs(4), changed.changed())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&feed.sync(None).text).unwrap()["rows"][0]["id"],
        long
    );
    src.notify_id(&pool, &long).await.unwrap();
    for _ in 0..2 {
        let event = timeout(Duration::from_secs(3), monitor.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(keyed_hint(event.payload()).1.is_empty());
    }
    drop(feed);
    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&pool)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires disposable deltasync_test PostgreSQL"]
async fn transaction_groups_trigger_and_writer_beyond_the_old_batch_boundary() {
    let pool = database().await;
    let name = format!("tx_{}", rand::random::<u64>());
    sqlx::raw_sql(&format!(
        "CREATE SCHEMA {name}; CREATE TABLE {name}.items(id bigint PRIMARY KEY, n integer);
         INSERT INTO {name}.items SELECT i,0 FROM generate_series(1,301) i"
    ))
    .execute(&pool)
    .await
    .unwrap();
    let src =
        PgSource::keyed(&name, &format!("SELECT id,n FROM {name}.items"), "id", None).unwrap();
    src.install_trigger(&pool, &name, "items").await.unwrap();
    let mut observer = PgListener::connect_with(&pool).await.unwrap();
    observer.listen(&name).await.unwrap();
    let feed = src.start(&pool).await.unwrap();
    let mut changes = feed.subscribe();
    let mut cursor = feed.sync(None).cursor;
    let mut previous = 0;
    for n in 1..=2 {
        let mut tx = pool.begin().await.unwrap();
        let xid: String = sqlx::query_scalar("SELECT pg_current_xact_id()::text")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        assert_ne!(xid.parse::<u64>().unwrap(), previous);
        sqlx::query(&format!("UPDATE {name}.items SET n=$1 WHERE id <= 300"))
            .bind(n)
            .execute(&mut *tx)
            .await
            .unwrap();
        // Both a repeated application hint and a second trigger firing.
        src.notify_id(&mut *tx, 1).await.unwrap();
        src.notify_id(&mut *tx, 2).await.unwrap();
        sqlx::query(&format!("UPDATE {name}.items SET n=n WHERE id=2"))
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::raw_sql(&format!(
            "SAVEPOINT sp; UPDATE {name}.items SET n=5 WHERE id=301; ROLLBACK TO sp"
        ))
        .execute(&mut *tx)
        .await
        .unwrap();
        assert!(!changes.has_changed().unwrap());
        tx.commit().await.unwrap();
        timeout(Duration::from_secs(4), changes.changed())
            .await
            .unwrap()
            .unwrap();
        let frame = feed.sync(Some(cursor));
        let delta: Value = serde_json::from_str(&frame.text).unwrap();
        assert_eq!(delta["changes"].as_array().unwrap().len(), 1);
        let set = delta["changes"][0]["set"].as_object().unwrap();
        assert_eq!(set.len(), 300);
        for i in 1..=300 {
            assert_eq!(set[&i.to_string()]["n"], n);
        }
        cursor = frame.cursor;
        previous = xid.parse().unwrap();
        let mut seen = std::collections::BTreeSet::new();
        for _ in 1..=300 {
            let event = timeout(Duration::from_secs(3), observer.recv())
                .await
                .unwrap()
                .unwrap();
            let (tag, hint) = keyed_hint(event.payload());
            assert_eq!(tag, previous);
            assert!(seen.insert(serde_json::from_str::<String>(hint).unwrap()));
        }
        assert!(!seen.contains("301"));
        assert!(
            timeout(Duration::from_millis(50), observer.recv())
                .await
                .is_err()
        );
    }
    // Rollback must emit no hint. Switch back to a legacy manual writer
    // without restarting the listener, followed immediately by a v2 writer.
    sqlx::raw_sql(&format!(
        "BEGIN; UPDATE {name}.items SET n=99 WHERE id=301; ROLLBACK"
    ))
    .execute(&pool)
    .await
    .unwrap();
    assert!(
        timeout(Duration::from_millis(50), observer.recv())
            .await
            .is_err()
    );
    sqlx::raw_sql(&format!(
        "ALTER TABLE {name}.items DISABLE TRIGGER USER;
        UPDATE {name}.items SET n=3 WHERE id=301; SELECT pg_notify('{name}', '301')"
    ))
    .execute(&pool)
    .await
    .unwrap();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(&format!("UPDATE {name}.items SET n=4 WHERE id=1"))
        .execute(&mut *tx)
        .await
        .unwrap();
    src.notify_id(&mut *tx, 1).await.unwrap();
    tx.commit().await.unwrap();
    let expected = json!(src.load(&pool).await.unwrap());
    timeout(Duration::from_secs(4), async {
        loop {
            changes.changed().await.unwrap();
            if serde_json::from_str::<Value>(&feed.sync(None).text).unwrap()["rows"] == expected {
                break;
            }
        }
    })
    .await
    .unwrap();
    drop(feed);
    sqlx::query(&format!("DROP SCHEMA {name} CASCADE"))
        .execute(&pool)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires disposable deltasync_test PostgreSQL"]
async fn history_refreshes_only_changed_owners_and_publishes_moves_atomically() {
    let pool = database().await;
    let name = format!("events_{}", rand::random::<u64>());
    sqlx::raw_sql(&format!(
        "CREATE SCHEMA {name};
         CREATE TABLE {name}.events(id bigint PRIMARY KEY, owner text, stamp int, tenant int, divisor int);
         INSERT INTO {name}.events VALUES (10,'01',1,1,1),(2,'01',1,1,2),
                                         (3,'1',2,1,1),(9,'01',0,2,0)"
    )).execute(&pool).await.unwrap();
    let src = PgSource::history(
        &name,
        &format!("SELECT id, owner, stamp, 10/divisor AS v FROM {name}.events WHERE tenant=$1"),
        "owner",
        "stamp",
    )
    .unwrap()
    .bind(1i32)
    .unwrap();
    let feed = src.start(&pool).await.unwrap();
    let mut changed = feed.subscribe();
    let (cursor, events) = feed.history_for("01").unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0]["id"], "2");
    assert_eq!(events[1]["id"], "10");
    assert_eq!(feed.history_for("1").unwrap().1[0]["id"], "3");
    // The untouched owner's expression would fail if this refresh evaluated it.
    sqlx::query(&format!("UPDATE {name}.events SET divisor=0 WHERE id=3"))
        .execute(&pool)
        .await
        .unwrap();
    assert!(src.load(&pool).await.is_err());
    for _ in 0..2 {
        src.install_trigger(&pool, &name, "events").await.unwrap();
    }
    sqlx::query(&format!("UPDATE {name}.events SET stamp=0 WHERE id=10"))
        .execute(&pool)
        .await
        .unwrap();
    timeout(Duration::from_secs(3), changed.changed())
        .await
        .unwrap()
        .unwrap();
    let delta: Value = serde_json::from_str(&feed.sync(Some(cursor)).text).unwrap();
    assert_eq!(delta["changes"][0]["set"].as_object().unwrap().len(), 1);
    assert_eq!(feed.history_for("01").unwrap().1[0]["id"], "10");

    let prior = feed.sync(None).cursor;
    let mut tx = pool.begin().await.unwrap();
    sqlx::raw_sql(&format!(
        "UPDATE {name}.events SET divisor=5 WHERE id=3;
        UPDATE {name}.events SET owner='1' WHERE id=2;
        UPDATE {name}.events SET tenant=2 WHERE id=10"
    ))
    .execute(&mut *tx)
    .await
    .unwrap();
    src.notify_id(&mut *tx, "1").await.unwrap();
    tx.commit().await.unwrap();
    timeout(Duration::from_secs(3), changed.changed())
        .await
        .unwrap()
        .unwrap();
    let frame = feed.sync(Some(prior));
    let delta: Value = serde_json::from_str(&frame.text).unwrap();
    assert_eq!(delta["changes"].as_array().unwrap().len(), 1);
    assert_eq!(delta["changes"][0]["remove"], json!(["01"]));
    assert!(feed.history_for("01").is_none());
    let (rev, rows) = feed.history_for("1").unwrap();
    assert_eq!(rev, frame.cursor);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["id"], "2");
    assert_eq!(rows[1]["v"], 2);
    for sql in [
        "DELETE FROM events WHERE id=2",
        "INSERT INTO events VALUES (5,'next',8,1,1)",
        "UPDATE events SET owner='other' WHERE id=5",
        "TRUNCATE events",
    ] {
        sqlx::query(&sql.replace("events", &format!("{name}.events")))
            .execute(&pool)
            .await
            .unwrap();
        timeout(Duration::from_secs(3), changed.changed())
            .await
            .unwrap()
            .unwrap();
        let current: Value = serde_json::from_str(&feed.sync(None).text).unwrap();
        assert_eq!(current["rows"], json!(src.load(&pool).await.unwrap()));
    }
    assert!(feed.history_for("1").is_none());
    drop(feed);
    sqlx::query(&format!("DROP SCHEMA {name} CASCADE"))
        .execute(&pool)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires disposable deltasync_test PostgreSQL"]
async fn history_handles_uuid_quoted_columns_and_reverse_commit_order() {
    let pool = database().await;
    let name = format!("uuid_{}", rand::random::<u64>());
    let key = r#"team"$ds$'\id"#;
    let column = r#""team""$ds$'\id""#;
    let uuid = "aaaaaaaa-bbbb-cccc-dddd-000000000001";
    sqlx::raw_sql(&format!("CREATE SCHEMA {name}; CREATE TABLE {name}.events(id bigint PRIMARY KEY, {column} uuid, ts timestamptz DEFAULT now())"))
        .execute(&pool).await.unwrap();
    let src = PgSource::history(&name, &format!("SELECT * FROM {name}.events"), key, "ts").unwrap();
    src.install_trigger(&pool, &name, "events").await.unwrap();
    let feed = src.start(&pool).await.unwrap();
    let mut changed = feed.subscribe();
    let insert = format!("INSERT INTO {name}.events(id,{column}) VALUES($1,'{uuid}')");
    let mut first = pool.begin().await.unwrap();
    sqlx::query(&insert)
        .bind(1i64)
        .execute(&mut *first)
        .await
        .unwrap();
    let mut other = pool.begin().await.unwrap();
    sqlx::query(&insert)
        .bind(3i64)
        .execute(&mut *other)
        .await
        .unwrap();
    other.rollback().await.unwrap();
    sqlx::query(&insert)
        .bind(2i64)
        .execute(&pool)
        .await
        .unwrap();
    timeout(Duration::from_secs(3), changed.changed())
        .await
        .unwrap()
        .unwrap();
    let events = feed.history_for(uuid.to_uppercase()).unwrap().1;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["id"], "2");
    assert_eq!(events[0][key], uuid);
    first.commit().await.unwrap();
    timeout(Duration::from_secs(3), changed.changed())
        .await
        .unwrap()
        .unwrap();
    let rows = feed.history_for(uuid).unwrap().1;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["id"], "1");
    assert_eq!(rows[1]["id"], "2");
    assert_eq!(json!(rows), src.load(&pool).await.unwrap()[0]["history"]);
    drop(feed);
    sqlx::query(&format!("DROP SCHEMA {name} CASCADE"))
        .execute(&pool)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires disposable deltasync_test PostgreSQL"]
async fn history_manual_writer_recovers_from_duplicate_events_without_a_new_hint() {
    let pool = database().await;
    let table = format!("manual_{}", rand::random::<u64>());
    sqlx::raw_sql(&format!(
        "CREATE TABLE {table}(id int, owner bigint, seq int);
         INSERT INTO {table} VALUES(1,25,0),(1,26,0)"
    ))
    .execute(&pool)
    .await
    .unwrap();
    let src = PgSource::history(&table, &format!("SELECT * FROM {table}"), "owner", "seq").unwrap();
    let feed = src.start(&pool).await.unwrap();
    let mut status = feed.status();
    let mut changes = feed.subscribe();
    let original = feed.history_for(25).unwrap();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(&format!("INSERT INTO {table} VALUES(1,25,2),(2,26,1)"))
        .execute(&mut *tx)
        .await
        .unwrap();
    for owner in [25, 26] {
        src.notify_id(&mut *tx, owner).await.unwrap();
    }
    tx.commit().await.unwrap();
    timeout(
        Duration::from_secs(3),
        status.wait_for(|s| matches!(s, Status::Recovering(_))),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(feed.history_for(25).unwrap(), original);
    assert_eq!(feed.history_for(26).unwrap().1.len(), 1);
    assert!(!changes.has_changed().unwrap());
    sqlx::query(&format!("UPDATE {table} SET id=2 WHERE owner=25 AND seq=2"))
        .execute(&pool)
        .await
        .unwrap();
    timeout(Duration::from_secs(4), changes.changed())
        .await
        .unwrap()
        .unwrap();
    timeout(
        Duration::from_secs(4),
        status.wait_for(|s| matches!(s, Status::Live)),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(feed.history_for(25).unwrap().1.len(), 2);
    assert_eq!(feed.history_for(26).unwrap().1.len(), 2);
    assert_eq!(
        serde_json::from_str::<Value>(&feed.sync(None).text).unwrap()["rows"],
        json!(src.load(&pool).await.unwrap())
    );
    drop(feed);
    sqlx::query(&format!("DROP TABLE {table}"))
        .execute(&pool)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires disposable deltasync_test PostgreSQL"]
async fn projection_runs_once_per_fetched_row_and_fails_closed_on_key_changes() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let pool = database().await;
    let table = format!("project_{}", rand::random::<u64>());
    sqlx::raw_sql(&format!(
        "CREATE TABLE {table}(id int PRIMARY KEY, rank int, qty int, tenant int);
      INSERT INTO {table} SELECT i,i,1,1 FROM generate_series(1,300) i;
      INSERT INTO {table} VALUES (301,0,3,2)"
    ))
    .execute(&pool)
    .await
    .unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let calls = count.clone();
    let source = PgSource::keyed(
        &table,
        &format!("SELECT id,rank,qty FROM {table} WHERE tenant=$1"),
        "rank",
        None,
    )
    .unwrap()
    .bind(1i32)
    .unwrap();
    let mapped = source.clone().project(move |row| {
        calls.fetch_add(1, Ordering::Relaxed);
        json!({"id":row["id"],"rank":row["rank"],"total":row["qty"].as_i64().unwrap()*5})
    });
    mapped
        .install_trigger(&pool, "public", &table)
        .await
        .unwrap();
    let feed = mapped.start(&pool).await.unwrap();
    assert_eq!(count.load(Ordering::Relaxed), 300);
    let mut updates = feed.subscribe();
    let before = feed.sync(None);
    assert!(!before.text.contains("qty"));
    sqlx::query(&format!("UPDATE {table} SET qty=8 WHERE id IN (7,301)"))
        .execute(&pool)
        .await
        .unwrap();
    timeout(Duration::from_secs(3), updates.changed())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(count.load(Ordering::Relaxed), 301);
    let frame: Value = serde_json::from_str(&feed.sync(Some(before.cursor)).text).unwrap();
    assert_eq!(frame["changes"], json!([{"set":{"7":{"total":40}}}]));
    sqlx::query(&format!("UPDATE {table} SET rank=-1 WHERE id=299"))
        .execute(&pool)
        .await
        .unwrap();
    timeout(Duration::from_secs(3), updates.changed())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(count.load(Ordering::Relaxed), 302);
    let current: Value = serde_json::from_str(&feed.sync(None).text).unwrap();
    assert_eq!(current["rows"][0]["id"], "299");
    assert_eq!(current["rows"], json!(mapped.load(&pool).await.unwrap()));
    for field in ["id", "rank"] {
        let invalid = source.clone().project(move |input| {
            let mut row = input.clone();
            row[field] = Value::Null;
            row
        });
        assert!(invalid.start(&pool).await.is_err());
    }
    drop(feed);
    sqlx::query(&format!("DROP TABLE {table}"))
        .execute(&pool)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires disposable deltasync_test PostgreSQL"]
async fn bulk_hints_match_individual_payloads_and_transaction_boundaries() {
    use sqlx::{Acquire, Connection};
    let pool = database().await;
    let channel = format!("hints_{}", rand::random::<u64>());
    let mut observer = PgListener::connect_with(&pool).await.unwrap();
    observer.listen(&channel).await.unwrap();
    let single = PgSource::new(&channel, "SELECT 1").unwrap();
    let keyed = PgSource::keyed(&channel, "SELECT 1", "id", None).unwrap();
    let long = "\\".repeat(4000);
    let ids = [
        "001",
        "x:\"💚",
        "[1,2]",
        "5eb40f14-5e51-4fad-ba21-c44eb6435f04",
        long.as_str(),
    ];
    for (source, tagged) in [(&single, false), (&keyed, true)] {
        let mut tx = pool.begin().await.unwrap();
        source.notify_ids(&mut *tx, ["rolled back"]).await.unwrap();
        tx.rollback().await.unwrap();
        source
            .notify_ids(&pool, std::iter::empty::<i32>())
            .await
            .unwrap();
        let mut tx = pool.begin().await.unwrap();
        source.notify_ids(&mut *tx, ids).await.unwrap();
        source.notify_id(&mut *tx, ids[0]).await.unwrap();
        if tagged {
            source
                .notify_ids(&mut *tx, ["bad\0key", ids[1]])
                .await
                .unwrap();
        }
        observer.acquire().await.unwrap().ping().await.unwrap();
        assert!(observer.next_buffered().is_none());
        tx.commit().await.unwrap();
        observer.acquire().await.unwrap().ping().await.unwrap();
        let mut received = Vec::new();
        while let Some(note) = observer.next_buffered() {
            let hint = if tagged {
                keyed_hint(note.payload()).1
            } else {
                note.payload()
            };
            received.push(hint.to_owned());
        }
        let mut expected: Vec<_> = ids[..4].iter().map(|id| json!(id).to_string()).collect();
        expected.push(String::new());
        assert_eq!(received, expected);
    }
}

#[tokio::test]
#[ignore = "requires disposable deltasync_test PostgreSQL"]
async fn bulk_hints_refresh_only_the_requested_keys_without_a_trigger() {
    let pool = database().await;
    let table = format!("bulk_{}", rand::random::<u64>());
    sqlx::raw_sql(&format!(
        "CREATE TABLE {table}(id int PRIMARY KEY,n integer);
        INSERT INTO {table} SELECT i,0 FROM generate_series(1,97) i"
    ))
    .execute(&pool)
    .await
    .unwrap();
    let source = PgSource::keyed(&table, &format!("SELECT id,n FROM {table}"), "id", None).unwrap();
    let feed = source.start(&pool).await.unwrap();
    let mut changes = feed.subscribe();
    let cursor = feed.sync(None).cursor;
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(&format!("UPDATE {table} SET n=5"))
        .execute(&mut *tx)
        .await
        .unwrap();
    source
        .notify_ids(&mut *tx, (1..=96).chain([1, 2]))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    timeout(Duration::from_secs(4), changes.changed())
        .await
        .unwrap()
        .unwrap();
    let msg: Value = serde_json::from_str(&feed.sync(Some(cursor)).text).unwrap();
    assert_eq!(msg["changes"].as_array().unwrap().len(), 1);
    let set = msg["changes"][0]["set"].as_object().unwrap();
    assert_eq!(set.len(), 96);
    for id in 1..=96 {
        assert_eq!(set[&id.to_string()]["n"], 5);
    }
    assert!(!set.contains_key("97"));
    drop(feed);
    sqlx::query(&format!("DROP TABLE {table}"))
        .execute(&pool)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires disposable deltasync_test PostgreSQL"]
async fn keyed_start_matches_jsonb_for_scalar_and_mixed_projections() {
    let pool = database().await;
    let channel = format!("baseline_{}", rand::random::<u64>());
    let select = r#"SELECT id, priority, id::int2 AS small, id::int4 AS regular,
                    (-9223372036854775808)::int8 AS low, 9223372036854775807::int8 AS high,
                    id = 1 AS flag, NULL::boolean AS missing, NULL::int8 AS absent,
                    $1::text AS "Mixed Case", '01'::varchar AS code, NULL::text AS nil,
                    'A0000000-0000-0000-0000-000000000001'::uuid AS token,
                    NULL::uuid AS empty_token
                    FROM (VALUES (2::int8, 3), (1, 3), (-1, 1)) t(id, priority)"#;
    let basic = PgSource::keyed(&channel, select, "priority", Some(2))
        .unwrap()
        .bind("o‘zbek 🎨\nquoted \"value\"")
        .unwrap();
    let projected = basic.clone().project(|r| {
        json!({
            "id": r["id"], "priority":r["priority"], "label":r["Mixed Case"], "flag":r["flag"]
        })
    });
    let mixed = PgSource::keyed(
        &channel,
        "SELECT 'é'::text AS id, 1.50::numeric AS price, ARRAY[1,2] AS list,
                jsonb_build_object('ok',true) AS nested, DATE '2026-01-02' AS day",
        "id",
        None,
    )
    .unwrap();
    for source in [basic, projected, mixed] {
        let expected = source.load(&pool).await.unwrap();
        let live = source.start(&pool).await.unwrap();
        let frame: Value = serde_json::from_str(&live.sync(None).text).unwrap();
        assert_eq!(frame["rows"], json!(expected));
    }
    for sql in [
        "SELECT NULL::int8 AS id, 0 AS priority",
        "SELECT 1 AS id, NULL::int4 AS priority",
        "SELECT ''::text AS id, 0 AS priority",
    ] {
        let source = PgSource::keyed(&channel, sql, "priority", None).unwrap();
        assert!(matches!(
            source.start(&pool).await,
            Err(deltasync::postgres::Error::Key(_))
        ));
    }
    let duplicate = PgSource::keyed(
        &channel,
        "SELECT 1 AS id FROM generate_series(1,2)",
        "id",
        None,
    )
    .unwrap();
    assert!(matches!(
        duplicate.start(&pool).await,
        Err(deltasync::postgres::Error::Row(_))
    ));
}

#[cfg(feature = "axum")]
#[tokio::test]
#[ignore = "requires disposable deltasync_test PostgreSQL"]
async fn tenant_transfer_rechecks_both_scopes_on_one_notification_channel() {
    use common::{connect, read};
    let pool = database().await;
    let schema = format!("scope_{}", rand::random::<u64>());
    sqlx::raw_sql(&format!(
        "CREATE SCHEMA {schema};
         CREATE TABLE {schema}.jobs(id int PRIMARY KEY, tenant int, priority int, label text);
         INSERT INTO {schema}.jobs VALUES (1,1,1,'first'),(2,2,2,'second')"
    ))
    .execute(&pool)
    .await
    .unwrap();
    let scoped = |tenant: i32| {
        PgSource::keyed(
            &schema,
            &format!("SELECT id, priority, label FROM {schema}.jobs WHERE tenant=$1"),
            "priority",
            None,
        )
        .unwrap()
        .bind(tenant)
        .unwrap()
    };
    let a = scoped(1);
    let b = scoped(2);
    a.install_trigger(&pool, &schema, "jobs").await.unwrap();
    let left = a.start(&pool).await.unwrap();
    let right = b.start(&pool).await.unwrap();
    let mut old = connect(
        axum::Router::new().route("/queue", left.route()),
        Value::Null,
    )
    .await;
    let mut new = connect(
        axum::Router::new().route("/queue", right.route()),
        Value::Null,
    )
    .await;
    let initial = read(&mut old).await;
    assert_eq!(
        initial["rows"],
        json!([{"id":"1","priority":1,"label":"first"}])
    );
    assert_eq!(
        read(&mut new).await["rows"],
        json!([{"id":"2","priority":2,"label":"second"}])
    );

    sqlx::query(&format!(
        "UPDATE {schema}.jobs SET tenant=2,label='transferred' WHERE id=1"
    ))
    .execute(&pool)
    .await
    .unwrap();
    let removal = read(&mut old).await;
    assert_eq!(removal["changes"], json!([{"remove":["1"],"order":[]}]));
    let addition = read(&mut new).await;
    assert_eq!(
        addition["changes"],
        json!([{
            "add":{"1":{"id":"1","priority":1,"label":"transferred"}},
            "order":["1","2"]
        }])
    );

    let mut resumed = connect(
        axum::Router::new().route("/queue", left.route()),
        initial["cursor"].clone(),
    )
    .await;
    assert_eq!(read(&mut resumed).await, removal);
    assert_eq!(
        serde_json::from_str::<Value>(&left.sync(None).text).unwrap()["rows"],
        json!([])
    );
    assert_eq!(
        serde_json::from_str::<Value>(&right.sync(None).text).unwrap()["rows"],
        json!([{"id":"1","priority":1,"label":"transferred"},{"id":"2","priority":2,"label":"second"}])
    );
    drop((old, new, resumed, left, right));
    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&pool)
        .await
        .unwrap();
}
