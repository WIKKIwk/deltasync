#![cfg(feature = "postgres")]
use deltasync::postgres::PgSource;
use serde_json::json;
use sqlx::{PgPool, postgres::PgListener};
use std::time::Duration;
use tokio::time::timeout;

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
