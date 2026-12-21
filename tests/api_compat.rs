//! Consumer calls shared with the last 0.1 source (f08337b). Keep these
//! independent of 0.2-only symbols and private implementation modules.
use deltasync::{Cursor, Feed, Frame, InvalidRow, Retention, patch};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc, time::Duration};

#[test]
fn ordered_view_and_resume() -> Result<(), InvalidRow> {
    let retention = Retention {
        changes: 8,
        bytes: 8192,
        age: Duration::from_secs(60),
    };
    let feed = Feed::with_retention(vec![json!({"id":"1","s":1})], retention)?;
    let updates: tokio::sync::watch::Receiver<Cursor> = feed.subscribe();
    let Frame { cursor, text } = feed.sync(None);
    let text: Arc<str> = text;
    let snapshot: Value = serde_json::from_str(&text).unwrap();
    let restored: Cursor = serde_json::from_value(snapshot["cursor"].clone()).unwrap();
    assert_eq!(cursor, restored);
    assert_eq!(snapshot["v"], 1);
    let next = feed.clone().publish(vec![json!({"id":"1","s":2})])?;
    assert_eq!(*updates.borrow(), next);
    let replay: Value = serde_json::from_str(&feed.sync(Some(restored)).text).unwrap();
    assert_eq!(
        replay,
        json!({"v":1,"base":0,"cursor":next,"changes":[{"set":{"1":{"s":2}}}]})
    );
    let InvalidRow(index) = feed.publish(vec![json!({"id":""})]).unwrap_err();
    assert_eq!(index, 0);
    assert_eq!(feed.sync(None).cursor, next);
    Ok(())
}

#[test]
fn standalone_patch_exports() {
    let ids = vec!["one".to_owned()];
    let groups = BTreeMap::from([("scope".to_owned(), ids.clone())]);
    let nested = BTreeMap::from([("outer".to_owned(), groups.clone())]);
    let _: String = patch::fingerprint(&ids);
    assert_eq!(patch::map_patch(&groups, &groups), None);
    assert_eq!(patch::nested_patch(&nested, &nested), None);
    assert_eq!(patch::sequence_edit(&ids, &ids), None);
    assert_eq!(patch::sequence_map_patch(&groups, &groups), None);
}

#[cfg(feature = "axum")]
#[test]
fn existing_axum_host_can_mount_both_forms() {
    use axum::{Router, extract::ws::WebSocketUpgrade, routing::get};
    let feed = Feed::new(vec![]).unwrap();
    let _: Router =
        Router::new().route("/feed", feed.route()).route(
            "/custom",
            get(move |ws: WebSocketUpgrade| async move {
                ws.on_upgrade(move |socket| feed.serve(socket))
            }),
        );
}

#[cfg(feature = "postgres")]
#[test]
fn existing_scoped_source_builders() -> Result<(), deltasync::postgres::Error> {
    use deltasync::postgres::{Error, PgSource, Status};
    let sql = "SELECT id, rank FROM jobs WHERE tenant = $1";
    let _ = PgSource::new("jobs", sql)?.bind(7_i32)?;
    let source = PgSource::keyed("jobs", sql, "rank", Some(20))?.bind(7_i32)?;
    assert!(!source.trigger_sql("public", "jobs")?.is_empty());
    assert!(matches!(
        PgSource::keyed("jobs", sql, "rank", Some(0)),
        Err(Error::Limit)
    ));
    // Type-check an existing async host without opening a database connection.
    let _start = |pool: sqlx::PgPool| async move {
        let feed = source
            .start_with_retention(&pool, Retention::default())
            .await?;
        let _: Frame = feed.sync(None);
        let _: tokio::sync::watch::Receiver<Cursor> = feed.subscribe();
        let status = feed.status();
        match &*status.borrow() {
            Status::Live | Status::Stopped => {}
            Status::Recovering(error) => {
                let _: &Arc<Error> = error;
            }
        }
        #[cfg(feature = "axum")]
        let _: axum::Router = axum::Router::new().route("/jobs", feed.route());
        source.notify_id(&pool, 1_i64).await?;
        source.notify(&pool).await
    };
    Ok(())
}
