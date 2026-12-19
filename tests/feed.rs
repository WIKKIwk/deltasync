use deltasync::{Feed, Frame, Retention};
use serde_json::{Value, json};
use std::time::Duration;
fn decode(f: Frame) -> Value {
    serde_json::from_str(&f.text).unwrap()
}

#[test]
fn atomic_replacement_and_quiet_noop() {
    let rows = vec![json!({"id":"a","name":"A"})];
    let feed = Feed::new(rows.clone()).unwrap();
    let watch = feed.subscribe();
    let base = feed.sync(None);
    assert!(
        feed.publish(vec![json!({"id":"x"}), json!({"id":"x"})])
            .is_err()
    );
    assert!(feed.publish(vec![json!({"id":1})]).is_err());
    assert_eq!(feed.publish(rows).unwrap(), base.cursor);
    assert!(!watch.has_changed().unwrap());
    assert!(std::sync::Arc::ptr_eq(&base.text, &feed.sync(None).text));
    assert_eq!(decode(feed.sync(Some(base.cursor)))["changes"], json!([]));
}
#[test]
fn replay_keeps_null_distinct_from_removed_fields() {
    let feed = Feed::new(vec![json!({"id":"x","gone":1,"name":"unchanged"})]).unwrap();
    let cursor = feed.sync(None).cursor;
    feed.publish(vec![json!({"id":"x","new":null,"name":"unchanged"})])
        .unwrap();
    feed.publish(vec![]).unwrap();
    assert_eq!(
        decode(feed.sync(Some(cursor)))["changes"],
        json!([
            {"set":{"x":{"new":null}},"unset":{"x":["gone"]}},
            {"remove":["x"],"order":[]}
        ])
    );
}
#[test]
fn eviction_and_foreign_cursors_force_a_snapshot() {
    for retention in [
        Retention {
            changes: 1,
            ..Default::default()
        },
        Retention {
            bytes: 1,
            ..Default::default()
        },
        Retention {
            age: Duration::ZERO,
            ..Default::default()
        },
    ] {
        let feed = Feed::with_retention(vec![], retention).unwrap();
        let base = feed.sync(None).cursor;
        feed.publish(vec![json!({"id":"old"})]).unwrap();
        let current = vec![json!({"id":"new"})];
        feed.publish(current.clone()).unwrap();
        for cursor in [base, Feed::new(vec![]).unwrap().sync(None).cursor] {
            assert_eq!(decode(feed.sync(Some(cursor)))["rows"], json!(current));
        }
    }
}
