use deltasync::patch::{map_patch, nested_patch, sequence_map_patch};
use serde_json::json;
use std::collections::BTreeMap;

#[test]
fn scoped_changes_preserve_empty_scopes_and_omit_unchanged_records() {
    let rows = BTreeMap::from([("a".to_owned(), 1), ("b".to_owned(), 2)]);
    assert_eq!(map_patch(&rows, &rows), None);
    let old = BTreeMap::from([("x".into(), rows), ("y".into(), BTreeMap::new())]);
    let new = BTreeMap::from([
        ("x".into(), BTreeMap::from([("a".into(), 3)])),
        ("z".into(), BTreeMap::new()),
    ]);
    assert_eq!(
        nested_patch(&old, &new),
        Some(json!({
            "scopes": {"x":{"upsert":{"a":3},"remove":["b"]},"z":{"upsert":{},"remove":[]}},
            "remove":["y"]
        }))
    );
}

#[test]
fn each_changed_list_uses_one_encoding() {
    let ids: Vec<_> = (0..100).map(|i| format!("item-{i}")).collect();
    let old = BTreeMap::from([("x".into(), ids.clone()), ("y".into(), vec![])]);
    let mut moved = ids;
    moved.rotate_right(1);
    let new = BTreeMap::from([("x".into(), moved), ("z".into(), vec!["added".into()])]);
    let patch = sequence_map_patch(&old, &new).unwrap();
    assert_eq!(patch["edit"]["x"]["ops"], json!([[0, 99, 1], [0, 0, 99]]));
    assert_eq!(patch["upsert"], json!({"z":["added"]}));
    assert_eq!(patch["remove"], json!(["y"]));
}
