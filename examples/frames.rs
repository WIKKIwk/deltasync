//! Emit a real multi-step wire exchange for the Dart compatibility test.
use deltasync::Feed;
use serde_json::json;
fn main() {
    let mut rows: Vec<_> = (0..200)
        .map(|i| json!({"id":format!("parcel-{i}"),"status":"queued","old":42}))
        .collect();
    let feed = Feed::new(rows.clone()).unwrap();
    let first = feed.sync(None);
    println!("{}", first.text);
    rows[0] = json!({"id":"parcel-0","status":"sent","comment":null});
    feed.publish(rows.clone()).unwrap();
    rows.remove(22);
    let moved = rows.remove(100);
    rows.insert(1, moved);
    rows.push(json!({"id":"ўзбек-😀","status":"new"}));
    feed.publish(rows).unwrap();
    println!("{}", feed.sync(Some(first.cursor)).text);
    println!("{}", feed.sync(None).text);
}
