//! Produce one update from two complete ordered lists. No transport or database.
use deltasync::Feed;
use json_patch::{Patch, diff, patch};
use serde_json::{Value, json};
use std::time::Instant;

const ROWS: usize = 100_000;
const RUNS: usize = 9;

fn check_patch(before: &Value, after: &Value, wire: &[u8]) {
    let operations: Patch = serde_json::from_slice(wire).unwrap();
    let mut received = before.clone();
    patch(&mut received, &operations.0).unwrap();
    assert_eq!(&received, after);
}

fn measure(before: &Value, after: &Value, round: usize) -> Value {
    let mut measurements = json!({});
    for slot in 0..3 {
        // Rotate first position. Inputs, baseline creation and validation are untimed.
        match (slot + round) % 3 {
            0 => {
                let feed = Feed::new(before.as_array().unwrap().clone()).unwrap();
                let cursor = *feed.subscribe().borrow();
                let rows = after.as_array().unwrap().clone();
                let start = Instant::now();
                feed.publish(rows).unwrap();
                let frame = feed.sync(Some(cursor));
                let us = start.elapsed().as_micros();
                let body: Value = serde_json::from_str(&frame.text).unwrap();
                assert_eq!(body["base"], 0);
                assert_eq!(body["cursor"]["rev"], 1);
                assert_eq!(body["cursor"]["epoch"], json!(cursor)["epoch"]);
                let snapshot: Value = serde_json::from_str(&feed.sync(None).text).unwrap();
                assert_eq!(&snapshot["rows"], after);
                measurements["deltasync"] =
                    json!({"us":us,"bytes":frame.text.len(),"frame":frame.text.as_ref()});
            }
            1 => {
                let start = Instant::now();
                let patch = diff(before, after);
                let wire = serde_json::to_vec(&patch).unwrap();
                let us = start.elapsed().as_micros();
                measurements["json_patch"] =
                    json!({"us":us,"bytes":wire.len(),"ops":patch.0.len()});
                drop(patch);
                check_patch(before, after, &wire);
            }
            _ => {
                let start = Instant::now();
                let wire = serde_json::to_vec(after).unwrap();
                let us = start.elapsed().as_micros();
                assert_eq!(&serde_json::from_slice::<Value>(&wire).unwrap(), after);
                measurements["snapshot"] = json!({"us":us,"bytes":wire.len()});
            }
        }
    }
    measurements
}

fn main() {
    let before = Value::Array(
        (1..=ROWS)
            .map(|id| json!({"id":id.to_string(),"priority":id,"status":0}))
            .collect(),
    );
    let mut report = json!({"rows":ROWS, "runs":RUNS, "cases":{}});
    for case in ["status", "batch", "move"] {
        let mut after = before.clone();
        // An application that knows the exact operation has more information
        // than a generic diff. Record this separate size reference as well.
        let explicit = if case == "move" {
            after.as_array_mut().unwrap().rotate_right(1);
            after[0]["priority"] = json!(-1);
            json!([{"op":"move","from":format!("/{}", ROWS-1),"path":"/0"},
                {"op":"replace","path":"/0/priority","value":-1}])
        } else {
            let indices = if case == "status" {
                ROWS / 2..ROWS / 2 + 1
            } else {
                0..96
            };
            Value::Array(
                indices
                    .map(|i| {
                        after[i]["status"] = json!(1);
                        json!({"op":"replace","path":format!("/{i}/status"),"value":1})
                    })
                    .collect(),
            )
        };
        let wire = serde_json::to_vec(&explicit).unwrap();
        check_patch(&before, &after, &wire);
        let _ = measure(&before, &after, 0);
        let samples: Vec<_> = (0..RUNS).map(|r| measure(&before, &after, r)).collect();
        report["cases"][case] = json!({"explicit_bytes":wire.len(),"samples":samples});
    }
    println!("{report}");
}
