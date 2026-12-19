//! Stateless changes for applications with their own transport, typed
//! records and revision history. Only compare views of the same authorized
//! scope. Keys must be nonempty strings and values must serialize to JSON.
pub use crate::sequence::{fingerprint, sequence_edit};
use serde::Serialize;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

/// Compare before serialization and emit only changed or removed keys.
pub fn map_patch<T: PartialEq + Serialize>(
    before: &BTreeMap<String, T>,
    after: &BTreeMap<String, T>,
) -> Option<Value> {
    let upsert = after
        .iter()
        .filter(|(key, value)| before.get(*key) != Some(*value))
        .map(|(key, value)| (key.clone(), json!(value)))
        .collect::<Map<_, _>>();
    let remove = before
        .keys()
        .filter(|key| !after.contains_key(*key))
        .collect::<Vec<_>>();
    (!upsert.is_empty() || !remove.is_empty()).then(|| json!({"upsert": upsert, "remove": remove}))
}

/// Patch each scope independently, including newly created empty scopes.
pub fn nested_patch<T: PartialEq + Serialize>(
    before: &BTreeMap<String, BTreeMap<String, T>>,
    after: &BTreeMap<String, BTreeMap<String, T>>,
) -> Option<Value> {
    let empty = BTreeMap::new();
    let scopes = after
        .iter()
        .filter_map(|(scope, values)| {
            let patch = map_patch(before.get(scope).unwrap_or(&empty), values).or_else(|| {
                (!before.contains_key(scope)).then(|| json!({"upsert": {}, "remove": []}))
            });
            patch.map(|patch| (scope.clone(), patch))
        })
        .collect::<Map<_, _>>();
    let remove = before
        .keys()
        .filter(|scope| !after.contains_key(*scope))
        .collect::<Vec<_>>();
    (!scopes.is_empty() || !remove.is_empty()).then(|| json!({"scopes": scopes, "remove": remove}))
}

/// Encode compact edits where smaller, otherwise replace the affected list.
pub fn sequence_map_patch(
    before: &BTreeMap<String, Vec<String>>,
    after: &BTreeMap<String, Vec<String>>,
) -> Option<Value> {
    let mut upsert = Map::new();
    let mut edit = Map::new();
    for (key, values) in after {
        if before.get(key) == Some(values) {
            continue;
        }
        if let Some(delta) = before
            .get(key)
            .and_then(|previous| sequence_edit(previous, values))
        {
            edit.insert(key.clone(), delta);
        } else {
            upsert.insert(key.clone(), json!(values));
        }
    }
    let remove = before
        .keys()
        .filter(|key| !after.contains_key(*key))
        .collect::<Vec<_>>();
    (!upsert.is_empty() || !edit.is_empty() || !remove.is_empty())
        .then(|| json!({"upsert": upsert, "remove": remove, "edit": edit}))
}
