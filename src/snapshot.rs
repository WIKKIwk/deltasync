//! Reuse serialized row bytes across revisions. There is at most one cached
//! wire image per feed, independent of replay retention.
use super::{Cursor, View};
use serde_json::Value;
use std::{
    collections::{BTreeSet, HashMap},
    sync::Arc,
};

pub(super) struct Snapshot {
    text: Arc<str>,
    // Offsets mark each row's first byte. The final sentinel points one
    // byte past the last row's closing array bracket. Separators are not
    // part of the reused JSON, so a last row can safely move to the front.
    offsets: Vec<usize>,
    slots: HashMap<String, usize>,
    dirty: BTreeSet<usize>,
    reordered: bool,
}

impl Snapshot {
    pub(super) fn invalidate(&mut self, change: &Value) {
        // Track against the last rendered image, even through many changes
        // and replay evictions. Removing and readding an ID must not reuse it.
        for field in ["set", "unset", "add"] {
            if let Some(rows) = change[field].as_object() {
                for id in rows.keys() {
                    if let Some(&slot) = self.slots.get(id) {
                        self.dirty.insert(slot);
                    }
                }
            }
        }
        self.reordered |= change.get("order").is_some() || change.get("edit").is_some();
    }

    // An equal-width edit leaves every offset intact. Never mutate a frame
    // still held by a subscriber, a socket send or a caller of sync().
    fn patch_exclusive(&mut self, view: &View, cursor: Cursor) -> bool {
        let Some(text) = Arc::get_mut(&mut self.text) else {
            return false;
        };
        let header = format!(
            r#"{{"cursor":{},"rows":["#,
            serde_json::to_string(&cursor).unwrap()
        );
        if header.len() != self.offsets[0] {
            return false;
        }
        let mut edits = Vec::with_capacity(self.dirty.len());
        for &slot in &self.dirty {
            let range = self.offsets[slot]..self.offsets[slot + 1] - 1;
            let row = serde_json::to_string(&view.rows[&view.ids[slot]]).unwrap();
            if range.len() != row.len() {
                return false;
            }
            edits.push((range, row));
        }
        overwrite(&mut text[..header.len()], &header);
        for (range, row) in edits {
            overwrite(&mut text[range], &row);
        }
        self.dirty.clear();
        true
    }

    pub(super) fn render(cache: &mut Option<Self>, view: &View, cursor: Cursor) -> Arc<str> {
        if let Some(old) = cache.as_mut()
            && !old.reordered
            && (old.dirty.is_empty() || old.patch_exclusive(view, cursor))
        {
            return old.text.clone();
        }
        let mut out = Vec::with_capacity(cache.as_ref().map_or(0, |s| s.text.len()));
        out.extend_from_slice(br#"{"cursor":"#);
        serde_json::to_writer(&mut out, &cursor).unwrap();
        out.extend_from_slice(br#","rows":["#);
        let mut offsets = Vec::with_capacity(view.ids.len() + 1);
        let slots = match cache.take() {
            Some(old) if !old.reordered => {
                // Field edits splice entire unmodified spans with no row
                // lookups. Only the offsets need adjusting for length changes.
                let mut first = 0;
                for &slot in &old.dirty {
                    old.copy_span(first, slot, &mut out, &mut offsets);
                    offsets.push(out.len());
                    serde_json::to_writer(&mut out, &view.rows[&view.ids[slot]]).unwrap();
                    out.push(b',');
                    first = slot + 1;
                }
                old.copy_span(first, view.ids.len(), &mut out, &mut offsets);
                old.slots
            }
            previous => {
                let mut slots = HashMap::with_capacity(view.ids.len());
                for (i, id) in view.ids.iter().enumerate() {
                    offsets.push(out.len());
                    let encoded = previous.as_ref().and_then(|old| {
                        let &slot = old.slots.get(id)?;
                        (!old.dirty.contains(&slot)).then(|| {
                            &old.text.as_bytes()[old.offsets[slot]..old.offsets[slot + 1] - 1]
                        })
                    });
                    if let Some(bytes) = encoded {
                        out.extend_from_slice(bytes);
                    } else {
                        // Baselines arrive in wire order. Walk their dense storage
                        // directly, but a keyed move or delete can change the
                        // logical order before the first snapshot is requested.
                        let row = match view.rows.get_index(i) {
                            Some((key, row)) if key == id => row,
                            _ => &view.rows[id],
                        };
                        serde_json::to_writer(&mut out, row).unwrap();
                    }
                    out.push(b',');
                    slots.insert(id.clone(), i);
                }
                slots
            }
        };
        offsets.push(out.len());
        if !view.ids.is_empty() {
            out.pop();
        }
        out.extend_from_slice(br#"],"v":1}"#);
        let text: Arc<str> = String::from_utf8(out).unwrap().into();
        *cache = Some(Self {
            text: text.clone(),
            offsets,
            slots,
            dirty: BTreeSet::new(),
            reordered: false,
        });
        text
    }

    fn copy_span(&self, first: usize, end: usize, out: &mut Vec<u8>, offsets: &mut Vec<usize>) {
        if first == end {
            return;
        }
        let start = self.offsets[first];
        let base = out.len();
        offsets.extend(self.offsets[first..end].iter().map(|&n| base + (n - start)));
        out.extend_from_slice(&self.text.as_bytes()[start..self.offsets[end] - 1]);
        out.push(b',');
    }
}

// Both arguments are complete UTF-8 slices. No byte offsets are accepted here.
fn overwrite(dst: &mut str, src: &str) {
    assert_eq!(dst.len(), src.len());
    // SAFETY: dst is exclusive. A single equal-length copy replaces its
    // entire contents with valid UTF-8 before the mutable byte borrow ends.
    unsafe { dst.as_bytes_mut().copy_from_slice(src.as_bytes()) };
}

#[cfg(test)]
mod tests {
    use crate::Feed;
    use serde_json::{Value, json};

    #[test]
    fn exclusive_equal_width_edits_reuse_the_image_but_held_frames_are_immutable() {
        let rows = |s: &str| vec![json!({"id":"a","s":s}), json!({"id":"b","s":s})];
        let feed = Feed::new(rows("💚")).unwrap();
        let ptr = feed.sync(None).text.as_ptr();
        feed.publish(rows("éé")).unwrap();
        let held = feed.sync(None);
        assert_eq!(ptr, held.text.as_ptr());
        feed.publish(rows("abcd")).unwrap();
        let next = feed.sync(None);
        assert_ne!(held.text.as_ptr(), next.text.as_ptr());
        for (frame, expected) in [(held, "éé"), (next, "abcd")] {
            let decoded: Value = serde_json::from_str(&frame.text).unwrap();
            assert_eq!(
                decoded,
                json!({"cursor":frame.cursor,"v":1,"rows":rows(expected)})
            );
        }
    }

    #[test]
    fn width_changes_and_revision_rollover_preserve_all_slices() {
        let feed = Feed::new(vec![]).unwrap();
        for rev in 1..=12 {
            let rows = vec![
                json!({"id":"first","s":rev%2}),
                json!({"id":"last","s":if rev==4 {"long"} else {"x"}}),
            ];
            let cursor = feed.publish(rows.clone()).unwrap();
            let frame = feed.sync(None);
            let decoded: Value = serde_json::from_str(&frame.text).unwrap();
            assert_eq!(decoded, json!({"cursor":cursor,"v":1,"rows":rows}));
        }
    }
}
