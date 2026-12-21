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

    pub(super) fn render(cache: &mut Option<Self>, view: &View, cursor: Cursor) -> Arc<str> {
        if let Some(old) = cache.as_ref()
            && !old.reordered
            && old.dirty.is_empty()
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
