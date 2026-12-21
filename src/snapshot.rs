//! Reuse serialized row bytes across revisions. There is at most one cached
//! wire image per feed, independent of replay retention.
use super::{Cursor, View};
use serde_json::Value;
use std::{
    collections::{BTreeSet, HashMap},
    ops::Range,
    sync::Arc,
};

pub(super) struct Snapshot {
    text: Arc<str>,
    // Offsets mark each row's first byte. The final sentinel points one
    // byte past the last row's closing array bracket. Separators are not
    // part of the reused JSON, so a last row can safely move to the front.
    offsets: Vec<usize>,
    // None borrows the view's dense positions under the feed lock. Freeze
    // them before a removal or a replacement can renumber the stored rows.
    slots: Option<HashMap<String, usize>>,
    dirty: BTreeSet<usize>,
    // Map rendered positions back to the original ID index. An empty
    // layout is identity. Pending ranges refer to the last rendered text.
    layout: Vec<Range<usize>>,
    pending: Order,
}

// Keep both lookup and composition bounded even with no replay retention.
const MAX_SPANS: usize = 32;

enum Order {
    Same,
    Copy(Vec<Range<usize>>),
    Rebuild,
}

impl Order {
    fn apply(&mut self, change: &Value) {
        if change.get("order").is_some() {
            *self = Self::Rebuild;
        } else if let Some(edit) = change.get("edit") {
            // Only internal, membership-preserving sequence edits can reuse
            // the index. Inserts and deletes take the general rebuild path.
            let ops = edit["ops"].as_array().unwrap();
            if matches!(self, Self::Rebuild)
                || edit["base_len"] != edit["len"]
                || ops.len() > MAX_SPANS
                || ops.iter().any(|op| op[0] != 0)
            {
                *self = Self::Rebuild;
                return;
            }
            let ranges = ops
                .iter()
                .map(|op| {
                    let start = op[1].as_u64().unwrap() as usize;
                    start..start + op[2].as_u64().unwrap() as usize
                })
                .collect::<Vec<_>>();
            *self = match self {
                Self::Copy(previous) => {
                    compose(previous, &ranges).map_or(Self::Rebuild, Self::Copy)
                }
                _ => Self::Copy(ranges),
            };
        }
    }
}

// Express a permutation of an already permuted list in its original slots.
// Coalesce adjacent spans, e.g. successive last-to-front moves stay at two.
fn compose(layout: &[Range<usize>], ranges: &[Range<usize>]) -> Option<Vec<Range<usize>>> {
    let mut result: Vec<Range<usize>> = Vec::new();
    for range in ranges {
        let mut start = 0;
        for part in layout {
            let end = start + part.len();
            let lo = range.start.max(start);
            let hi = range.end.min(end);
            if lo < hi {
                let slice = part.start + (lo - start)..part.start + (hi - start);
                if let Some(last) = result.last_mut()
                    && last.end == slice.start
                {
                    last.end = slice.end;
                } else if result.len() == MAX_SPANS {
                    return None;
                } else {
                    result.push(slice);
                }
            }
            start = end;
            if end >= range.end {
                break;
            }
        }
    }
    Some(result)
}

impl Snapshot {
    pub(super) fn freeze_slots(&mut self, view: &View) {
        self.slots.get_or_insert_with(|| {
            view.rows
                .keys()
                .enumerate()
                .map(|(i, id)| (id.clone(), i))
                .collect()
        });
    }

    pub(super) fn before_replace(&mut self, view: &View, change: &Value) {
        // A full replacement stores rows in logical order. Earlier keyed
        // moves can leave the old storage permuted even on a field-only reload.
        if !self.layout.is_empty()
            || !matches!(self.pending, Order::Same)
            || change.get("edit").is_some()
            || change.get("order").is_some()
        {
            self.freeze_slots(view);
        }
    }

    fn position(&self, view: &View, id: &str) -> Option<usize> {
        let slot = match &self.slots {
            Some(slots) => *slots.get(id)?,
            None => view.rows.get_index_of(id)?,
        };
        if self.layout.is_empty() {
            return Some(slot);
        }
        let mut start = 0;
        for part in &self.layout {
            if part.contains(&slot) {
                return Some(start + (slot - part.start));
            }
            start += part.len();
        }
        None
    }

    pub(super) fn invalidate(&mut self, view: &View, change: &Value) {
        // Track against the last rendered image, even through many changes
        // and replay evictions. Removing and readding an ID must not reuse it.
        for field in ["set", "unset", "add"] {
            if let Some(rows) = change[field].as_object() {
                for id in rows.keys() {
                    if let Some(slot) = self.position(view, id) {
                        self.dirty.insert(slot);
                    }
                }
            }
        }
        self.pending.apply(change);
    }

    // An equal-width edit leaves every offset intact. Never mutate a frame
    // still held by a subscriber, a socket send or a caller of sync().
    fn patch_exclusive(&mut self, view: &View, cursor: Cursor) -> bool {
        let Some(text) = Arc::get_mut(&mut self.text) else {
            return false;
        };
        // The epoch never changes within a feed. Update only the revision
        // digits, and take the normal splice path if their width changes or
        // the serialized cursor no longer has this suffix.
        let Some(prefix) = text[..self.offsets[0]].strip_suffix(r#"},"rows":["#) else {
            return false;
        };
        let revision = cursor.rev.to_string();
        let end = prefix.len();
        let start = end.saturating_sub(revision.len());
        if !prefix[..start].ends_with(r#""rev":"#) {
            return false;
        }

        // A single small field update needs neither a vector of edits nor
        // heap storage for the serialized row. Do not touch the live frame
        // until the replacement is complete and exactly the expected size.
        if self.dirty.len() == 1 {
            let slot = *self.dirty.first().unwrap();
            let range = self.offsets[slot]..self.offsets[slot + 1] - 1;
            let mut buf = [0u8; 256];
            if range.len() <= buf.len() {
                let row = if self.slots.is_none() && self.layout.is_empty() {
                    view.rows.get_index(slot).unwrap().1
                } else {
                    &view.rows[&view.ids[slot]]
                };
                let mut dest = &mut buf[..range.len()];
                if serde_json::to_writer(&mut dest, row).is_err() || !dest.is_empty() {
                    return false;
                }
                let encoded = std::str::from_utf8(&buf[..range.len()]).unwrap();
                overwrite(&mut text[start..end], &revision);
                overwrite(&mut text[range], encoded);
                self.dirty.clear();
                return true;
            }
        }
        // Bound staging while checking widths. Large changes stream into a
        // replacement image without first holding every encoded row.
        let mut budget = 256 * 1024usize;
        let mut edits = Vec::with_capacity(self.dirty.len().min(256));
        for &slot in &self.dirty {
            let range = self.offsets[slot]..self.offsets[slot + 1] - 1;
            if range.len() > budget {
                return false;
            }
            budget -= range.len();
            let row = serde_json::to_string(&view.rows[&view.ids[slot]]).unwrap();
            if range.len() != row.len() {
                return false;
            }
            edits.push((range, row));
        }
        overwrite(&mut text[start..end], &revision);
        for (range, row) in edits {
            overwrite(&mut text[range], &row);
        }
        self.dirty.clear();
        true
    }

    pub(super) fn render(cache: &mut Option<Self>, view: &View, cursor: Cursor) -> Arc<str> {
        if let Some(old) = cache.as_mut() {
            match std::mem::replace(&mut old.pending, Order::Same) {
                Order::Same => {
                    if old.dirty.is_empty() || old.patch_exclusive(view, cursor) {
                        return old.text.clone();
                    }
                    let all = 0..view.ids.len();
                    old.splice(view, cursor, std::slice::from_ref(&all));
                    return old.text.clone();
                }
                Order::Copy(ranges) => {
                    let layout = if old.layout.is_empty() {
                        Some(ranges.clone())
                    } else {
                        compose(&old.layout, &ranges)
                    };
                    if let Some(layout) = layout {
                        old.splice(view, cursor, &ranges);
                        old.layout = layout;
                        return old.text.clone();
                    }
                }
                Order::Rebuild => {}
            }
        }
        let mut out = Vec::with_capacity(cache.as_ref().map_or(0, |s| s.text.len()));
        out.extend_from_slice(br#"{"cursor":"#);
        serde_json::to_writer(&mut out, &cursor).unwrap();
        out.extend_from_slice(br#","rows":["#);
        let mut offsets = Vec::with_capacity(view.ids.len() + 1);
        let previous = cache.take();
        let n = view.ids.len();
        offsets.resize(n, 0);
        let aligned = if previous.is_none() && n >= 32_768 {
            let lanes = std::thread::available_parallelism().map_or(1, |n| n.get().min(4));
            Self::cold_rows(view, &mut out, &mut offsets, lanes)
        } else {
            Self::write_rows(view, 0, previous.as_ref(), &mut out, &mut offsets)
        };
        drop(previous);
        let slots = (!aligned).then(|| {
            view.ids
                .iter()
                .enumerate()
                .map(|(i, id)| (id.clone(), i))
                .collect()
        });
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
            pending: Order::Same,
            layout: Vec::new(),
        });
        text
    }

    // The caller serializes the first chunk of each group. Helpers own
    // disjoint offset slices. Drain replies in wire order, regardless of
    // which helper completes first.
    // One buffer per helper, reused until the initial image is complete.
    fn cold_rows(view: &View, out: &mut Vec<u8>, offsets: &mut [usize], lanes: usize) -> bool {
        use std::sync::mpsc::sync_channel;

        if lanes == 1 {
            return Self::write_rows(view, 0, None, out, offsets);
        }
        // Budget ~1/16 of the rows across all helper buffers, with a
        // minimum of 4096 rows. Wide rows can grow their buffers.
        let chunk = offsets.len().div_ceil(16).max(4096).div_ceil(lanes - 1);
        std::thread::scope(|scope| {
            let mut workers = Vec::new();
            for _ in 1..lanes {
                let (send, jobs) = sync_channel::<(usize, &mut [usize], Vec<u8>)>(1);
                let (done, results) = sync_channel(1);
                let worker = std::thread::Builder::new().spawn_scoped(scope, move || {
                    for (start, slots, mut bytes) in jobs {
                        bytes.clear();
                        let aligned = Self::write_rows(view, start, None, &mut bytes, slots);
                        if done.send((aligned, slots, bytes)).is_err() {
                            break;
                        }
                    }
                });
                if worker.is_err() {
                    break;
                }
                workers.push((send, results, Vec::with_capacity(chunk * 48)));
            }
            if workers.is_empty() {
                return Self::write_rows(view, 0, None, out, offsets);
            }
            let group = chunk * (workers.len() + 1);
            let mut aligned = true;
            for (i, slots) in offsets.chunks_mut(group).enumerate() {
                let start = i * group;
                let (head, rest) = slots.split_at_mut(chunk.min(slots.len()));
                let count = rest.len().div_ceil(chunk);
                let active = &mut workers[..count];
                for (j, (part, (send, _, buffer))) in
                    rest.chunks_mut(chunk).zip(active.iter_mut()).enumerate()
                {
                    send.send((start + (j + 1) * chunk, part, std::mem::take(buffer)))
                        .unwrap();
                }
                aligned &= Self::write_rows(view, start, None, out, head);
                for (_, results, buffer) in active {
                    let (ordered, slots, bytes) = results.recv().unwrap();
                    aligned &= ordered;
                    for offset in slots {
                        *offset += out.len();
                    }
                    out.extend_from_slice(&bytes);
                    *buffer = bytes;
                }
            }
            aligned
        })
    }

    fn write_rows(
        view: &View,
        start: usize,
        previous: Option<&Self>,
        out: &mut Vec<u8>,
        offsets: &mut [usize],
    ) -> bool {
        let mut aligned = true;
        for (index, offset) in offsets.iter_mut().enumerate() {
            let i = start + index;
            let id = &view.ids[i];
            let (stored_id, stored_row) = view.rows.get_index(i).unwrap();
            let in_order = stored_id == id;
            aligned &= in_order;
            *offset = out.len();
            let encoded = previous.and_then(|old| {
                let slot = old.position(view, id)?;
                (!old.dirty.contains(&slot))
                    .then(|| &old.text.as_bytes()[old.offsets[slot]..old.offsets[slot + 1] - 1])
            });
            if let Some(bytes) = encoded {
                out.extend_from_slice(bytes);
            } else {
                // Baselines arrive in wire order. Walk their dense storage
                // directly, but a keyed move or delete can change the
                // logical order before the first snapshot is requested.
                let row = if in_order { stored_row } else { &view.rows[id] };
                serde_json::to_writer(&mut *out, row).unwrap();
            }
            out.push(b',');
        }
        aligned
    }

    // Copy only continuous runs of unchanged JSON. The dirty set is in
    // source coordinates, while offsets.len() is the destination position.
    fn splice(&mut self, view: &View, cursor: Cursor, ranges: &[Range<usize>]) {
        let mut out = String::with_capacity(self.text.len() + 1024);
        out.push_str(r#"{"cursor":"#);
        out.push_str(&serde_json::to_string(&cursor).unwrap());
        out.push_str(r#","rows":["#);
        let mut offsets = Vec::with_capacity(view.ids.len() + 1);
        for range in ranges {
            let mut first = range.start;
            for &slot in self.dirty.range(range.clone()) {
                self.copy_span(first, slot, &mut out, &mut offsets);
                let id = &view.ids[offsets.len()];
                offsets.push(out.len());
                out.push_str(&serde_json::to_string(&view.rows[id]).unwrap());
                out.push(',');
                first = slot + 1;
            }
            self.copy_span(first, range.end, &mut out, &mut offsets);
        }
        debug_assert_eq!(offsets.len(), view.ids.len());
        offsets.push(out.len());
        if !view.ids.is_empty() {
            out.pop();
        }
        out.push_str(r#"],"v":1}"#);
        // All source spans have been copied. Release our old image before
        // allocating the new Arc so the allocator can reuse its storage.
        self.text = Arc::default();
        self.offsets = offsets;
        self.text = Arc::from(out.as_str());
        self.dirty.clear();
    }

    fn copy_span(&self, first: usize, end: usize, out: &mut String, offsets: &mut Vec<usize>) {
        if first == end {
            return;
        }
        let start = self.offsets[first];
        let base = out.len();
        offsets.extend(self.offsets[first..end].iter().map(|&n| base + (n - start)));
        out.push_str(&self.text[start..self.offsets[end] - 1]);
        out.push(',');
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
    fn cold_workers_match_serial_bytes_and_offsets_after_an_early_move() {
        use super::Snapshot;
        let mut view = crate::View::build(
            (0..32_773)
                .map(|i| json!({"id":i.to_string(), "text":"é\n"}))
                .collect(),
        )
        .unwrap();
        // Move a row to a helper's chunk before the first image is built.
        // Its payload is larger than that helper's initial allocation.
        view.rows["30000"]["text"] = json!("🦊".repeat(52_000));
        view.ids.swap(30000, 4097);
        let mut expected = b"prefix".to_vec();
        let mut starts = vec![0; view.ids.len()];
        assert!(!Snapshot::write_rows(
            &view,
            0,
            None,
            &mut expected,
            &mut starts
        ));
        for lanes in 1..=4 {
            let mut out = b"prefix".to_vec();
            let mut offsets = vec![usize::MAX; view.ids.len()];
            assert!(!Snapshot::cold_rows(&view, &mut out, &mut offsets, lanes));
            assert!(out == expected, "bytes with {lanes} lanes");
            assert!(offsets == starts, "offsets with {lanes} lanes");
        }
    }

    #[test]
    fn large_cold_image_and_edits_across_chunk_boundaries_match_serde() {
        let mut rows: Vec<_> = (0..32_769)
            .map(|i| json!({"id":i.to_string(), "s":"é"}))
            .collect();
        rows[16384]["extra"] = json!([null, "a\nb", 42]);
        let feed = Feed::new(rows.clone()).unwrap();
        let check = |rows: &[Value]| {
            let frame = feed.sync(None);
            let expected = format!(
                r#"{{"cursor":{},"rows":{},"v":1}}"#,
                serde_json::to_string(&frame.cursor).unwrap(),
                serde_json::to_string(rows).unwrap()
            );
            assert!(frame.text.as_ref() == expected);
        };
        check(&rows);
        for status in ["ab", "longer"] {
            for i in [
                0, 1365, 1366, 4095, 4096, 5463, 5464, 8191, 8192, 16384, 32768,
            ] {
                rows[i]["s"] = json!(status);
            }
            feed.publish(rows.clone()).unwrap();
            check(&rows);
        }
    }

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
    fn one_row_preserves_utf8_and_rebuilds_when_width_or_digit_count_changes() {
        let rows = |value: &str| vec![json!({"id":"ü","state":value}), json!({"id":"tail","n":0})];
        let feed = Feed::new(rows("blue")).unwrap();
        let mut ptr = feed.sync(None).text.as_ptr();
        for (i, value) in [
            "💚",
            "éé",
            "tiny",
            "x",
            "a".repeat(280).as_str(),
            "b".repeat(280).as_str(),
            "new",
            "old",
            "yes",
            "now",
            "end",
        ]
        .into_iter()
        .enumerate()
        {
            let cursor = feed.publish(rows(value)).unwrap();
            let frame = feed.sync(None);
            if i < 3 || i == 5 || i == 10 {
                assert_eq!(ptr, frame.text.as_ptr());
            }
            ptr = frame.text.as_ptr();
            let decoded: Value = serde_json::from_str(&frame.text).unwrap();
            assert_eq!(decoded, json!({"cursor":cursor,"v":1,"rows":rows(value)}));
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

    #[test]
    fn composed_moves_reuse_slots_and_survive_membership_changes() {
        let mut rows: Vec<_> = (0..500)
            .map(|i| json!({"id":format!("item-{i}"),"status":0}))
            .collect();
        let feed = Feed::new(rows.clone()).unwrap();
        let held = feed.sync(None);
        let verify = |rows: &[Value]| {
            let frame = feed.sync(None);
            let value: Value = serde_json::from_str(&frame.text).unwrap();
            assert_eq!(value, json!({"v":1,"cursor":frame.cursor,"rows":rows}));
        };
        for step in 1..=60 {
            rows.rotate_right(1);
            rows[0]["status"] = json!(step);
            feed.publish(rows.clone()).unwrap();
            if step % 3 == 0 {
                verify(&rows);
                let state = feed.state.lock().unwrap();
                let image = state.snapshot.as_ref().unwrap();
                assert_eq!(image.layout.len(), 2);
                assert_eq!(image.position(&state.view, "item-0"), Some(step));
            }
        }
        assert_eq!(
            serde_json::from_str::<Value>(&held.text).unwrap()["rows"][0]["id"],
            "item-0"
        );
        rows[120]["status"] = json!("💚");
        feed.publish(rows.clone()).unwrap();
        verify(&rows);
        let mut removed = rows.remove(120);
        feed.publish(rows.clone()).unwrap();
        removed["status"] = json!("restored");
        rows.insert(330, removed);
        feed.publish(rows.clone()).unwrap();
        verify(&rows);
        assert!(
            feed.state
                .lock()
                .unwrap()
                .snapshot
                .as_ref()
                .unwrap()
                .layout
                .is_empty()
        );
    }

    #[test]
    fn fragmented_moves_fall_back_and_match_the_full_view() {
        let mut rows: Vec<_> = (0..512).map(|i| json!({"id":i.to_string()})).collect();
        let feed = Feed::new(rows.clone()).unwrap();
        drop(feed.sync(None));
        let mut rebuilt = false;
        for step in 0..55 {
            let from = (step * 79 + 31) % rows.len();
            let to = (step * 199 + 2) % rows.len();
            let mut row = rows.remove(from);
            row["note"] = json!(step);
            rows.insert(to, row);
            let cursor = feed.publish(rows.clone()).unwrap();
            if step % 2 == 0 {
                let value: Value = serde_json::from_str(&feed.sync(None).text).unwrap();
                assert_eq!(value, json!({"v":1,"cursor":cursor,"rows":rows}));
                let state = feed.state.lock().unwrap();
                let layout = &state.snapshot.as_ref().unwrap().layout;
                assert!(layout.len() <= super::MAX_SPANS);
                rebuilt |= layout.is_empty();
            }
        }
        assert!(rebuilt);
    }
}
