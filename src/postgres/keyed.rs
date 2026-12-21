//! A keyed projection has one row per id and a stable
//! sort key. Only this listener writes its feed, including during recovery.
use super::{Error, PgSource, id::Kind, trigger::quote};
use crate::{Feed, View};
use serde_json::{Value, json};
use sqlx::{Arguments, Executor, Postgres};
use std::collections::BTreeSet;

#[derive(Clone)]
pub(super) struct Order {
    pub(super) kind: Option<Kind>,
    pub(super) column: String,
    limit: Option<usize>,
}

struct Boundary {
    rank: i64,
    id: String,
    affected: i64,
}

impl PgSource {
    /// Supply a row-local SELECT *without* ordering, LIMIT or OFFSET. The
    /// source owns ascending (rank, id) order and optional top-N membership.
    /// Use integer, UUID, text or varchar IDs. The rank is an integer or id itself.
    pub fn keyed(
        channel: &str,
        select: &str,
        rank: &str,
        limit: Option<usize>,
    ) -> Result<Self, Error> {
        let mut source = Self::new(channel, select)?;
        quote(rank)?;
        if limit.is_some_and(|n| n == 0 || n > i64::MAX as usize) {
            return Err(Error::Limit);
        }
        source.order = Some(Order {
            kind: None,
            column: rank.into(),
            limit,
        });
        Ok(source)
    }

    /// Signal one changed id in the writer's transaction. For a primary key
    /// change signal both ids, or install the automatic trigger.
    pub async fn notify_id<'e>(
        &self,
        writer: impl Executor<'e, Database = Postgres>,
        id: impl std::fmt::Display,
    ) -> Result<(), Error> {
        self.signal(writer, Some(id.to_string())).await
    }
}

impl Order {
    pub(super) fn baseline(&self, select: &str, scalar: bool) -> Result<String, Error> {
        let limit = self
            .limit
            .map(|n| format!(" LIMIT {n}"))
            .unwrap_or_default();
        let prefix = if self.column == "id" {
            String::new()
        } else {
            format!("ds.{}, ", quote(&self.column)?)
        };
        // Standalone load accepts any SQLx Executor, including a consumed
        // borrow. Resolve its text collation in the same statement. Live
        // feeds already know the type and use the native index expression.
        let key = match self.kind {
            Some(kind) => kind.order_expr(),
            None => {
                r#"CASE WHEN pg_typeof(ds.id) IN ('text'::regtype,'varchar'::regtype) THEN ds.id::text COLLATE "C" END, ds.id"#
            }
        };
        let fields = if scalar { "ds.*" } else { "to_jsonb(ds.*)" };
        Ok(format!(
            "SELECT {fields} FROM (\n{select}\n) AS ds ORDER BY {prefix}{key}{limit}"
        ))
    }

    pub(super) fn validate(&self, rows: &[Value]) -> Result<(), Error> {
        for row in rows {
            let id = &row["id"];
            let text = id.as_str().is_some_and(|id| !id.is_empty());
            let valid = match self.kind {
                Some(Kind::Integer) => id.is_i64(),
                Some(Kind::Text | Kind::Uuid) => text,
                None => text || id.is_i64(),
            };
            if !valid || (self.column != "id" && !row[&self.column].is_i64()) {
                return Err(Error::Key(self.column.clone()));
            }
        }
        Ok(())
    }

    // PostgreSQL emits canonical UUIDs, whose byte order matches lexical
    // order. Numeric-looking text remains text, even when sorted by id.
    fn sort_key<'a>(&self, row: &'a Value) -> (i64, i64, &'a str) {
        let id = row["id"].as_str().unwrap();
        let rank = if self.column == "id" {
            0
        } else {
            row[&self.column].as_i64().unwrap()
        };
        let numeric = if self.kind == Some(Kind::Integer) {
            id.parse().unwrap()
        } else {
            0
        };
        (rank, numeric, id)
    }

    fn boundary(&self, feed: &Feed, ids: &BTreeSet<String>) -> Option<Boundary> {
        let limit = self.limit?;
        let state = feed.state.lock().unwrap();
        let view = &state.view;
        if view.ids.len() < limit {
            return None;
        }
        let last = view.ids.last()?;
        let (rank, _, id) = self.sort_key(&view.rows[last]);
        Some(Boundary {
            rank,
            id: id.to_owned(),
            affected: ids.iter().filter(|id| view.rows.contains_key(*id)).count() as i64,
        })
    }

    pub(super) async fn refresh(
        &self,
        source: &PgSource,
        db: &mut sqlx::postgres::PgListener,
        feed: &Feed,
        ids: &mut BTreeSet<String>,
    ) -> Result<(), Error> {
        loop {
            let edge = self.boundary(feed, ids);
            let mut rows = self.fetch(source, &mut *db, edge, ids).await?;
            if self.limit.is_some() && Self::include_moved(feed, ids, &rows) {
                continue;
            }
            source.prepare_rows(&mut rows)?;
            return self.apply_view(feed, ids, View::build(rows)?);
        }
    }

    // A later commit may already have moved a cached row beyond the boundary
    // while its notification is still queued. Count it as touched and retry
    // before publishing. Each retry adds at least one previously cached ID.
    fn include_moved(feed: &Feed, ids: &mut BTreeSet<String>, rows: &[Value]) -> bool {
        let mut candidates = rows
            .iter()
            .map(|row| match row["id"].as_str() {
                Some(s) => s.to_owned(),
                None => row["id"].to_string(),
            })
            .filter(|id| !ids.contains(id))
            .peekable();
        if candidates.peek().is_none() {
            return false;
        }
        let state = feed.state.lock().unwrap();
        let moved: Vec<_> = candidates
            .filter(|id| state.view.rows.contains_key(id))
            .collect();
        let retry = !moved.is_empty();
        ids.extend(moved);
        retry
    }

    /// Fetch touched keys and any necessary replacements in one MVCC
    /// snapshot. A zero LIMIT skips the tail even on a full window.
    async fn fetch<'e>(
        &self,
        source: &PgSource,
        db: impl Executor<'e, Database = Postgres>,
        edge: Option<Boundary>,
        ids: &BTreeSet<String>,
    ) -> Result<Vec<Value>, Error> {
        let mut args = source.args.clone();
        let kind = self.kind.expect("live source prepared before refresh");
        let ty = kind.sql_type();
        args.add(ids.iter().map(String::as_str).collect::<Vec<_>>())
            .map_err(sqlx::Error::Encode)?;
        let n = args.len();
        let select = &source.select;
        let sql = if let Some(edge) = edge {
            let rank = if self.column == "id" {
                "0::bigint".to_owned()
            } else {
                quote(&self.column)?
            };
            let key = kind.order_expr();
            args.add(edge.rank).map_err(sqlx::Error::Encode)?;
            args.add(edge.id).map_err(sqlx::Error::Encode)?;
            args.add(edge.affected).map_err(sqlx::Error::Encode)?;
            let boundary = format!("(${}, ${}::{ty})", n + 1, n + 2);
            let count = n + 3;
            // Limit *keys* before projecting. PostgreSQL can otherwise
            // evaluate expensive fields for every candidate before sorting.
            format!(
                r#"WITH ds_rows AS NOT MATERIALIZED (
{select}
), ds_changed AS MATERIALIZED (
  SELECT * FROM ds_rows WHERE id = ANY(${n}::{ty}[]) AND ({rank}, {key}) <= {boundary}
)
SELECT to_jsonb(d.*) FROM ds_changed d
UNION ALL
SELECT to_jsonb(d.*) FROM ds_rows d
WHERE ${count} > (SELECT count(*) FROM ds_changed)
  AND d.id = ANY(ARRAY(
    SELECT id FROM ds_rows WHERE ({rank}, {key}) > {boundary}
    ORDER BY {rank}, {key} LIMIT (SELECT GREATEST(0, ${count} - count(*)) FROM ds_changed)
  ))"#
            )
        } else {
            format!("SELECT to_jsonb(d.*) FROM (\n{select}\n) d WHERE d.id = ANY(${n}::{ty}[])")
        };
        let rows = sqlx::query_scalar_with::<_, Value, _>(&sql, args)
            .fetch_all(db)
            .await?;
        Ok(rows)
    }

    fn locate(&self, view: &View, row: &Value) -> usize {
        let key = self.sort_key(row);
        view.ids
            .partition_point(|id| self.sort_key(&view.rows[id]) < key)
    }

    // The cached row is still present when finding the insertion point.
    // A forward move loses one predecessor when the old row is removed.
    fn move_existing(
        &self,
        view: &mut View,
        row: &Value,
        change: &mut Value,
        order_hash: &mut Option<String>,
    ) {
        let id = row["id"].as_str().unwrap();
        let from = self.locate(view, &view.rows[id]);
        let insertion = self.locate(view, row);
        let to = insertion - usize::from(insertion > from);
        if from != to {
            if let Some(edit) = crate::sequence::move_one(&mut view.ids, from, to, order_hash) {
                change["edit"] = edit;
            } else {
                change["order"] = json!(view.ids);
            }
        }
    }

    // Locate old and new positions in the still-sorted baseline. Only the
    // changed ranks are sorted. Consecutive untouched IDs stay in order.
    fn merged_ids(&self, view: &View, patch: &View, removed: &BTreeSet<String>) -> Vec<String> {
        let locate = |row: &Value| self.locate(view, row);
        let mut deletes = Vec::new();
        for id in removed {
            deletes.push(locate(&view.rows[id]));
        }
        let mut inserts = Vec::new();
        for (id, row) in &patch.rows {
            if let Some(old) = view.rows.get(id) {
                if old[&self.column] == row[&self.column] {
                    continue;
                }
                deletes.push(locate(old));
            }
            inserts.push((self.sort_key(row), id));
        }
        inserts.sort_unstable_by_key(|&(key, _)| key);
        deletes.sort_unstable();
        let mut cuts = deletes.into_iter().peekable();
        let mut next = Vec::with_capacity(view.ids.len() + inserts.len() - cuts.len());
        let mut from = 0;
        for (_, id) in inserts {
            let at = locate(&patch.rows[id]);
            while let Some(cut) = cuts.next_if(|&cut| cut < at) {
                next.extend_from_slice(&view.ids[from..cut]);
                from = cut + 1;
            }
            next.extend_from_slice(&view.ids[from..at]);
            next.push(id.clone());
            from = at;
        }
        for cut in cuts {
            next.extend_from_slice(&view.ids[from..cut]);
            from = cut + 1;
        }
        next.extend_from_slice(&view.ids[from..]);
        next
    }

    fn apply_view(
        &self,
        feed: &Feed,
        ids: &BTreeSet<String>,
        mut patch: View,
    ) -> Result<(), Error> {
        let mut state = feed.state.lock().unwrap();
        let crate::State {
            view,
            snapshot,
            order_hash,
            ..
        } = &mut *state;
        let mut change = json!({});
        let mut removed: BTreeSet<_> = ids
            .iter()
            .filter(|id| view.rows.contains_key(*id) && !patch.rows.contains_key(*id))
            .cloned()
            .collect();

        // Ordinary field edits never walk or clone the unaffected cache.
        let rank = &self.column;
        if removed.is_empty()
            && patch.rows.len() == 1
            && let Some((id, row)) = patch.rows.first()
            && let Some(old) = view.rows.get(id)
        {
            if old[rank] != row[rank] {
                self.move_existing(view, row, &mut change, order_hash);
            }
        } else if !removed.is_empty()
            || patch
                .rows
                .iter()
                .any(|(id, row)| view.rows.get(id).is_none_or(|old| old[rank] != row[rank]))
        {
            let mut order = self.merged_ids(view, &patch, &removed);
            if let Some(limit) = self.limit {
                for id in order.drain(limit.min(order.len())..) {
                    patch.rows.swap_remove(&id);
                    if view.rows.contains_key(&id) {
                        removed.insert(id);
                    }
                }
            }
            view.order_change(&mut change, &order);
            if let Some(snapshot) = snapshot
                && (!removed.is_empty() || order.len() != view.ids.len())
            {
                snapshot.freeze_slots(view);
            }
            *order_hash = None;
            view.ids = order;
        }
        if !removed.is_empty() {
            change["remove"] = json!(removed);
            for id in removed {
                view.rows.swap_remove(&id);
            }
        }
        for (id, row) in patch.rows {
            view.row_change(&mut change, &id, &row);
            view.rows.insert(id, row);
        }
        if change != json!({}) {
            feed.record(state, change);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    impl Order {
        fn apply(
            &self,
            feed: &Feed,
            ids: &BTreeSet<String>,
            mut rows: Vec<Value>,
        ) -> Result<(), Error> {
            let mut source = PgSource::new("test", "SELECT 1")?;
            source.order = Some(self.clone());
            source.prepare_rows(&mut rows)?;
            self.apply_view(feed, ids, View::build(rows)?)
        }
    }

    fn row(id: i64, rank: i64) -> Value {
        json!({"id":id,"priority":rank})
    }
    fn order() -> Order {
        Order {
            kind: Some(Kind::Integer),
            column: "priority".into(),
            limit: Some(2),
        }
    }
    #[test]
    fn text_order_keeps_numeric_strings_and_unicode_distinct() {
        let order = Order {
            kind: Some(Kind::Text),
            column: "priority".into(),
            limit: None,
        };
        let feed = Feed::new(vec![]).unwrap();
        let keys = ["2", "10", "01", "1", "é", "A", "💚"];
        let ids = keys.map(String::from).into_iter().collect();
        let rows = keys
            .iter()
            .map(|id| json!({"id":id,"priority":1}))
            .collect();
        order.apply(&feed, &ids, rows).unwrap();
        assert_eq!(
            feed.state.lock().unwrap().view.ids,
            ["01", "1", "10", "2", "A", "é", "💚"]
        );
        let before = feed.sync(None);
        assert!(
            order
                .apply(&feed, &ids, vec![json!({"id":"","priority":1})])
                .is_err()
        );
        assert_eq!(feed.sync(None).cursor, before.cursor);
    }

    #[test]
    fn cold_snapshot_uses_logical_order_after_early_move_delete_and_insert() {
        let mut order = order();
        order.limit = None;
        let feed = Feed::new(
            (1..=4)
                .map(|n| json!({"id":n.to_string(),"priority":n}))
                .collect(),
        )
        .unwrap();
        let ids = ["1", "3", "5"].map(str::to_owned).into_iter().collect();
        order
            .apply(&feed, &ids, vec![row(3, 0), row(5, 3)])
            .unwrap();
        let snapshot =
            || serde_json::from_str::<Value>(&feed.sync(None).text).unwrap()["rows"].clone();
        let mut expected = json!([
            {"id":"3","priority":0},{"id":"2","priority":2},
            {"id":"5","priority":3},{"id":"4","priority":4}
        ]);
        assert_eq!(snapshot(), expected);
        let mut edit = row(5, 3);
        edit["status"] = json!("ok");
        order
            .apply(&feed, &BTreeSet::from(["5".into()]), vec![edit])
            .unwrap();
        expected[2]["status"] = json!("ok");
        assert_eq!(snapshot(), expected);
    }

    #[test]
    fn field_edits_share_history_and_invalid_batches_are_atomic() {
        let feed = Feed::new(vec![json!({"id":"2","priority":3,"x":1})]).unwrap();
        let base = feed.sync(None);
        let ids = BTreeSet::from([2].map(|n| n.to_string()));
        let mut update = row(2, 3);
        update["status"] = Value::Null;
        order().apply(&feed, &ids, vec![update.clone()]).unwrap();
        let replay = feed.sync(Some(base.cursor));
        assert_eq!(
            serde_json::from_str::<Value>(&replay.text).unwrap()["changes"],
            json!([{"set":{"2":{"status":null}},"unset":{"2":["x"]}}])
        );
        let before = feed.sync(None);
        order().apply(&feed, &ids, vec![update]).unwrap();
        assert!(
            order()
                .apply(&feed, &ids, vec![row(2, 0), row(2, 1)])
                .is_err()
        );
        assert!(
            order()
                .apply(&feed, &ids, vec![row(2, 1), json!({"id":3})])
                .is_err()
        );
        assert_eq!(feed.sync(None).text, before.text);
    }

    #[test]
    fn refilling_with_a_cached_row_expands_the_batch_once() {
        let feed = Feed::new(vec![
            json!({"id":"1","priority":1}),
            json!({"id":"2","priority":2}),
        ])
        .unwrap();
        let mut ids = BTreeSet::from([1].map(|n| n.to_string()));
        let rows = vec![row(2, 3), row(4, 4)];
        assert!(Order::include_moved(&feed, &mut ids, &rows));
        assert_eq!(ids, BTreeSet::from([1, 2].map(|n| n.to_string())));
        assert!(!Order::include_moved(&feed, &mut ids, &rows));
    }

    #[test]
    fn id_can_be_the_sort_key() {
        let order = Order {
            kind: Some(Kind::Integer),
            column: "id".into(),
            limit: Some(2),
        };
        let feed = Feed::new(vec![]).unwrap();
        let ids = BTreeSet::from([2, 10].map(|n| n.to_string()));
        order
            .apply(&feed, &ids, vec![json!({"id":10}), json!({"id":2})])
            .unwrap();
        let edge = order.boundary(&feed, &ids).unwrap();
        assert_eq!(
            (edge.rank, edge.id, edge.affected),
            (0, "10".to_string(), 2)
        );
    }

    #[test]
    fn single_rank_moves_follow_ties_and_keep_same_position_edits_quiet_on_order() {
        let mut order = order();
        order.limit = None;
        let feed = Feed::new(
            (1..=100)
                .map(|n| json!({"id":n.to_string(),"priority":n*10}))
                .collect(),
        )
        .unwrap();
        let mut cursor = feed.sync(None).cursor;
        let ids = BTreeSet::from(["33".to_owned()]);
        for (rank, index, moved) in [
            (340, 32, false),
            (500, 48, true),
            (10, 1, true),
            (2000, 99, true),
            (-1, 0, true),
        ] {
            order.apply(&feed, &ids, vec![row(33, rank)]).unwrap();
            let delta = feed.sync(Some(cursor));
            let data: Value = serde_json::from_str(&delta.text).unwrap();
            let change = &data["changes"][0];
            assert_eq!(change["set"]["33"]["priority"], rank);
            assert_eq!(change.get("edit").is_some(), moved);
            assert!(change.get("order").is_none());
            let snapshot: Value = serde_json::from_str(&feed.sync(None).text).unwrap();
            assert_eq!(snapshot["rows"][index]["id"], "33");
            assert_eq!(snapshot["rows"][index]["priority"], rank);
            cursor = delta.cursor;
        }
    }

    #[test]
    fn move_hash_tracks_status_changes_replacements_and_membership() {
        let mut order = order();
        order.limit = None;
        let feed = Feed::new(
            (1..=128)
                .map(|n| json!({"id":n.to_string(),"priority":n}))
                .collect(),
        )
        .unwrap();
        let apply = |n: i64, rank: i64| {
            let (cursor, before) = {
                let state = feed.state.lock().unwrap();
                (state.cursor, state.view.ids.clone())
            };
            order
                .apply(&feed, &BTreeSet::from([n.to_string()]), vec![row(n, rank)])
                .unwrap();
            let delta: Value = serde_json::from_str(&feed.sync(Some(cursor)).text).unwrap();
            let state = feed.state.lock().unwrap();
            let edit = crate::sequence::sequence_edit(&before, &state.view.ids).unwrap();
            assert_eq!(delta["changes"][0]["edit"], edit);
        };
        apply(128, -1);
        order
            .apply(
                &feed,
                &BTreeSet::from(["1".into()]),
                vec![json!({"id":1,"priority":1,"status":true})],
            )
            .unwrap();
        apply(127, -2);
        order
            .apply(
                &feed,
                &BTreeSet::from(["2".into(), "200".into()]),
                vec![row(200, 200)],
            )
            .unwrap();
        apply(200, -3);
        feed.publish(
            (1..=128)
                .map(|n| json!({"id":n.to_string(),"priority":n}))
                .collect(),
        )
        .unwrap();
        apply(1, 150);
    }

    #[test]
    fn index_survives_keyed_moves_then_reload_or_swap_removal() {
        let mut order = order();
        order.limit = None;
        for reload in [true, false] {
            let mut rows: Vec<_> = (1..=200)
                .map(|id| json!({"id":id.to_string(),"priority":id}))
                .collect();
            let feed = Feed::new(rows.clone()).unwrap();
            let initial = feed.sync(None);
            order
                .apply(&feed, &BTreeSet::from(["200".into()]), vec![row(200, 0)])
                .unwrap();
            rows.rotate_right(1);
            rows[0]["priority"] = json!(0);
            let read =
                || serde_json::from_str::<Value>(&feed.sync(None).text).unwrap()["rows"].clone();
            assert_eq!(read(), json!(rows));
            if reload {
                rows[3]["status"] = json!("ready");
                feed.publish(rows.clone()).unwrap();
            } else {
                order
                    .apply(
                        &feed,
                        &BTreeSet::from(["3".into(), "201".into()]),
                        vec![row(201, 201)],
                    )
                    .unwrap();
                rows.remove(3);
                rows.push(json!({"id":"201","priority":201}));
            }
            assert_eq!(read(), json!(rows));
            rows[4]["status"] = json!("next");
            feed.publish(rows.clone()).unwrap();
            assert_eq!(read(), json!(rows));
            assert_eq!(
                serde_json::from_str::<Value>(&initial.text).unwrap()["rows"][0]["id"],
                "1"
            );
        }
    }

    #[test]
    fn bounded_cache_sorts_numeric_ties_evicts_and_refills() {
        let feed = Feed::new(vec![]).unwrap();
        let check = |ids: &[i64], rows, expected: &[&str]| {
            order()
                .apply(&feed, &ids.iter().map(ToString::to_string).collect(), rows)
                .unwrap();
            let state = feed.state.lock().unwrap();
            assert_eq!(state.view.ids, expected);
            assert_eq!(state.view.rows.len(), expected.len());
        };
        check(
            &[10, 2, 3],
            vec![row(10, 2), row(2, 2), row(3, 4)],
            &["2", "10"],
        );
        check(&[3], vec![row(3, 1)], &["3", "2"]);
        check(&[3], vec![row(10, 2)], &["2", "10"]);
        check(&[10, 2], vec![], &[]);
        assert!(PgSource::keyed("x", "SELECT 1", "priority", Some(0)).is_err());
    }

    #[test]
    fn incremental_order_matches_full_sort_with_ties_inserts_moves_and_deletes() {
        let mut order = order();
        order.limit = None;
        let feed = Feed::new(vec![]).unwrap();
        let mut expected = std::collections::BTreeMap::new();
        for step in 0..120 {
            let mut ids = BTreeSet::new();
            let mut rows = Vec::new();
            for i in 0..17 {
                let id = (step * 23 + i * 7) % 83;
                ids.insert(id.to_string());
                if (i + step) % 5 == 0 {
                    expected.remove(&id);
                } else {
                    let rank = (step * 13 + id * 3) % 11 - 5;
                    expected.insert(id, rank);
                    rows.push(row(id, rank));
                }
            }
            order.apply(&feed, &ids, rows).unwrap();
            let mut sorted = expected
                .iter()
                .map(|(&id, &rank)| (rank, id))
                .collect::<Vec<_>>();
            sorted.sort_unstable();
            let expected_ids = sorted
                .iter()
                .map(|(_, id)| id.to_string())
                .collect::<Vec<_>>();
            assert_eq!(feed.state.lock().unwrap().view.ids, expected_ids);
        }
    }
}
