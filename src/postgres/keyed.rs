//! A keyed projection has one row per signed integer id and a stable integer
//! sort key. Only this listener writes its feed, including during recovery.
use super::{Error, PgSource, normalize_ids, trigger::quote};
use crate::{Feed, View};
use serde_json::{Value, json, value::to_raw_value};
use sqlx::{Arguments, Executor, Postgres};
use std::collections::BTreeSet;

#[derive(Clone)]
pub(super) struct Order {
    column: String,
    limit: Option<usize>,
}

struct Boundary {
    rank: i64,
    id: i64,
    affected: i64,
}

impl PgSource {
    /// Supply a row-local SELECT *without* ordering, LIMIT or OFFSET. The
    /// source owns ascending (rank, id) order and optional top-N membership.
    /// Both output columns must be non-null PostgreSQL integers.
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
        id: i64,
    ) -> Result<(), Error> {
        self.signal(writer, &id.to_string()).await
    }
}

impl Order {
    pub(super) fn baseline(&self, select: &str) -> Result<String, Error> {
        let rank = quote(&self.column)?;
        let limit = self
            .limit
            .map(|n| format!(" LIMIT {n}"))
            .unwrap_or_default();
        Ok(format!(
            "SELECT to_jsonb(ds.*) FROM (\n{select}\n) AS ds ORDER BY ds.{rank}, ds.id{limit}"
        ))
    }

    pub(super) fn validate(&self, rows: &[Value]) -> Result<(), Error> {
        for row in rows {
            if !row["id"].is_i64() || !row[&self.column].is_i64() {
                return Err(Error::Key(self.column.clone()));
            }
        }
        Ok(())
    }

    // IDs in the cache are normalized to strings, including when id itself
    // is the sort column. Both values were validated before normalization.
    fn sort_key(&self, row: &Value) -> (i64, i64) {
        let id = row["id"].as_str().unwrap().parse::<i64>().unwrap();
        let rank = if self.column == "id" {
            id
        } else {
            row[&self.column].as_i64().unwrap()
        };
        (rank, id)
    }

    fn boundary(&self, feed: &Feed, ids: &BTreeSet<i64>) -> Option<Boundary> {
        let limit = self.limit?;
        let state = feed.state.lock().unwrap();
        let view = &state.view;
        if view.ids.len() < limit {
            return None;
        }
        let last = view.ids.last()?;
        let (rank, id) = self.sort_key(&view.rows[last]);
        Some(Boundary {
            rank,
            id,
            affected: ids
                .iter()
                .filter(|id| view.rows.contains_key(&id.to_string()))
                .count() as i64,
        })
    }

    pub(super) async fn refresh(
        &self,
        source: &PgSource,
        db: &mut sqlx::postgres::PgListener,
        feed: &Feed,
        ids: &mut BTreeSet<i64>,
    ) -> Result<(), Error> {
        loop {
            let edge = self.boundary(feed, ids);
            let rows = self.fetch(source, &mut *db, edge, ids).await?;
            if self.limit.is_some() && Self::include_moved(feed, ids, &rows) {
                continue;
            }
            return self.apply(feed, ids, rows);
        }
    }

    // A later commit may already have moved a cached row beyond the boundary
    // while its notification is still queued. Count it as touched and retry
    // before publishing. Each retry adds at least one previously cached ID.
    fn include_moved(feed: &Feed, ids: &mut BTreeSet<i64>, rows: &[Value]) -> bool {
        let mut candidates = rows
            .iter()
            .filter_map(|row| row["id"].as_i64())
            .filter(|id| !ids.contains(id))
            .peekable();
        if candidates.peek().is_none() {
            return false;
        }
        let state = feed.state.lock().unwrap();
        let moved: Vec<_> = candidates
            .filter(|id| state.view.rows.contains_key(&id.to_string()))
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
        ids: &BTreeSet<i64>,
    ) -> Result<Vec<Value>, Error> {
        let mut args = source.args.clone();
        args.add(ids.iter().copied().collect::<Vec<_>>())
            .map_err(sqlx::Error::Encode)?;
        let n = args.len();
        let select = &source.select;
        let sql = if let Some(edge) = edge {
            let rank = quote(&self.column)?;
            for value in [edge.rank, edge.id, edge.affected] {
                args.add(value).map_err(sqlx::Error::Encode)?;
            }
            let boundary = format!("(${}, ${})", n + 1, n + 2);
            let count = n + 3;
            // Limit *keys* before projecting. PostgreSQL can otherwise
            // evaluate expensive fields for every candidate before sorting.
            format!(
                r#"WITH ds_rows AS NOT MATERIALIZED (
{select}
), ds_changed AS MATERIALIZED (
  SELECT * FROM ds_rows WHERE id = ANY(${n}) AND ({rank}, id) <= {boundary}
)
SELECT to_jsonb(d.*) FROM ds_changed d
UNION ALL
SELECT to_jsonb(d.*) FROM ds_rows d
WHERE ${count} > (SELECT count(*) FROM ds_changed)
  AND d.id = ANY(ARRAY(
    SELECT id FROM ds_rows WHERE ({rank}, id) > {boundary}
    ORDER BY {rank}, id LIMIT (SELECT GREATEST(0, ${count} - count(*)) FROM ds_changed)
  ))"#
            )
        } else {
            format!("SELECT to_jsonb(d.*) FROM (\n{select}\n) d WHERE d.id = ANY(${n})")
        };
        let rows = sqlx::query_scalar_with::<_, Value, _>(&sql, args)
            .fetch_all(db)
            .await?;
        Ok(rows)
    }

    fn apply(&self, feed: &Feed, ids: &BTreeSet<i64>, mut rows: Vec<Value>) -> Result<(), Error> {
        self.validate(&rows)?;
        normalize_ids(&mut rows);
        let mut patch = View::build(rows)?;
        let mut state = feed.state.lock().unwrap();
        let view = &mut state.view;
        let mut change = json!({});
        let mut removed: BTreeSet<_> = ids
            .iter()
            .map(ToString::to_string)
            .filter(|id| view.rows.contains_key(id) && !patch.rows.contains_key(id))
            .collect();

        // Ordinary field edits never walk or clone the unaffected cache.
        let rank = &self.column;
        if !removed.is_empty()
            || patch
                .rows
                .iter()
                .any(|(id, row)| view.rows.get(id).is_none_or(|old| old[rank] != row[rank]))
        {
            let mut order: Vec<_> = view
                .ids
                .iter()
                .filter(|id| !removed.contains(*id) && !patch.rows.contains_key(*id))
                .cloned()
                .collect();
            order.append(&mut patch.ids);
            order.sort_by_cached_key(|id| {
                let row = patch.rows.get(id).unwrap_or_else(|| &view.rows[id]);
                self.sort_key(row)
            });
            if let Some(limit) = self.limit {
                for id in order.drain(limit.min(order.len())..) {
                    patch.rows.remove(&id);
                    if view.rows.contains_key(&id) {
                        removed.insert(id);
                    }
                }
            }
            view.order_change(&mut change, &order);
            view.ids = order;
        }
        if !removed.is_empty() {
            change["remove"] = json!(removed);
            for id in removed {
                view.rows.remove(&id);
            }
        }
        for (id, row) in patch.rows {
            view.row_change(&mut change, &id, &row);
            view.rows.insert(id, row);
        }
        if change != json!({}) {
            feed.record(&mut state, to_raw_value(&change).unwrap());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn row(id: i64, rank: i64) -> Value {
        json!({"id":id,"priority":rank})
    }
    fn order() -> Order {
        Order {
            column: "priority".into(),
            limit: Some(2),
        }
    }
    #[test]
    fn field_edits_share_history_and_invalid_batches_are_atomic() {
        let feed = Feed::new(vec![json!({"id":"2","priority":3,"x":1})]).unwrap();
        let base = feed.sync(None);
        let ids = BTreeSet::from([2]);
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
        let mut ids = BTreeSet::from([1]);
        let rows = vec![row(2, 3), row(4, 4)];
        assert!(Order::include_moved(&feed, &mut ids, &rows));
        assert_eq!(ids, BTreeSet::from([1, 2]));
        assert!(!Order::include_moved(&feed, &mut ids, &rows));
    }

    #[test]
    fn id_can_be_the_sort_key() {
        let order = Order {
            column: "id".into(),
            limit: Some(2),
        };
        let feed = Feed::new(vec![]).unwrap();
        let ids = BTreeSet::from([2, 10]);
        order
            .apply(&feed, &ids, vec![json!({"id":10}), json!({"id":2})])
            .unwrap();
        let edge = order.boundary(&feed, &ids).unwrap();
        assert_eq!((edge.rank, edge.id, edge.affected), (10, 10, 2));
    }

    #[test]
    fn bounded_cache_sorts_numeric_ties_evicts_and_refills() {
        let feed = Feed::new(vec![]).unwrap();
        let check = |ids: &[i64], rows, expected: &[&str]| {
            order()
                .apply(&feed, &ids.iter().copied().collect(), rows)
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
}
