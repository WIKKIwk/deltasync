//! Each cached row represents one owner's complete ordered history. Reuse
//! the keyed feed's scope, transaction grouping, retention and gap recovery.
use super::{Error, PgSource, trigger::quote};
use serde_json::Value;
use std::collections::BTreeSet;

impl PgSource {
    /// Group a trusted, row-local SELECT of events by a non-null owner key.
    /// Each event needs a unique `id` within its group. Events sort by the
    /// supplied column, then by their native id. The trigger watches the same
    /// owner column on the base table. Manual writers signal owner IDs.
    pub fn history(
        channel: &str,
        select: &str,
        owner: &str,
        sequence: &str,
    ) -> Result<Self, Error> {
        if owner == "id" {
            return Err(Error::Key(owner.into()));
        }
        let mut source = Self::keyed(channel, select, "id", None)?;
        let key = quote(owner)?;
        let rank = quote(sequence)?;
        // Keep the group key native and unmodified so PostgreSQL can push
        // the keyed ANY predicate below aggregation and use its index.
        let field = owner.replace('\\', "\\\\").replace('\'', "''");
        source.select = format!(
            "SELECT e.{key} AS id,
                    pg_catalog.jsonb_agg(pg_catalog.to_jsonb(e) ||
                        pg_catalog.jsonb_build_object('id', e.id::text, E'{field}', e.{key}::text)
                        ORDER BY e.{rank}, e.id) AS history
             FROM (\n{}\n) AS e GROUP BY e.{key}",
            source.select
        );
        source.history_owner = Some(owner.into());
        Ok(source)
    }

    pub(super) fn validate_history(&self, rows: &[Value]) -> Result<(), Error> {
        if self.history_owner.is_some() {
            for group in rows {
                let mut ids = BTreeSet::new();
                let events = group["history"]
                    .as_array()
                    .ok_or_else(|| Error::Key("history".into()))?;
                for event in events {
                    if !event["id"]
                        .as_str()
                        .is_some_and(|id| !id.is_empty() && ids.insert(id))
                    {
                        return Err(Error::Key("history.id".into()));
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn owner_and_event_ids_are_separate_and_unique_per_owner() {
        assert!(PgSource::history("h", "SELECT 1", "id", "time").is_err());
        assert!(PgSource::history("h", "SELECT 1", "owner", "").is_err());
        let source = PgSource::history("h", "SELECT 1", "owner", "time").unwrap();
        let group = json!({"history":[{"id":"1"},{"id":"01"}]});
        source.validate_history(&[group.clone(), group]).unwrap();
        for events in [
            json!([{"id":"a"},{"id":"a"}]),
            json!([{"id":null}]),
            json!([{"id":""}]),
        ] {
            assert!(
                source
                    .validate_history(&[json!({"history":events})])
                    .is_err()
            );
        }
    }
}
