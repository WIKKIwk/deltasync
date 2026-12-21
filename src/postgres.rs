//! Opt-in PostgreSQL source. Pass a trusted, ordered SELECT and bind values
//! separately. Each row must expose an id (string or integer).
mod history;
mod id;
mod keyed;
mod live;
mod scalar;
mod trigger;
use crate::InvalidRow;
pub use live::{PgFeed, Status};
use serde_json::Value;
use sqlx::{Arguments, Encode, Executor, Postgres, Type, postgres::PgArguments};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("use a PostgreSQL notification channel matching [A-Za-z_][A-Za-z0-9_]{{0,62}}")]
    Channel,
    #[error("an ordered SELECT is required")]
    EmptyQuery,
    #[error("expected separate, nonempty PostgreSQL schema and table names of at most 63 bytes")]
    Identifier,
    #[error("unsupported keyed id type {0}, expected integer, uuid, text or varchar")]
    IdType(String),
    #[error("keyed projections require a nonempty id and an integer sort column (or id), got {0}")]
    Key(String),
    #[error("a keyed limit must be a positive signed 64-bit integer")]
    Limit,
    #[error("PostgreSQL listener disconnected")]
    Disconnected,
    #[error("PostgreSQL snapshot timed out")]
    Timeout,
    #[error(transparent)]
    Sql(#[from] sqlx::Error),
    #[error(transparent)]
    Row(#[from] InvalidRow),
}

type Projector = std::sync::Arc<dyn Fn(&Value) -> Value + Send + Sync>;

/// A fixed SQL projection and its notification channel. Nothing is installed
/// in the database at construction time.
#[derive(Clone)]
pub struct PgSource {
    channel: String,
    select: String,
    projector: Option<Projector>,
    order: Option<keyed::Order>,
    history_owner: Option<String>,
    args: PgArguments,
    params: Vec<sqlx::postgres::PgTypeInfo>,
}

impl PgSource {
    pub fn new(channel: &str, select: &str) -> Result<Self, Error> {
        if channel.is_empty()
            || channel.len() > 63
            || !channel
                .bytes()
                .enumerate()
                .all(|(i, b)| b == b'_' || b.is_ascii_alphabetic() || (i > 0 && b.is_ascii_digit()))
        {
            return Err(Error::Channel);
        }
        let select = select.trim();
        let select = select.strip_suffix(';').unwrap_or(select).trim();
        if select.is_empty() {
            return Err(Error::EmptyQuery);
        }
        Ok(Self {
            channel: channel.into(),
            select: select.into(),
            projector: None,
            order: None,
            history_owner: None,
            args: PgArguments::default(),
            params: Vec::new(),
        })
    }

    /// Map each normalized input row to its public representation. Keep the
    /// string ID and any order column intact. Use a deterministic row-local
    /// function: a keyed refresh runs it only for fetched rows. A general
    /// source, startup or recovery projects the complete SELECT result.
    pub fn project(mut self, f: impl Fn(&Value) -> Value + Send + Sync + 'static) -> Self {
        self.projector = Some(std::sync::Arc::new(f));
        self
    }

    fn prepare_rows(&self, rows: &mut [Value]) -> Result<(), Error> {
        if let Some(order) = &self.order {
            order.validate(rows)?;
            self.validate_history(rows)?;
        }
        normalize_ids(rows);
        if let Some(project) = &self.projector {
            for row in rows.iter_mut() {
                let projected = project(row);
                if !row["id"].is_string() || projected.get("id") != row.get("id") {
                    return Err(Error::Key("projection.id".into()));
                }
                if let Some(order) = &self.order
                    && projected.get(&order.column) != row.get(&order.column)
                {
                    return Err(Error::Key(order.column.clone()));
                }
                *row = projected;
            }
            self.validate_history(rows)?;
        }
        Ok(())
    }

    /// Bind a value to the next positional parameter ($1, $2, ...).
    pub fn bind<'q, T: Encode<'q, Postgres> + Type<Postgres> + Send + 'q>(
        mut self,
        value: T,
    ) -> Result<Self, Error> {
        if self.order.is_some() {
            self.params
                .push(value.produces().unwrap_or_else(T::type_info));
        }
        self.args.add(value).map_err(sqlx::Error::Encode)?;
        Ok(self)
    }

    /// Issue this in the writer's transaction, or use a statement trigger.
    pub async fn notify<'e>(
        &self,
        writer: impl Executor<'e, Database = Postgres>,
    ) -> Result<(), Error> {
        self.signal(writer, None).await
    }

    /// Signal several keys (or history owners) in one statement before commit.
    /// Emits the same payloads as repeated `notify_id` calls so a trigger and
    /// application writer still deduplicate within the same transaction.
    /// An empty iterator sends nothing.
    pub async fn notify_ids<'e>(
        &self,
        writer: impl Executor<'e, Database = Postgres>,
        ids: impl IntoIterator<Item = impl std::fmt::Display>,
    ) -> Result<(), Error> {
        let mut ids = ids.into_iter().map(|id| id.to_string()).peekable();
        if ids.peek().is_none() {
            return Ok(());
        }
        if self.order.is_some() {
            // Keep the tag and JSON escaping in PostgreSQL, as in signal().
            // A NULL or overlong hint selects a broad refresh for the group.
            let keys: Vec<_> = ids.map(|id| keyed_hint(Some(id))).collect();
            sqlx::query(
                "SELECT pg_catalog.pg_notify($1, CASE
                   WHEN pg_catalog.octet_length(tag || hint) < 8000 THEN tag || hint
                   ELSE tag END
                 ) FROM (SELECT 'ds2:' || pg_catalog.pg_current_xact_id()::text || ':' AS tag,
                         pg_catalog.to_json(id)::text AS hint
                         FROM pg_catalog.unnest($2::text[]) AS keys(id)) AS ds",
            )
            .bind(&self.channel)
            .bind(keys)
            .execute(writer)
            .await?;
        } else {
            let hints: Vec<_> = ids.map(|id| legacy_hint(Some(id))).collect();
            sqlx::query("SELECT pg_catalog.pg_notify($1, hint) FROM pg_catalog.unnest($2::text[]) AS ids(hint)")
                .bind(&self.channel)
                .bind(hints)
                .execute(writer)
                .await?;
        }
        Ok(())
    }

    async fn signal<'e>(
        &self,
        writer: impl Executor<'e, Database = Postgres>,
        id: Option<String>,
    ) -> Result<(), Error> {
        // Format both writers in PostgreSQL so that pg_notify folds equal
        // (channel, payload) pairs within the transaction, including integers.
        if self.order.is_some() {
            sqlx::query(
                "SELECT pg_catalog.pg_notify($1, CASE
                   WHEN pg_catalog.octet_length(tag || hint) < 8000 THEN tag || hint
                   ELSE tag END
                 ) FROM (SELECT 'ds2:' || pg_catalog.pg_current_xact_id()::text || ':' AS tag,
                         pg_catalog.to_json($2::text)::text AS hint) AS ds",
            )
            .bind(&self.channel)
            .bind(keyed_hint(id))
            .execute(writer)
            .await?;
        } else {
            sqlx::query("SELECT pg_catalog.pg_notify($1, $2)")
                .bind(&self.channel)
                .bind(legacy_hint(id))
                .execute(writer)
                .await?;
        }
        Ok(())
    }

    /// Load the view once, including the same parameter bindings used on refresh.
    pub async fn load<'e>(
        &self,
        db: impl Executor<'e, Database = Postgres>,
    ) -> Result<Vec<Value>, Error> {
        self.load_as(db, false).await
    }

    async fn load_as<'e>(
        &self,
        db: impl Executor<'e, Database = Postgres>,
        scalar: bool,
    ) -> Result<Vec<Value>, Error> {
        let sql = match &self.order {
            Some(order) => order.baseline(&self.select, scalar)?,
            None => format!("SELECT to_jsonb(ds.*) FROM (\n{}\n) AS ds", self.select),
        };
        let mut rows = if scalar {
            sqlx::query_with(&sql, self.args.clone())
                .try_map(scalar::decode)
                .fetch_all(db)
                .await?
        } else {
            sqlx::query_scalar_with::<_, Value, _>(&sql, self.args.clone())
                .fetch_all(db)
                .await?
        };
        self.prepare_rows(&mut rows)?;
        Ok(rows)
    }
}

fn keyed_hint(id: Option<String>) -> Option<String> {
    id.filter(|s| !s.contains('\0') && s.len() < 8000)
}

fn legacy_hint(id: Option<String>) -> String {
    id.map(|id| Value::String(id).to_string())
        .filter(|hint| hint.len() < 8000)
        .unwrap_or_default()
}

fn normalize_ids(rows: &mut [Value]) {
    for row in rows {
        if let Some(id) = row.get_mut("id").filter(|v| v.is_i64() || v.is_u64()) {
            *id = Value::String(id.to_string());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Feed;
    use serde_json::json;

    #[test]
    fn channel_and_parameters_are_not_interpolated() {
        for name in ["", "1queue", "x; NOTIFY y", "a.b", &"a".repeat(64)] {
            assert!(matches!(
                PgSource::new(name, "SELECT 1"),
                Err(Error::Channel)
            ));
        }
        assert!(matches!(
            PgSource::new("queue", " ; "),
            Err(Error::EmptyQuery)
        ));
        let src = PgSource::new("tenant_42", "SELECT $1::text AS id; ")
            .unwrap()
            .bind("a'bc")
            .unwrap();
        assert!(!src.select.contains("a'bc"));
        assert_eq!(src.args.len(), 1);
    }

    #[test]
    fn bigint_ids_survive_dart_and_collisions_are_rejected() {
        let mut rows = vec![json!({"id":9223372036854775807_i64}), json!({"id":"xyz"})];
        normalize_ids(&mut rows);
        assert_eq!(rows[0]["id"], "9223372036854775807");
        assert_eq!(rows[1]["id"], "xyz");
        let feed = Feed::new(rows).unwrap();
        let before = feed.sync(None);
        let mut collision = vec![json!({"id":"1"}), json!({"id":1})];
        normalize_ids(&mut collision);
        assert_eq!(feed.publish(collision), Err(InvalidRow(1)));
        assert_eq!(feed.sync(None).cursor, before.cursor);
    }
}
