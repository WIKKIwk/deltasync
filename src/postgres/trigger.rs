use super::{Error, PgSource};
use sqlx::PgPool;

pub(super) fn quote(name: &str) -> Result<String, Error> {
    if name.trim().is_empty() || name.len() > 63 || name.contains('\0') {
        return Err(Error::Identifier);
    }
    Ok(format!("\"{}\"", name.replace('"', "\"\"")))
}

impl PgSource {
    /// Generate PostgreSQL 14+ migration SQL. A keyed trigger sends only
    /// keys. Match the projection ID, or the owner column for history feeds.
    pub fn trigger_sql(&self, schema: &str, table: &str) -> Result<String, Error> {
        let schema = quote(schema)?;
        let table = quote(table)?;
        let channel = &self.channel;
        // Fixed length, including when channel names already use all 63 bytes.
        let suffix = crate::sequence::fingerprint(std::slice::from_ref(channel));
        // Channel characters are restricted by PgSource::new. Schema and table
        // are quoted separately; never accept a raw SQL fragment for either.
        if self.order.is_some() {
            // A trigger function can be shared only by tables with the same
            // key column. Keep the original name for ordinary keyed feeds.
            let (function, key) = match &self.history_owner {
                Some(owner) => (
                    format!(
                        "deltasync_history_{}",
                        crate::sequence::fingerprint(std::slice::from_ref(owner))
                    ),
                    quote(owner)?,
                ),
                None => ("deltasync_key_v2".to_owned(), "id".to_owned()),
            };
            // Identifier quoting alone does not escape a dollar-quote delimiter.
            let mut tag = "ds".to_owned();
            while key.contains(&format!("${tag}$")) {
                tag.push('_');
            }
            // Reuse the statement trigger name on upgrade. A leftover broad
            // notification would defeat every keyed refresh.
            return Ok(format!(
                r#"CREATE OR REPLACE FUNCTION {schema}.{function}()
RETURNS trigger LANGUAGE plpgsql AS ${tag}$
DECLARE
  tag text := 'ds2:' || pg_catalog.pg_current_xact_id()::text || ':';
  payload text;
BEGIN
  IF TG_OP = 'TRUNCATE' THEN
    payload := '';
  ELSIF TG_OP = 'DELETE' THEN
    payload := pg_catalog.to_json(OLD.{key}::text)::text;
  ELSIF TG_OP = 'INSERT' THEN
    payload := pg_catalog.to_json(NEW.{key}::text)::text;
  ELSIF OLD.{key}::text COLLATE "C" IS DISTINCT FROM NEW.{key}::text COLLATE "C" THEN
    payload := pg_catalog.json_build_array(OLD.{key}::text, NEW.{key}::text)::text;
  ELSE
    payload := pg_catalog.to_json(NEW.{key}::text)::text;
  END IF;
  -- NOTIFY must stay under 8000 bytes, including JSON escapes.
  IF pg_catalog.octet_length(tag || payload) >= 8000 THEN
    payload := '';
  END IF;
  PERFORM pg_catalog.pg_notify(TG_ARGV[0], tag || COALESCE(payload, ''));
  RETURN NULL;
END;
${tag}$;
CREATE OR REPLACE TRIGGER deltasync_{suffix}
AFTER TRUNCATE ON {schema}.{table}
FOR EACH STATEMENT EXECUTE FUNCTION {schema}.{function}('{channel}');
CREATE OR REPLACE TRIGGER deltasync_row_{suffix}
AFTER INSERT OR UPDATE OR DELETE ON {schema}.{table}
FOR EACH ROW EXECUTE FUNCTION {schema}.{function}('{channel}');"#
            ));
        }
        Ok(format!(
            r#"DROP TRIGGER IF EXISTS deltasync_row_{suffix} ON {schema}.{table};
CREATE OR REPLACE FUNCTION {schema}.deltasync_notify_v1()
RETURNS trigger LANGUAGE plpgsql AS $ds$
BEGIN
  PERFORM pg_catalog.pg_notify(TG_ARGV[0], '');
  RETURN NULL;
END;
$ds$;
CREATE OR REPLACE TRIGGER deltasync_{suffix}
AFTER INSERT OR UPDATE OR DELETE OR TRUNCATE ON {schema}.{table}
FOR EACH STATEMENT EXECUTE FUNCTION {schema}.deltasync_notify_v1('{channel}');"#
        ))
    }

    /// Explicit one-time migration. Starting a feed never runs DDL.
    pub async fn install_trigger(
        &self,
        pool: &PgPool,
        schema: &str,
        table: &str,
    ) -> Result<(), Error> {
        let ddl = self.trigger_sql(schema, table)?;
        let mut tx = pool.begin().await?;
        sqlx::raw_sql(&ddl).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn migration_quotes_each_identifier_and_separates_channels() {
        let a = PgSource::new("sales", "SELECT 1").unwrap();
        let b = PgSource::new("other", "SELECT 1").unwrap();
        let sql = a.trigger_sql("North", "a\"b").unwrap();
        assert!(sql.contains("ON \"North\".\"a\"\"b\""));
        let trigger = |sql: String| {
            sql.lines()
                .find(|l| l.starts_with("CREATE OR REPLACE TRIGGER"))
                .unwrap()
                .to_string()
        };
        assert_ne!(
            trigger(sql),
            trigger(b.trigger_sql("North", "a\"b").unwrap())
        );
        assert!(a.trigger_sql("", "t").is_err());
        assert!(a.trigger_sql("public", &"x".repeat(64)).is_err());
    }
}
