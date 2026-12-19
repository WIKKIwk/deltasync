use super::{Error, PgSource};
use sqlx::PgPool;

pub(super) fn quote(name: &str) -> Result<String, Error> {
    if name.trim().is_empty() || name.len() > 63 || name.contains('\0') {
        return Err(Error::Identifier);
    }
    Ok(format!("\"{}\"", name.replace('"', "\"\"")))
}

impl PgSource {
    /// Generate PostgreSQL 14+ migration SQL. The same channel can be attached
    /// to every table contributing to the view. No row data leaves PostgreSQL.
    pub fn trigger_sql(&self, schema: &str, table: &str) -> Result<String, Error> {
        let schema = quote(schema)?;
        let table = quote(table)?;
        let channel = &self.channel;
        // Fixed length, including when channel names already use all 63 bytes.
        let suffix = crate::sequence::fingerprint(std::slice::from_ref(channel));
        // Channel characters are restricted by PgSource::new. Schema and table
        // are quoted separately; never accept a raw SQL fragment for either.
        Ok(format!(
            r#"CREATE OR REPLACE FUNCTION {schema}.deltasync_notify_v1()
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
