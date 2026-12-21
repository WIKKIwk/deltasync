use super::Error;
use serde_json::Value;
use sqlx::{
    Column, Executor, Statement, TypeInfo,
    postgres::{PgListener, PgTypeInfo},
    types::Uuid,
};
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
    Integer,
    Text,
    Uuid,
}

impl Kind {
    // Describe the projection without sampling a row. An empty table or a
    // numeric-looking text key must never alter the selected comparison.
    pub(super) async fn detect(
        db: &mut PgListener,
        select: &str,
        params: &[PgTypeInfo],
    ) -> Result<(Self, bool), Error> {
        let sql = format!("SELECT ds.id, ds.* FROM (\n{select}\n) ds LIMIT 0");
        let stmt = db.prepare_with(&sql, params).await?;
        let ty = stmt.column(0).type_info().name();
        let kind = match ty {
            "INT2" | "INT4" | "INT8" => Self::Integer,
            "TEXT" | "VARCHAR" => Self::Text,
            "UUID" => Self::Uuid,
            other => return Err(Error::IdType(other.to_owned())),
        };
        // The leading id keeps PostgreSQL's missing/ambiguous id checks.
        let scalar = stmt.columns()[1..]
            .iter()
            .all(|c| super::scalar::supported(c.type_info()));
        Ok((kind, scalar))
    }

    pub(super) fn sql_type(self) -> &'static str {
        match self {
            Self::Integer => "bigint",
            Self::Uuid => "uuid",
            Self::Text => "text",
        }
    }

    // The SQL and Rust sides must use identical tie-breaking for text.
    pub(super) fn order_expr(self) -> &'static str {
        if self == Self::Text {
            r#"id COLLATE "C""#
        } else {
            "id"
        }
    }

    pub(super) fn normalize(self, value: &Value) -> Option<String> {
        match self {
            Self::Integer => value
                .as_i64()
                .or_else(|| value.as_str()?.parse().ok())
                .map(|n| n.to_string()),
            Self::Text => value
                .as_str()
                .filter(|id| !id.is_empty() && !id.contains('\0'))
                .map(str::to_owned),
            Self::Uuid => Uuid::parse_str(value.as_str()?)
                .ok()
                .map(|id| id.to_string()),
        }
    }

    // JSON strings distinguish keys such as "[1,2]" from key changes.
    // Unknown hints force reconciliation instead of partially applying a pair.
    pub(super) fn collect(self, payload: &str, ids: &mut BTreeSet<String>) -> bool {
        let Ok(value) = serde_json::from_str::<Value>(payload) else {
            return false;
        };
        match value {
            Value::Array(pair) if pair.len() == 2 => {
                let (Some(old), Some(new)) = (self.normalize(&pair[0]), self.normalize(&pair[1]))
                else {
                    return false;
                };
                ids.extend([old, new]);
            }
            single => {
                let Some(id) = self.normalize(&single) else {
                    return false;
                };
                ids.insert(id);
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserve_integer_hints_and_key_changes() {
        let mut ids = BTreeSet::new();
        for payload in ["1", r#""1""#, "[1, 9223372036854775807]"] {
            assert!(Kind::Integer.collect(payload, &mut ids));
        }
        assert_eq!(ids, BTreeSet::from(["1".into(), i64::MAX.to_string()]));
        for payload in ["", "oops", "[1]", "[1,2,3]"] {
            assert!(!Kind::Integer.collect(payload, &mut ids));
        }
    }

    #[test]
    fn text_keys_are_exact_and_unambiguous() {
        let mut ids = BTreeSet::new();
        for key in ["001", "1", "[1,2]", "a\"b", "💚", " ", "null"] {
            assert!(Kind::Text.collect(&serde_json::to_string(key).unwrap(), &mut ids));
            assert!(ids.contains(key));
        }
        assert!(Kind::Text.collect(r#"["old","new"]"#, &mut ids));
        assert_eq!(ids.len(), 9);
        for bad in [r#""""#, r#"["partial",null]"#, r#""\u0000""#, "42"] {
            assert!(!Kind::Text.collect(bad, &mut ids));
        }
        assert!(!ids.contains("partial"));
    }

    #[test]
    fn uuid_hints_use_the_postgres_spelling() {
        let mut ids = BTreeSet::new();
        assert!(Kind::Uuid.collect(r#""AAAAAAAA-BBBB-CCCC-DDDD-000000000001""#, &mut ids));
        assert!(ids.contains("aaaaaaaa-bbbb-cccc-dddd-000000000001"));
        assert!(!Kind::Uuid.collect(r#""bad""#, &mut ids));
    }
}
