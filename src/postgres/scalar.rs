//! Decode simple keyed baselines directly from PostgreSQL binary columns.
//! Keep JSONB for projections with any type requiring PostgreSQL conversion.
use serde_json::{Map, Value};
use sqlx::{
    Column, Row, TypeInfo,
    postgres::{PgRow, PgTypeInfo, PgTypeKind},
    types::Uuid,
};

pub(super) fn supported(ty: &PgTypeInfo) -> bool {
    matches!(ty.kind(), PgTypeKind::Simple)
        && matches!(
            ty.name(),
            "BOOL" | "INT2" | "INT4" | "INT8" | "TEXT" | "VARCHAR" | "UUID"
        )
}

pub(super) fn decode(row: PgRow) -> Result<Value, sqlx::Error> {
    let mut fields = Map::new();
    for (i, column) in row.columns().iter().enumerate() {
        // Use the actual result metadata, including the column names. A
        // schema change after description must never mislabel a field.
        let value = match column.type_info().name() {
            "BOOL" => Value::from(row.try_get::<Option<bool>, _>(i)?),
            "INT2" => Value::from(row.try_get::<Option<i16>, _>(i)?),
            "INT4" => Value::from(row.try_get::<Option<i32>, _>(i)?),
            "INT8" => Value::from(row.try_get::<Option<i64>, _>(i)?),
            "TEXT" | "VARCHAR" => Value::from(row.try_get::<Option<String>, _>(i)?),
            "UUID" => Value::from(row.try_get::<Option<Uuid>, _>(i)?.map(|v| v.to_string())),
            _ => {
                return Err(sqlx::Error::Protocol(
                    "projection changed during startup".into(),
                ));
            }
        };
        fields.insert(column.name().into(), value);
    }
    Ok(Value::Object(fields))
}
