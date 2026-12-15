//! Fused medallion pipeline. Bronze fits a row to the table schema and
//! never drops data: unknown fields and mistyped values go to `rescued`
//! (Databricks' `_rescued_data` column) instead of failing.

pub mod silver;

use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnType {
    Bool,
    Int,
    Float,
    Str,
}

pub type Row = BTreeMap<String, Value>;

#[derive(Debug, Clone)]
pub struct Schema {
    pub version: u32,
    pub columns: Vec<(String, ColumnType)>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BronzeRow {
    pub offset: u64, // WAL offset of the source record, for lineage and replay
    pub schema_version: u32,
    pub values: Vec<Value>, // one per schema column, in schema order
    /// Unknown fields and values that did not fit their column's type.
    pub rescued: Row,
}

impl Value {
    /// Returns the value as `ty`, allowing only lossless widening.
    fn coerce(self, ty: ColumnType) -> Result<Value, Value> {
        match (self, ty) {
            (Value::Null, _) => Ok(Value::Null),
            (v @ Value::Bool(_), ColumnType::Bool)
            | (v @ Value::Int(_), ColumnType::Int)
            | (v @ Value::Float(_), ColumnType::Float)
            | (v @ Value::Str(_), ColumnType::Str) => Ok(v),
            (Value::Int(i), ColumnType::Float) if i.unsigned_abs() <= 1 << 53 => {
                Ok(Value::Float(i as f64))
            }
            (v, _) => Err(v),
        }
    }
}

pub fn to_bronze(offset: u64, mut row: Row, schema: &Schema) -> BronzeRow {
    let mut rescued = Row::new();
    let values = schema
        .columns
        .iter()
        .map(|(name, ty)| match row.remove(name).map(|v| v.coerce(*ty)) {
            None => Value::Null,
            Some(Ok(v)) => v,
            Some(Err(v)) => {
                rescued.insert(name.clone(), v);
                Value::Null
            }
        })
        .collect();
    rescued.extend(row); // whatever is left is unknown to the schema
    let schema_version = schema.version;
    BronzeRow {
        offset,
        schema_version,
        values,
        rescued,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema() -> Schema {
        let cols = [("amount", ColumnType::Float), ("id", ColumnType::Int)];
        let columns = cols.iter().map(|(n, t)| (n.to_string(), *t)).collect();
        Schema {
            version: 3,
            columns,
        }
    }

    fn row(fields: &[(&str, Value)]) -> Row {
        fields
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    #[test]
    fn matching_row_fills_columns_in_schema_order() {
        let r = row(&[("id", Value::Int(7)), ("amount", Value::Float(9.5))]);
        let b = to_bronze(42, r, &schema());
        assert_eq!(b.values, [Value::Float(9.5), Value::Int(7)]);
        assert!(b.rescued.is_empty());
        assert_eq!((b.offset, b.schema_version), (42, 3));
    }

    #[test]
    fn missing_and_null_fields_become_null() {
        let b = to_bronze(0, row(&[("id", Value::Null)]), &schema());
        assert_eq!(b.values, [Value::Null, Value::Null]);
        assert!(b.rescued.is_empty());
    }

    #[test]
    fn unknown_field_is_rescued() {
        let r = row(&[("id", Value::Int(1)), ("coupon", Value::Str("X".into()))]);
        let b = to_bronze(0, r, &schema());
        assert_eq!(b.rescued, row(&[("coupon", Value::Str("X".into()))]));
    }

    #[test]
    fn wrong_type_is_rescued_not_dropped() {
        let b = to_bronze(0, row(&[("id", Value::Str("seven".into()))]), &schema());
        assert_eq!(b.values[1], Value::Null);
        assert_eq!(b.rescued, row(&[("id", Value::Str("seven".into()))]));
    }

    #[test]
    fn int_widens_to_float_only_when_exact() {
        let b = to_bronze(0, row(&[("amount", Value::Int(5))]), &schema());
        assert_eq!(b.values[0], Value::Float(5.0));
        let b = to_bronze(0, row(&[("amount", Value::Int(i64::MAX))]), &schema());
        assert_eq!(b.rescued, row(&[("amount", Value::Int(i64::MAX))]));
    }
}
