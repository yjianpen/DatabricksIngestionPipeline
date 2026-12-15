//! Silver: one current row per key. Each bronze row is an upsert keyed by
//! a key column and ordered by a version column (e.g. `updated_at`).
//! Duplicates and stale versions are ignored, so replaying the log is
//! harmless. Every accepted upsert yields a `Change` with the old and new
//! row, which gold uses to retract the old value before adding the new.

use std::collections::HashMap;

use crate::{BronzeRow, Value};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Key {
    Int(i64),
    Str(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Change {
    pub key: Key,
    pub before: Option<Vec<Value>>,
    pub after: Vec<Value>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Rejected {
    /// Key is null or not an Int/Str; such rows go to quarantine.
    BadKey,
    BadVersion,
}

pub struct SilverTable {
    key_col: usize,
    version_col: usize,
    rows: HashMap<Key, (i64, Vec<Value>)>,
}

impl SilverTable {
    pub fn new(key_col: usize, version_col: usize) -> Self {
        Self {
            key_col,
            version_col,
            rows: HashMap::new(),
        }
    }

    /// Applies one bronze row. `Ok(None)` means a duplicate or stale row.
    pub fn apply(&mut self, row: &BronzeRow) -> Result<Option<Change>, Rejected> {
        let key = match &row.values[self.key_col] {
            Value::Int(i) => Key::Int(*i),
            Value::Str(s) => Key::Str(s.clone()),
            _ => return Err(Rejected::BadKey),
        };
        let Value::Int(version) = row.values[self.version_col] else {
            return Err(Rejected::BadVersion);
        };
        let before = match self.rows.get(&key) {
            Some((current, _)) if *current >= version => return Ok(None),
            Some((_, values)) => Some(values.clone()),
            None => None,
        };
        let after = row.values.clone();
        self.rows.insert(key.clone(), (version, after.clone()));
        Ok(Some(Change { key, before, after }))
    }

    pub fn get(&self, key: &Key) -> Option<&[Value]> {
        self.rows.get(key).map(|(_, values)| values.as_slice())
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Columns: order_id, updated_at, amount
    fn bronze(id: Value, version: i64, amount: f64) -> BronzeRow {
        let values = vec![id, Value::Int(version), Value::Float(amount)];
        let rescued = Default::default();
        BronzeRow {
            offset: 0,
            schema_version: 1,
            values,
            rescued,
        }
    }

    fn order(id: i64, version: i64, amount: f64) -> BronzeRow {
        bronze(Value::Int(id), version, amount)
    }

    #[test]
    fn first_row_is_an_insert() {
        let mut t = SilverTable::new(0, 1);
        let change = t.apply(&order(1, 10, 5.0)).unwrap().unwrap();
        assert_eq!((change.key, change.before), (Key::Int(1), None));
        assert_eq!(t.get(&Key::Int(1)), Some(&order(1, 10, 5.0).values[..]));
    }

    #[test]
    fn newer_version_updates_and_reports_old_row() {
        let mut t = SilverTable::new(0, 1);
        t.apply(&order(1, 10, 5.0)).unwrap();
        let change = t.apply(&order(1, 11, 7.0)).unwrap().unwrap();
        assert_eq!(change.before, Some(order(1, 10, 5.0).values));
        assert_eq!(change.after, order(1, 11, 7.0).values);
        assert_eq!(t.len(), 1);
    }

    #[test]
    fn duplicates_and_late_stale_rows_are_ignored() {
        let mut t = SilverTable::new(0, 1);
        t.apply(&order(1, 10, 5.0)).unwrap();
        assert_eq!(t.apply(&order(1, 10, 5.0)), Ok(None)); // replayed
        assert_eq!(t.apply(&order(1, 9, 1.0)), Ok(None)); // arrived late
        assert_eq!(t.get(&Key::Int(1)), Some(&order(1, 10, 5.0).values[..]));
    }

    #[test]
    fn bad_key_or_version_is_rejected() {
        let mut t = SilverTable::new(0, 1);
        assert_eq!(t.apply(&bronze(Value::Null, 1, 1.0)), Err(Rejected::BadKey));
        let mut no_version = order(1, 1, 1.0);
        no_version.values[1] = Value::Null;
        assert_eq!(t.apply(&no_version), Err(Rejected::BadVersion));
        assert!(t.is_empty());
    }
}
