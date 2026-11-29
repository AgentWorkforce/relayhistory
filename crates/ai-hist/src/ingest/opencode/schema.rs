//! Native OpenCode schema inspection shared by its SQLite loaders.
use super::*;

/// Whether `columns` holds every one of `names`: the columns a loader reads.
pub(crate) fn has_columns(columns: &BTreeSet<String>, names: &[&str]) -> bool {
    names.iter().all(|name| columns.contains(*name))
}

pub(crate) use crate::discover::sqlite_snapshot::table_columns;

pub(crate) fn optional_column<'a>(columns: &BTreeSet<String>, name: &'a str) -> &'a str {
    if columns.contains(name) {
        name
    } else {
        "NULL"
    }
}
