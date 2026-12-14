//! MySQL type mapping from SQLite column declarations.

use litewire_backend::Value;
use litewire_translate::types::{Affinity, CanonicalType, parse_declared};
use opensrv_mysql::ColumnType;

/// Map a runtime [`Value`] to the MySQL column type its binary encoding
/// requires.
///
/// SQLite is dynamically typed: expression columns (`SELECT 1`, `SELECT
/// a + b`) have no declared type, so `decltype` is `None` and the
/// declaration-based mapping would fall back to `VAR_STRING`. But the row
/// writer emits each value in its native form (an integer as `LONGLONG`),
/// and opensrv's binary protocol rejects a declared/actual type mismatch
/// ("tried to use 1 as MYSQL_TYPE_VAR_STRING") and drops the connection —
/// surfacing to the client as `2006 server has gone away`. For untyped
/// columns we therefore derive the wire type from the actual data.
#[must_use]
pub fn mysql_type_for_value(value: &Value) -> ColumnType {
    match value {
        Value::Null => ColumnType::MYSQL_TYPE_VAR_STRING,
        Value::Integer(_) => ColumnType::MYSQL_TYPE_LONGLONG,
        Value::Float(_) => ColumnType::MYSQL_TYPE_DOUBLE,
        Value::Text(_) => ColumnType::MYSQL_TYPE_VAR_STRING,
        Value::Blob(_) => ColumnType::MYSQL_TYPE_BLOB,
    }
}

/// Map a SQLite column's stored declared type to the MySQL result-set column
/// type, driven by the type-fidelity resolver.
///
/// `decltype` is the stored schema type as `column_decltype` / `PRAGMA
/// table_info` report it — which, under type fidelity, is the faithful declared
/// type, either verbatim (`char(36)`, `varchar(255)`) or behind an affinity
/// anchor (`BLOB binary(16)`, `REAL decimal(10,2)`, `TEXT datetime`). The
/// anchor is what keeps the SQLite storage affinity unchanged, and that
/// affinity governs how [`write_result_set`](crate::handler) encodes each
/// value on the wire: an integer as `LONGLONG`, a float as `DOUBLE`, a blob as
/// bytes, text as a length-encoded string. opensrv's binary (prepared) protocol
/// rejects a declared/actual type mismatch and drops the connection, so the
/// column type **must** match the value encoding the affinity produces.
///
/// Affinity is therefore the wire-safety floor; the resolver's
/// [`CanonicalType`] only refines *within* it — promoting a text/blob column to
/// the faithful string-family type (`JSON`, a blob type) that the binary
/// protocol accepts for a `&[u8]`/`str` payload. Integer and real columns have
/// exactly one safe wire type each (`LONGLONG` / `DOUBLE`).
///
/// Column length and decimals are not set: opensrv's [`Column`] carries only a
/// name, a type and flags, with no field for `column_length` / `decimals`, so
/// there is nowhere to put them. The faithful lengths/precision are served
/// through the catalog path (`information_schema.columns`, `SHOW FULL COLUMNS`,
/// `SHOW CREATE TABLE`) instead, which is what ORMs reflect from.
///
/// [`Column`]: opensrv_mysql::Column
#[must_use]
pub fn sqlite_to_mysql_column_type(decltype: Option<&str>) -> ColumnType {
    let Some(dt) = decltype else {
        return ColumnType::MYSQL_TYPE_VAR_STRING;
    };

    match Affinity::of(dt) {
        // An integer value is written as `i64`; opensrv only accepts it against
        // `LONGLONG`. A real value is written as `f64`; only `DOUBLE`.
        Affinity::Integer => ColumnType::MYSQL_TYPE_LONGLONG,
        Affinity::Real => ColumnType::MYSQL_TYPE_DOUBLE,
        // Text / blob / numeric columns carry their value as a length-encoded
        // string or blob. Refine to the faithful string-family type the binary
        // protocol accepts for that payload; everything else stays VAR_STRING.
        Affinity::Text | Affinity::Blob | Affinity::Numeric => match parse_declared(dt) {
            CanonicalType::Json => ColumnType::MYSQL_TYPE_JSON,
            CanonicalType::Binary { .. }
            | CanonicalType::Varbinary { .. }
            | CanonicalType::Blob { .. } => ColumnType::MYSQL_TYPE_BLOB,
            _ => ColumnType::MYSQL_TYPE_VAR_STRING,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn type_mapping_integer() {
        assert_eq!(
            sqlite_to_mysql_column_type(Some("INTEGER")),
            ColumnType::MYSQL_TYPE_LONGLONG
        );
    }

    #[test]
    fn type_mapping_int_substring() {
        // "BIGINT", "TINYINT", etc. all contain "INT"
        assert_eq!(
            sqlite_to_mysql_column_type(Some("BIGINT")),
            ColumnType::MYSQL_TYPE_LONGLONG
        );
        assert_eq!(
            sqlite_to_mysql_column_type(Some("TINYINT")),
            ColumnType::MYSQL_TYPE_LONGLONG
        );
    }

    #[test]
    fn type_mapping_real() {
        assert_eq!(
            sqlite_to_mysql_column_type(Some("REAL")),
            ColumnType::MYSQL_TYPE_DOUBLE
        );
    }

    #[test]
    fn type_mapping_float() {
        assert_eq!(
            sqlite_to_mysql_column_type(Some("FLOAT")),
            ColumnType::MYSQL_TYPE_DOUBLE
        );
    }

    #[test]
    fn type_mapping_double() {
        assert_eq!(
            sqlite_to_mysql_column_type(Some("DOUBLE")),
            ColumnType::MYSQL_TYPE_DOUBLE
        );
    }

    #[test]
    fn type_mapping_text() {
        assert_eq!(
            sqlite_to_mysql_column_type(Some("TEXT")),
            ColumnType::MYSQL_TYPE_VAR_STRING
        );
    }

    #[test]
    fn type_mapping_varchar() {
        assert_eq!(
            sqlite_to_mysql_column_type(Some("VARCHAR(255)")),
            ColumnType::MYSQL_TYPE_VAR_STRING
        );
    }

    #[test]
    fn type_mapping_char() {
        assert_eq!(
            sqlite_to_mysql_column_type(Some("CHAR(10)")),
            ColumnType::MYSQL_TYPE_VAR_STRING
        );
    }

    #[test]
    fn type_mapping_blob() {
        assert_eq!(
            sqlite_to_mysql_column_type(Some("BLOB")),
            ColumnType::MYSQL_TYPE_BLOB
        );
    }

    #[test]
    fn type_mapping_bytea() {
        assert_eq!(
            sqlite_to_mysql_column_type(Some("BYTEA")),
            ColumnType::MYSQL_TYPE_BLOB
        );
    }

    #[test]
    fn type_mapping_none_defaults_to_string() {
        assert_eq!(
            sqlite_to_mysql_column_type(None),
            ColumnType::MYSQL_TYPE_VAR_STRING
        );
    }

    #[test]
    fn type_mapping_unknown_defaults_to_string() {
        assert_eq!(
            sqlite_to_mysql_column_type(Some("UNKNOWN_TYPE")),
            ColumnType::MYSQL_TYPE_VAR_STRING
        );
    }

    #[test]
    fn type_mapping_case_insensitive() {
        // The function uppercases, so lowercase should work too.
        assert_eq!(
            sqlite_to_mysql_column_type(Some("integer")),
            ColumnType::MYSQL_TYPE_LONGLONG
        );
        assert_eq!(
            sqlite_to_mysql_column_type(Some("real")),
            ColumnType::MYSQL_TYPE_DOUBLE
        );
        assert_eq!(
            sqlite_to_mysql_column_type(Some("text")),
            ColumnType::MYSQL_TYPE_VAR_STRING
        );
        assert_eq!(
            sqlite_to_mysql_column_type(Some("blob")),
            ColumnType::MYSQL_TYPE_BLOB
        );
    }

    // ── Edge case tests ────────────────────────────────────────────────────

    #[test]
    fn type_mapping_empty_string() {
        // An empty string has no keyword matches, falls through to default.
        assert_eq!(
            sqlite_to_mysql_column_type(Some("")),
            ColumnType::MYSQL_TYPE_VAR_STRING
        );
    }

    #[test]
    fn type_mapping_whitespace_only() {
        // Whitespace-only string does not contain any type keywords.
        assert_eq!(
            sqlite_to_mysql_column_type(Some("   ")),
            ColumnType::MYSQL_TYPE_VAR_STRING
        );
    }

    #[test]
    fn type_mapping_integer_with_extra_whitespace() {
        // uppercased "  INTEGER  " still contains "INT".
        assert_eq!(
            sqlite_to_mysql_column_type(Some("  INTEGER  ")),
            ColumnType::MYSQL_TYPE_LONGLONG
        );
    }

    #[test]
    fn type_mapping_text_with_extra_whitespace() {
        assert_eq!(
            sqlite_to_mysql_column_type(Some("  TEXT  ")),
            ColumnType::MYSQL_TYPE_VAR_STRING
        );
    }

    #[test]
    fn type_mapping_blob_with_extra_whitespace() {
        assert_eq!(
            sqlite_to_mysql_column_type(Some("  BLOB  ")),
            ColumnType::MYSQL_TYPE_BLOB
        );
    }

    #[test]
    fn type_mapping_real_with_extra_whitespace() {
        assert_eq!(
            sqlite_to_mysql_column_type(Some("  REAL  ")),
            ColumnType::MYSQL_TYPE_DOUBLE
        );
    }

    #[test]
    fn type_mapping_clob() {
        assert_eq!(
            sqlite_to_mysql_column_type(Some("CLOB")),
            ColumnType::MYSQL_TYPE_VAR_STRING
        );
    }

    #[test]
    fn type_mapping_mediumint() {
        // "MEDIUMINT" contains "INT"
        assert_eq!(
            sqlite_to_mysql_column_type(Some("MEDIUMINT")),
            ColumnType::MYSQL_TYPE_LONGLONG
        );
    }

    #[test]
    fn type_mapping_smallint() {
        assert_eq!(
            sqlite_to_mysql_column_type(Some("SMALLINT")),
            ColumnType::MYSQL_TYPE_LONGLONG
        );
    }

    #[test]
    fn type_mapping_tinyblob() {
        // "TINYBLOB" contains "BLOB"
        assert_eq!(
            sqlite_to_mysql_column_type(Some("TINYBLOB")),
            ColumnType::MYSQL_TYPE_BLOB
        );
    }

    #[test]
    fn type_mapping_mediumblob() {
        assert_eq!(
            sqlite_to_mysql_column_type(Some("MEDIUMBLOB")),
            ColumnType::MYSQL_TYPE_BLOB
        );
    }

    #[test]
    fn type_mapping_longblob() {
        assert_eq!(
            sqlite_to_mysql_column_type(Some("LONGBLOB")),
            ColumnType::MYSQL_TYPE_BLOB
        );
    }

    #[test]
    fn type_mapping_mixed_case_varchar() {
        assert_eq!(
            sqlite_to_mysql_column_type(Some("VarChar(100)")),
            ColumnType::MYSQL_TYPE_VAR_STRING
        );
    }

    #[test]
    fn type_mapping_nchar() {
        // "NCHAR" contains "CHAR"
        assert_eq!(
            sqlite_to_mysql_column_type(Some("NCHAR(10)")),
            ColumnType::MYSQL_TYPE_VAR_STRING
        );
    }

    #[test]
    fn type_mapping_nvarchar() {
        // "NVARCHAR" contains "VARCHAR"
        assert_eq!(
            sqlite_to_mysql_column_type(Some("NVARCHAR(255)")),
            ColumnType::MYSQL_TYPE_VAR_STRING
        );
    }

    #[test]
    fn type_mapping_numeric_falls_to_default() {
        // "NUMERIC" does not contain INT, REAL, FLOAT, DOUBLE, BLOB, TEXT,
        // CHAR, CLOB, or VARCHAR -- falls to default.
        assert_eq!(
            sqlite_to_mysql_column_type(Some("NUMERIC")),
            ColumnType::MYSQL_TYPE_VAR_STRING
        );
    }

    #[test]
    fn type_mapping_boolean_falls_to_default() {
        assert_eq!(
            sqlite_to_mysql_column_type(Some("BOOLEAN")),
            ColumnType::MYSQL_TYPE_VAR_STRING
        );
    }

    #[test]
    fn type_mapping_bytea_case_insensitive() {
        // "bytea" uppercases to "BYTEA" which is checked with ==
        assert_eq!(
            sqlite_to_mysql_column_type(Some("bytea")),
            ColumnType::MYSQL_TYPE_BLOB
        );
    }

    #[test]
    fn type_mapping_int_priority_over_later_checks() {
        // "INT" is checked first, so "MEDIUMINT UNSIGNED" still hits INT.
        assert_eq!(
            sqlite_to_mysql_column_type(Some("MEDIUMINT UNSIGNED")),
            ColumnType::MYSQL_TYPE_LONGLONG
        );
    }

    // ── Type-fidelity: the stored (anchored) forms must stay wire-safe ──────
    //
    // The resolver sees the declared type, but the result column type must
    // match the SQLite storage affinity (how the row writer encodes the value)
    // or opensrv's binary protocol drops the connection.

    #[test]
    fn fidelity_char36_is_string() {
        // `char(36)` (CakePHP UUID PK): Text affinity, text value → string.
        assert_eq!(
            sqlite_to_mysql_column_type(Some("char(36)")),
            ColumnType::MYSQL_TYPE_VAR_STRING
        );
    }

    #[test]
    fn fidelity_binary16_anchored_blob() {
        // `binary(16)` is stored as `BLOB binary(16)` to keep Blob affinity;
        // the value is a blob → BLOB on the wire.
        assert_eq!(
            sqlite_to_mysql_column_type(Some("BLOB binary(16)")),
            ColumnType::MYSQL_TYPE_BLOB
        );
    }

    #[test]
    fn fidelity_decimal_anchored_real_is_double() {
        // `decimal(10,2)` is anchored to REAL (core limitation), so the value
        // comes back as a float → it MUST be DOUBLE, never NEWDECIMAL (opensrv
        // would reject an `f64` written against NEWDECIMAL and drop the conn).
        assert_eq!(
            sqlite_to_mysql_column_type(Some("REAL decimal(10,2)")),
            ColumnType::MYSQL_TYPE_DOUBLE
        );
    }

    #[test]
    fn fidelity_datetime_anchored_text_is_string() {
        // `datetime` is stored as `TEXT datetime`; the value is a text string,
        // so it must be a string type, NOT MYSQL_TYPE_DATETIME (a text value
        // written against DATETIME is rejected by the binary protocol).
        assert_eq!(
            sqlite_to_mysql_column_type(Some("TEXT datetime")),
            ColumnType::MYSQL_TYPE_VAR_STRING
        );
    }

    #[test]
    fn fidelity_json_is_json() {
        // `json` (Numeric affinity, text value): refined to JSON, which the
        // binary protocol accepts for a string payload.
        assert_eq!(
            sqlite_to_mysql_column_type(Some("json")),
            ColumnType::MYSQL_TYPE_JSON
        );
    }

    #[test]
    fn fidelity_tinyint1_is_longlong() {
        // `tinyint(1)` keeps Integer affinity; the value is an integer.
        assert_eq!(
            sqlite_to_mysql_column_type(Some("tinyint(1)")),
            ColumnType::MYSQL_TYPE_LONGLONG
        );
    }
}
