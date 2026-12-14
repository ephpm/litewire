//! PostgreSQL-specific SQL rewrites.

use std::ops::ControlFlow;

use sqlparser::ast::{DataType, Query, Statement, VisitMut, VisitorMut};

use crate::TranslateError;

/// Apply PostgreSQL-specific rewrites to a statement in-place.
pub fn rewrite_statement(stmt: &mut Statement) -> Result<(), TranslateError> {
    if let Statement::CreateTable(create) = stmt {
        for col in &mut create.columns {
            col.data_type = rewrite_data_type(&col.data_type);
        }
    }
    // Drop locking-read clauses (`FOR UPDATE`, `FOR SHARE`, ...). SQLite has no
    // row-level locking, so Turso rejects the `FOR` keyword. The MySQL path
    // already clears these (see `mysql::QueryShape`); this closes the same gap
    // on the PostgreSQL side. The rows are returned; the lock is not enforced.
    let _ = VisitMut::visit(stmt, &mut StripLocks);
    Ok(())
}

/// Clears every query's locking-read clause (`query.locks`), nested queries
/// included.
struct StripLocks;

impl VisitorMut for StripLocks {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        query.locks.clear();
        ControlFlow::Continue(())
    }
}

/// Map a PostgreSQL type for storage: preserve the declared type under the
/// faithful capture policy (default), else collapse to the SQLite affinity.
fn rewrite_data_type(dt: &DataType) -> DataType {
    let collapsed = collapse_data_type(dt);
    if crate::types::faithful_capture()
        && let Some(text) = faithful_pg(dt)
    {
        let today = crate::types::Affinity::of_data_type(&collapsed);
        return crate::types::raw_type(&crate::types::anchored(&text, today));
    }
    collapsed
}

/// The faithful PostgreSQL declared-type text for preserved types, or `None`
/// for types that still collapse (integers, floats, serials). Integer widths
/// collapse so an integer PK stays a SQLite rowid alias.
#[must_use]
fn faithful_pg(dt: &DataType) -> Option<String> {
    use sqlparser::ast::CharacterLength;

    fn char_len(name: &str, len: Option<&CharacterLength>) -> String {
        match len {
            Some(CharacterLength::IntegerLength { length, .. }) => format!("{name}({length})"),
            _ => name.to_string(),
        }
    }

    let text = match dt {
        DataType::Char(len) | DataType::Character(len) => char_len("character", len.as_ref()),
        DataType::Varchar(len)
        | DataType::CharacterVarying(len)
        | DataType::CharVarying(len)
        | DataType::Nvarchar(len) => char_len("character varying", len.as_ref()),
        DataType::Uuid => "uuid".to_string(),
        DataType::Numeric(info) | DataType::Decimal(info) | DataType::Dec(info) => {
            format!("numeric{info}")
        }
        DataType::Bytea => "bytea".to_string(),
        DataType::Boolean => "boolean".to_string(),
        DataType::Date => "date".to_string(),
        DataType::Timestamp(p, _) => {
            p.map_or_else(|| "timestamp".to_string(), |p| format!("timestamp({p})"))
        }
        DataType::Time(p, _) => p.map_or_else(|| "time".to_string(), |p| format!("time({p})")),
        DataType::JSON => "json".to_string(),
        DataType::JSONB => "jsonb".to_string(),
        _ => return None,
    };
    Some(text)
}

/// Collapse a PostgreSQL type to its SQLite storage affinity (pre-fidelity
/// behaviour; the `affinity` policy and non-preserved types fall back here).
pub(crate) fn collapse_data_type(dt: &DataType) -> DataType {
    match dt {
        DataType::SmallInt(_) | DataType::Int(_) | DataType::BigInt(_) | DataType::Integer(_) => {
            DataType::Integer(None)
        }

        DataType::Real
        | DataType::Float(_)
        | DataType::Double(..)
        | DataType::Numeric(..)
        | DataType::Decimal(..) => DataType::Real,

        DataType::Varchar(_) | DataType::Char(_) | DataType::Text | DataType::Uuid => {
            DataType::Text
        }

        DataType::Bytea => DataType::Blob(None),

        DataType::Boolean => DataType::Integer(None),

        DataType::Date | DataType::Timestamp(_, _) | DataType::Time(_, _) | DataType::Interval => {
            DataType::Text
        }

        DataType::JSON | DataType::JSONB => DataType::Text,

        DataType::Custom(name, _) => {
            let upper = name.to_string().to_ascii_uppercase();
            match upper.as_str() {
                "SERIAL" | "BIGSERIAL" | "SMALLSERIAL" => DataType::Integer(None),
                _ => dt.clone(),
            }
        }

        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use crate::{Dialect, TranslateResult, translate};

    fn extract_sql(result: &TranslateResult) -> &str {
        match result {
            TranslateResult::Sql(s) => s.as_str(),
            other => panic!("expected Sql, got: {other:?}"),
        }
    }

    #[test]
    fn for_update_is_stripped() {
        for sql in [
            "SELECT id FROM users WHERE id = 1 FOR UPDATE",
            "SELECT id FROM users FOR SHARE",
            "SELECT id FROM users WHERE id = 1 FOR UPDATE NOWAIT",
        ] {
            let results = translate(sql, Dialect::PostgreSQL).unwrap();
            let out = extract_sql(&results[0]);
            assert!(
                !out.to_ascii_uppercase().contains("FOR UPDATE")
                    && !out.to_ascii_uppercase().contains("FOR SHARE"),
                "locking clause survived for `{sql}`: {out}"
            );
        }
    }

    #[test]
    fn for_update_stripped_in_subquery() {
        let results = translate(
            "SELECT * FROM (SELECT id FROM users FOR UPDATE) AS x",
            Dialect::PostgreSQL,
        )
        .unwrap();
        let out = extract_sql(&results[0]);
        assert!(
            !out.to_ascii_uppercase().contains("FOR UPDATE"),
            "nested locking clause survived: {out}"
        );
    }

    #[test]
    fn int_types_to_integer() {
        let results = translate(
            "CREATE TABLE t (a SMALLINT, b INT, c BIGINT)",
            Dialect::PostgreSQL,
        )
        .unwrap();
        let sql = extract_sql(&results[0]);
        let upper = sql.to_ascii_uppercase();
        assert!(!upper.contains("SMALLINT"), "SMALLINT not rewritten: {sql}");
        assert!(!upper.contains("BIGINT"), "BIGINT not rewritten: {sql}");
    }

    #[test]
    fn float_to_real() {
        let results = translate(
            "CREATE TABLE t (a FLOAT(8), b NUMERIC(10,2))",
            Dialect::PostgreSQL,
        )
        .unwrap();
        let sql = extract_sql(&results[0]);
        let upper = sql.to_ascii_uppercase();
        // Type fidelity: `numeric(10,2)` is preserved behind a `REAL` affinity
        // anchor (its verbatim affinity would be NUMERIC, not REAL); `float`
        // still collapses to `REAL`.
        assert!(upper.contains("REAL"), "no REAL anchor: {sql}");
        assert!(
            upper.contains("NUMERIC(10,2)"),
            "numeric precision lost: {sql}"
        );
    }

    #[test]
    fn varchar_to_text() {
        let results = translate(
            "CREATE TABLE t (name VARCHAR(255), bio TEXT)",
            Dialect::PostgreSQL,
        )
        .unwrap();
        let sql = extract_sql(&results[0]);
        let upper = sql.to_ascii_uppercase();
        assert!(!upper.contains("VARCHAR"), "VARCHAR not rewritten: {sql}");
    }

    #[test]
    fn bytea_to_blob() {
        let results = translate("CREATE TABLE t (data BYTEA)", Dialect::PostgreSQL).unwrap();
        let sql = extract_sql(&results[0]);
        let upper = sql.to_ascii_uppercase();
        // Type fidelity: `bytea` preserved behind a `BLOB` affinity anchor.
        assert!(upper.contains("BYTEA"), "bytea lost: {sql}");
        assert!(upper.contains("BLOB"), "no BLOB anchor: {sql}");
    }

    #[test]
    fn uuid_to_text() {
        let results = translate("CREATE TABLE t (id UUID)", Dialect::PostgreSQL).unwrap();
        let sql = extract_sql(&results[0]);
        let upper = sql.to_ascii_uppercase();
        // Type fidelity: `uuid` preserved behind a `TEXT` affinity anchor.
        assert!(upper.contains("UUID"), "uuid lost: {sql}");
        assert!(upper.contains("TEXT"), "no TEXT anchor: {sql}");
    }

    #[test]
    fn boolean_to_integer() {
        let results = translate("CREATE TABLE t (active BOOLEAN)", Dialect::PostgreSQL).unwrap();
        let sql = extract_sql(&results[0]);
        let upper = sql.to_ascii_uppercase();
        // Type fidelity: `boolean` preserved behind an `INTEGER` affinity anchor.
        assert!(upper.contains("BOOLEAN"), "boolean lost: {sql}");
        assert!(upper.contains("INTEGER"), "no INTEGER anchor: {sql}");
    }

    #[test]
    fn timestamp_to_text() {
        let results = translate(
            "CREATE TABLE t (created TIMESTAMP, updated DATE)",
            Dialect::PostgreSQL,
        )
        .unwrap();
        let sql = extract_sql(&results[0]);
        let upper = sql.to_ascii_uppercase();
        // Type fidelity: `timestamp`/`date` preserved behind a `TEXT` anchor.
        assert!(upper.contains("TIMESTAMP"), "timestamp lost: {sql}");
        assert!(upper.contains("TEXT"), "no TEXT anchor: {sql}");
    }

    #[test]
    fn jsonb_to_text() {
        let results = translate("CREATE TABLE t (data JSONB)", Dialect::PostgreSQL).unwrap();
        let sql = extract_sql(&results[0]);
        let upper = sql.to_ascii_uppercase();
        // Type fidelity: `jsonb` preserved behind a `TEXT` affinity anchor.
        assert!(upper.contains("JSONB"), "jsonb lost: {sql}");
        assert!(upper.contains("TEXT"), "no TEXT anchor: {sql}");
    }

    #[test]
    fn simple_select_passthrough() {
        let results = translate("SELECT 1 + 2", Dialect::PostgreSQL).unwrap();
        let sql = extract_sql(&results[0]);
        assert!(sql.contains("1 + 2"), "got: {sql}");
    }

    #[test]
    fn serial_to_integer() {
        let results = translate(
            "CREATE TABLE t (id SERIAL PRIMARY KEY)",
            Dialect::PostgreSQL,
        )
        .unwrap();
        let sql = extract_sql(&results[0]);
        let upper = sql.to_ascii_uppercase();
        assert!(!upper.contains("SERIAL"), "SERIAL not rewritten: {sql}");
        assert!(upper.contains("INTEGER"), "no INTEGER found: {sql}");
    }

    #[test]
    fn bigserial_to_integer() {
        let results = translate(
            "CREATE TABLE t (id BIGSERIAL PRIMARY KEY)",
            Dialect::PostgreSQL,
        )
        .unwrap();
        let sql = extract_sql(&results[0]);
        let upper = sql.to_ascii_uppercase();
        assert!(upper.contains("INTEGER"), "no INTEGER found: {sql}");
    }
}
