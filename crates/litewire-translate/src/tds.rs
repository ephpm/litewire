//! T-SQL (SQL Server) specific SQL rewrites.

use sqlparser::ast::{DataType, Expr, Statement};

use crate::TranslateError;

/// Apply T-SQL-specific rewrites to a statement in-place.
pub fn rewrite_statement(stmt: &mut Statement) -> Result<(), TranslateError> {
    match stmt {
        Statement::CreateTable(create) => {
            for col in &mut create.columns {
                col.data_type = rewrite_data_type(&col.data_type);
                // Remove IDENTITY column options (T-SQL auto-increment).
                col.options.retain(|opt| {
                    !matches!(&opt.option, sqlparser::ast::ColumnOption::Identity(..))
                });
            }
        }
        Statement::Query(query) => {
            rewrite_top_to_limit(query);
        }
        _ => {}
    }
    Ok(())
}

/// Rewrite `SELECT TOP n ...` to `SELECT ... LIMIT n`.
fn rewrite_top_to_limit(query: &mut sqlparser::ast::Query) {
    if let sqlparser::ast::SetExpr::Select(select) = query.body.as_mut()
        && let Some(top) = select.top.take()
        && let Some(quantity) = top.quantity
    {
        use sqlparser::ast::{LimitClause, TopQuantity};
        let limit_expr = match quantity {
            TopQuantity::Expr(e) => e,
            TopQuantity::Constant(n) => Expr::Value(sqlparser::ast::ValueWithSpan {
                value: sqlparser::ast::Value::Number(n.to_string(), false),
                span: sqlparser::tokenizer::Span::empty(),
            }),
        };
        if query.limit_clause.is_none() {
            query.limit_clause = Some(LimitClause::LimitOffset {
                limit: Some(limit_expr),
                offset: None,
                limit_by: vec![],
            });
        }
    }
}

/// Map a T-SQL type for storage: preserve the declared type under the
/// faithful capture policy (default), else collapse to the SQLite affinity.
fn rewrite_data_type(dt: &DataType) -> DataType {
    let collapsed = collapse_data_type(dt);
    if crate::types::faithful_capture()
        && let Some(text) = faithful_tds(dt)
    {
        let today = crate::types::Affinity::of_data_type(&collapsed);
        return crate::types::raw_type(&crate::types::anchored(&text, today));
    }
    collapsed
}

/// The faithful T-SQL declared-type text for preserved types, or `None` for
/// types that still collapse (integers, floats). Integer widths collapse so an
/// integer PK stays a SQLite rowid alias.
#[must_use]
fn faithful_tds(dt: &DataType) -> Option<String> {
    use sqlparser::ast::{BinaryLength, CharacterLength};

    fn char_len(name: &str, len: Option<&CharacterLength>) -> String {
        match len {
            Some(CharacterLength::IntegerLength { length, .. }) => format!("{name}({length})"),
            _ => name.to_string(),
        }
    }

    let text = match dt {
        DataType::Char(len) | DataType::Character(len) => char_len("char", len.as_ref()),
        DataType::Varchar(len) => char_len("varchar", len.as_ref()),
        DataType::Nvarchar(len) => char_len("nvarchar", len.as_ref()),
        DataType::Decimal(info) | DataType::Numeric(info) | DataType::Dec(info) => {
            format!("decimal{info}")
        }
        DataType::Binary(n) => n.map_or_else(|| "binary".to_string(), |n| format!("binary({n})")),
        DataType::Varbinary(len) => match len {
            Some(BinaryLength::IntegerLength { length }) => format!("varbinary({length})"),
            Some(BinaryLength::Max) => "varbinary(max)".to_string(),
            None => "varbinary".to_string(),
        },
        DataType::Bit(n) => n.map_or_else(|| "bit".to_string(), |n| format!("bit({n})")),
        DataType::Date => "date".to_string(),
        DataType::Datetime(p) => {
            p.map_or_else(|| "datetime".to_string(), |p| format!("datetime({p})"))
        }
        DataType::Time(p, _) => p.map_or_else(|| "time".to_string(), |p| format!("time({p})")),
        DataType::Custom(name, _) => match name.to_string().to_ascii_uppercase().as_str() {
            "UNIQUEIDENTIFIER" => "uniqueidentifier".to_string(),
            "MONEY" => "money".to_string(),
            "SMALLMONEY" => "smallmoney".to_string(),
            "IMAGE" => "image".to_string(),
            _ => return None,
        },
        _ => return None,
    };
    Some(text)
}

/// Collapse a T-SQL type to its SQLite storage affinity (pre-fidelity
/// behaviour; the `affinity` policy and non-preserved types fall back here).
fn collapse_data_type(dt: &DataType) -> DataType {
    match dt {
        DataType::TinyInt(_)
        | DataType::SmallInt(_)
        | DataType::Int(_)
        | DataType::BigInt(_)
        | DataType::Integer(_) => DataType::Integer(None),

        DataType::Float(_)
        | DataType::Double(..)
        | DataType::Decimal(..)
        | DataType::Numeric(..) => DataType::Real,

        DataType::Varchar(_) | DataType::Char(_) | DataType::Nvarchar(_) | DataType::Text => {
            DataType::Text
        }

        DataType::Binary(_) | DataType::Varbinary(_) => DataType::Blob(None),

        DataType::Boolean | DataType::Bit(_) => DataType::Integer(None),

        DataType::Date
        | DataType::Datetime(_)
        | DataType::Timestamp(_, _)
        | DataType::Time(_, _) => DataType::Text,

        DataType::Custom(name, _) => {
            let upper = name.to_string().to_ascii_uppercase();
            match upper.as_str() {
                "MONEY" | "SMALLMONEY" => DataType::Real,
                "IMAGE" => DataType::Blob(None),
                "UNIQUEIDENTIFIER" => DataType::Text,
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
    fn int_types_to_integer() {
        let results = translate(
            "CREATE TABLE t (a TINYINT, b SMALLINT, c INT, d BIGINT)",
            Dialect::TDS,
        )
        .unwrap();
        let sql = extract_sql(&results[0]);
        let upper = sql.to_ascii_uppercase();
        assert!(!upper.contains("TINYINT"), "TINYINT not rewritten: {sql}");
        assert!(!upper.contains("SMALLINT"), "SMALLINT not rewritten: {sql}");
        assert!(!upper.contains("BIGINT"), "BIGINT not rewritten: {sql}");
    }

    #[test]
    fn nvarchar_to_text() {
        let results = translate("CREATE TABLE t (name NVARCHAR(255))", Dialect::TDS).unwrap();
        let sql = extract_sql(&results[0]);
        let upper = sql.to_ascii_uppercase();
        // Type fidelity: `nvarchar(255)` preserved verbatim (already TEXT
        // affinity — its name contains `CHAR` — so it needs no anchor).
        assert!(
            upper.contains("NVARCHAR(255)"),
            "nvarchar length lost: {sql}"
        );
    }

    #[test]
    fn varbinary_to_blob() {
        let results = translate("CREATE TABLE t (data VARBINARY(MAX))", Dialect::TDS).unwrap();
        let sql = extract_sql(&results[0]);
        let upper = sql.to_ascii_uppercase();
        // Type fidelity: `varbinary(max)` preserved behind a `BLOB` anchor.
        assert!(upper.contains("VARBINARY"), "varbinary lost: {sql}");
        assert!(upper.contains("BLOB"), "no BLOB anchor: {sql}");
    }

    #[test]
    fn datetime_to_text() {
        let results = translate("CREATE TABLE t (created DATETIME)", Dialect::TDS).unwrap();
        let sql = extract_sql(&results[0]);
        let upper = sql.to_ascii_uppercase();
        // Type fidelity: `datetime` preserved behind a `TEXT` affinity anchor.
        assert!(upper.contains("DATETIME"), "datetime lost: {sql}");
        assert!(upper.contains("TEXT"), "no TEXT anchor: {sql}");
    }

    #[test]
    fn float_types_to_real() {
        let results = translate("CREATE TABLE t (a FLOAT, b DECIMAL(10,2))", Dialect::TDS).unwrap();
        let sql = extract_sql(&results[0]);
        let upper = sql.to_ascii_uppercase();
        assert!(upper.contains("REAL"), "no REAL found: {sql}");
    }

    #[test]
    fn set_nocount_is_noop() {
        let results = translate("SET NOCOUNT ON", Dialect::TDS).unwrap();
        assert!(matches!(results[0], TranslateResult::Noop));
    }

    #[test]
    fn simple_select_passthrough() {
        let results = translate("SELECT 1 + 2", Dialect::TDS).unwrap();
        let sql = extract_sql(&results[0]);
        assert!(sql.contains("1 + 2"), "got: {sql}");
    }

    #[test]
    fn top_to_limit() {
        let results = translate("SELECT TOP 10 * FROM t", Dialect::TDS).unwrap();
        let sql = extract_sql(&results[0]);
        let upper = sql.to_ascii_uppercase();
        assert!(!upper.contains("TOP"), "TOP not removed: {sql}");
        assert!(upper.contains("LIMIT"), "no LIMIT found: {sql}");
        assert!(upper.contains("10"), "no 10 found: {sql}");
    }

    #[test]
    fn top_with_parentheses() {
        let results = translate("SELECT TOP(5) name FROM t", Dialect::TDS).unwrap();
        let sql = extract_sql(&results[0]);
        let upper = sql.to_ascii_uppercase();
        assert!(upper.contains("LIMIT"), "no LIMIT found: {sql}");
    }

    #[test]
    fn bit_to_integer() {
        let results = translate("CREATE TABLE t (active BIT)", Dialect::TDS).unwrap();
        let sql = extract_sql(&results[0]);
        let upper = sql.to_ascii_uppercase();
        // Type fidelity: `bit` preserved behind an `INTEGER` affinity anchor.
        assert!(upper.contains("BIT"), "bit lost: {sql}");
        assert!(upper.contains("INTEGER"), "no INTEGER anchor: {sql}");
    }

    #[test]
    fn money_to_real() {
        let results = translate("CREATE TABLE t (price MONEY)", Dialect::TDS).unwrap();
        let sql = extract_sql(&results[0]);
        let upper = sql.to_ascii_uppercase();
        // Type fidelity: `money` preserved behind a `REAL` affinity anchor.
        assert!(upper.contains("MONEY"), "money lost: {sql}");
        assert!(upper.contains("REAL"), "no REAL anchor: {sql}");
    }

    #[test]
    fn uniqueidentifier_to_text() {
        let results = translate("CREATE TABLE t (id UNIQUEIDENTIFIER)", Dialect::TDS).unwrap();
        let sql = extract_sql(&results[0]);
        let upper = sql.to_ascii_uppercase();
        // Type fidelity: `uniqueidentifier` preserved behind a `TEXT` anchor.
        assert!(
            upper.contains("UNIQUEIDENTIFIER"),
            "uniqueidentifier lost: {sql}"
        );
        assert!(upper.contains("TEXT"), "no TEXT anchor: {sql}");
    }

    #[test]
    fn image_to_blob() {
        let results = translate("CREATE TABLE t (photo IMAGE)", Dialect::TDS).unwrap();
        let sql = extract_sql(&results[0]);
        let upper = sql.to_ascii_uppercase();
        // Type fidelity: `image` preserved behind a `BLOB` affinity anchor.
        assert!(upper.contains("IMAGE"), "image lost: {sql}");
        assert!(upper.contains("BLOB"), "no BLOB anchor: {sql}");
    }

    #[test]
    fn identity_column_option_removed() {
        let results = translate(
            "CREATE TABLE t (id INT IDENTITY(1,1) PRIMARY KEY)",
            Dialect::TDS,
        )
        .unwrap();
        let sql = extract_sql(&results[0]);
        let upper = sql.to_ascii_uppercase();
        assert!(!upper.contains("IDENTITY"), "IDENTITY not removed: {sql}");
        assert!(upper.contains("PRIMARY KEY"), "PRIMARY KEY missing: {sql}");
    }
}
