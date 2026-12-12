//! The `_litewire_columns` / `_litewire_tables` overlay (design §5.2 / §6.2).
//!
//! Some of what an app declares cannot live in SQLite's type grammar: an
//! `enum`/`set` value list, a column's charset/collation/`on update`/comment,
//! or a table's engine and source dialect. These go into two ordinary tables
//! in the same database, written alongside the DDL that describes them, so
//! they ride every `VACUUM`, backup, restore and replica bootstrap with no
//! special casing. The reflection [`resolve`](crate::types::resolve) path
//! consults `_litewire_columns` first.
//!
//! This module turns a parsed (but **not yet rewritten**) DDL statement into
//! the maintenance SQL that keeps the overlay in step — rows written on
//! `CREATE` / `ALTER ... ADD`, moved on `RENAME`, removed on `DROP`. The SQL
//! is returned as [`OverlayOps`] (statements to run before and after the DDL
//! itself) and executed as part of the same multi-statement batch as the DDL
//! and its index expansion (see [`crate::translate`]).
//!
//! Capture is wired for the MySQL wire — the only wire litewire starts in
//! multi-site mode. The overlay schema and the resolver are dialect-neutral,
//! so the PostgreSQL and T-SQL wires can write the same tables in their own
//! PRs; this PR does not emit overlay SQL for them.

use sqlparser::ast::{
    AlterTableOperation, ColumnDef, ColumnOption, DataType, EnumMember, ObjectName, ObjectType,
    Statement,
};

use crate::catalog::sql_str;

/// Table holding per-column overlay metadata.
pub const OVERLAY_COLUMNS: &str = "_litewire_columns";
/// Table holding per-table overlay metadata.
pub const OVERLAY_TABLES: &str = "_litewire_tables";

/// `CREATE TABLE IF NOT EXISTS` for both overlay tables, idempotent so any
/// write path can run them first.
#[must_use]
pub fn create_overlay_tables() -> [String; 2] {
    [
        format!(
            "CREATE TABLE IF NOT EXISTS {OVERLAY_COLUMNS} (\
             table_name TEXT NOT NULL COLLATE NOCASE, \
             column_name TEXT NOT NULL COLLATE NOCASE, \
             declared_type TEXT NOT NULL, \
             charset TEXT, collation TEXT, on_update TEXT, comment TEXT, wire_hint TEXT, \
             PRIMARY KEY (table_name, column_name))"
        ),
        format!(
            "CREATE TABLE IF NOT EXISTS {OVERLAY_TABLES} (\
             table_name TEXT PRIMARY KEY COLLATE NOCASE, \
             source_dialect TEXT, engine TEXT, charset TEXT, collation TEXT, \
             auto_inc INTEGER, comment TEXT)"
        ),
    ]
}

/// Build the overlay maintenance for a parsed MySQL DDL statement, read
/// **before** [`crate::mysql`] rewrites its column defs (so declared types and
/// column options are still intact). The returned statements run as part of
/// the same multi-statement batch as the DDL, immediately after it (so the
/// DDL stays the batch's first/primary result). Empty when the statement needs
/// no overlay — the common case of a table whose columns the type grammar can
/// already hold.
#[must_use]
pub fn maintenance(stmt: &Statement) -> Vec<String> {
    match stmt {
        Statement::CreateTable(create) => create_table(&create.name, &create.columns),
        Statement::AlterTable {
            name, operations, ..
        } => alter_table(name, operations),
        Statement::Drop {
            object_type: ObjectType::Table,
            names,
            ..
        } => drop_tables(names),
        Statement::RenameTable(renames) => {
            let mut out = Vec::new();
            for r in renames {
                out.extend(rename_table_sql(&r.old_name, &r.new_name));
            }
            out
        }
        _ => Vec::new(),
    }
}

/// Overlay rows for a `CREATE TABLE`: one per column carrying metadata the
/// type grammar cannot hold, plus a table row recording the source dialect.
fn create_table(name: &ObjectName, columns: &[ColumnDef]) -> Vec<String> {
    let table = last_ident(name);
    let mut inserts = Vec::new();
    for col in columns {
        if let Some(extra) = column_extra(col) {
            inserts.push(insert_column_sql(&table, &extra));
        }
    }
    if inserts.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(inserts.len() + 3);
    out.extend(create_overlay_tables());
    out.push(format!(
        "INSERT OR REPLACE INTO {OVERLAY_TABLES} (table_name, source_dialect) VALUES ({}, 'mysql')",
        sql_str(&table)
    ));
    out.extend(inserts);
    out
}

/// Overlay maintenance for `ALTER TABLE`: a new column's metadata, and a table
/// rename. Column-level cleanup (`DROP COLUMN` / `RENAME COLUMN`) is left for a
/// later PR — an orphaned per-column row is harmless, since the resolver only
/// consults the overlay for columns that still exist — and keeping it out of
/// the translated stream avoids perturbing multi-operation `ALTER` results.
fn alter_table(name: &ObjectName, operations: &[AlterTableOperation]) -> Vec<String> {
    let table = last_ident(name);
    let mut out = Vec::new();
    for op in operations {
        match op {
            AlterTableOperation::AddColumn { column_def, .. } => {
                if let Some(extra) = column_extra(column_def) {
                    out.extend(create_overlay_tables());
                    out.push(format!(
                        "INSERT OR REPLACE INTO {OVERLAY_TABLES} (table_name, source_dialect) \
                         VALUES ({}, 'mysql')",
                        sql_str(&table)
                    ));
                    out.push(insert_column_sql(&table, &extra));
                }
            }
            AlterTableOperation::RenameTable { table_name } => {
                out.extend(rename_table_sql(name, table_name));
            }
            _ => {}
        }
    }
    out
}

/// Remove all overlay rows for dropped tables.
fn drop_tables(names: &[ObjectName]) -> Vec<String> {
    let mut out = Vec::new();
    for name in names {
        let table = last_ident(name);
        out.extend(guarded(format!(
            "DELETE FROM {OVERLAY_COLUMNS} WHERE table_name = {}",
            sql_str(&table)
        )));
        out.push(format!(
            "DELETE FROM {OVERLAY_TABLES} WHERE table_name = {}",
            sql_str(&table)
        ));
    }
    out
}

/// Move a table's overlay rows to a new name.
fn rename_table_sql(old: &ObjectName, new: &ObjectName) -> Vec<String> {
    let (old, new) = (last_ident(old), last_ident(new));
    let mut out = create_overlay_tables().to_vec();
    out.push(format!(
        "UPDATE {OVERLAY_COLUMNS} SET table_name = {} WHERE table_name = {}",
        sql_str(&new),
        sql_str(&old)
    ));
    out.push(format!(
        "UPDATE {OVERLAY_TABLES} SET table_name = {} WHERE table_name = {}",
        sql_str(&new),
        sql_str(&old)
    ));
    out
}

/// Prefix a delete/update that touches `_litewire_columns` with the idempotent
/// `CREATE TABLE IF NOT EXISTS` so it never errors on a database that has
/// never written the overlay.
fn guarded(stmt: String) -> Vec<String> {
    let mut out = create_overlay_tables().to_vec();
    out.push(stmt);
    out
}

/// Per-column overlay metadata the type grammar cannot carry.
struct ColumnExtra {
    column: String,
    declared_type: String,
    charset: Option<String>,
    collation: Option<String>,
    on_update: Option<String>,
    comment: Option<String>,
}

/// Collect a column's overlay metadata, or `None` when it carries nothing the
/// declared type text in `sqlite_master` cannot already hold.
///
/// Note: a column `COMMENT '…'` is captured here when present in the AST, but a
/// MySQL translate pre-pass (`mysql_compat::strip_index_comment`) removes
/// `COMMENT` tokens from the DDL text before it is parsed, so a column comment
/// does not currently reach this path end-to-end. Serving comments (Doctrine's
/// `DC2Type`) is a later PR; the enum/set value list — the highest-value
/// grammar gap — does survive and is captured.
fn column_extra(col: &ColumnDef) -> Option<ColumnExtra> {
    let needs_list = matches!(col.data_type, DataType::Enum(..) | DataType::Set(_));
    let mut charset = None;
    let mut collation = None;
    let mut on_update = None;
    let mut comment = None;
    for opt in &col.options {
        match &opt.option {
            ColumnOption::CharacterSet(name) => charset = Some(last_ident(name)),
            ColumnOption::Collation(name) => collation = Some(last_ident(name)),
            ColumnOption::Comment(c) => comment = Some(c.clone()),
            ColumnOption::OnUpdate(expr) => on_update = Some(expr.to_string()),
            _ => {}
        }
    }
    if !needs_list
        && charset.is_none()
        && collation.is_none()
        && on_update.is_none()
        && comment.is_none()
    {
        return None;
    }
    Some(ColumnExtra {
        column: col.name.value.clone(),
        declared_type: column_declared_text(&col.data_type),
        charset,
        collation,
        on_update,
        comment,
    })
}

/// `INSERT OR REPLACE` for one column's overlay row.
fn insert_column_sql(table: &str, extra: &ColumnExtra) -> String {
    format!(
        "INSERT OR REPLACE INTO {OVERLAY_COLUMNS} \
         (table_name, column_name, declared_type, charset, collation, on_update, comment, wire_hint) \
         VALUES ({}, {}, {}, {}, {}, {}, {}, NULL)",
        sql_str(table),
        sql_str(&extra.column),
        sql_str(&extra.declared_type),
        opt_str(extra.charset.as_deref()),
        opt_str(extra.collation.as_deref()),
        opt_str(extra.on_update.as_deref()),
        opt_str(extra.comment.as_deref()),
    )
}

/// The full declared type text for the overlay, including an `enum`/`set`
/// value list (which cannot survive in the stored schema's type grammar).
fn column_declared_text(dt: &DataType) -> String {
    match dt {
        DataType::Enum(members, _) => {
            let vals: Vec<String> = members
                .iter()
                .map(|m| match m {
                    EnumMember::Name(n) => quote_value(n),
                    EnumMember::NamedValue(n, _) => quote_value(n),
                })
                .collect();
            format!("enum({})", vals.join(","))
        }
        DataType::Set(vals) => {
            let vals: Vec<String> = vals.iter().map(|v| quote_value(v)).collect();
            format!("set({})", vals.join(","))
        }
        other => crate::mysql::faithful_mysql(other)
            .unwrap_or_else(|| other.to_string().to_ascii_lowercase()),
    }
}

/// A `'single-quoted'` enum/set value, embedded quotes doubled.
fn quote_value(v: &str) -> String {
    format!("'{}'", v.replace('\'', "''"))
}

/// A SQL `NULL` or a quoted string literal.
fn opt_str(v: Option<&str>) -> String {
    v.map_or_else(|| "NULL".to_string(), sql_str)
}

/// The last (unquoted) identifier of an object name — litewire serves one
/// database, so a schema qualifier is dropped.
fn last_ident(name: &ObjectName) -> String {
    name.0
        .last()
        .and_then(|p| p.as_ident())
        .map_or_else(String::new, |i| i.value.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlparser::dialect::MySqlDialect;
    use sqlparser::parser::Parser;

    fn parse(sql: &str) -> Statement {
        // Mirror the translate pre-pass so column widths survive (the DDL
        // numeric-paren strip keeps type widths now).
        let stripped = crate::strip_numeric_paren_groups(sql);
        Parser::parse_sql(&MySqlDialect {}, &stripped)
            .unwrap()
            .pop()
            .unwrap()
    }

    #[test]
    fn plain_table_writes_no_overlay() {
        let ops = maintenance(&parse(
            "CREATE TABLE posts (id char(36) NOT NULL, title varchar(255))",
        ));
        assert!(
            ops.is_empty(),
            "plain table should need no overlay: {ops:?}"
        );
    }

    #[test]
    fn enum_column_writes_overlay_rows() {
        let ops = maintenance(&parse("CREATE TABLE t (id int, status enum('a','b','c'))"));
        let joined = ops.join("\n");
        assert!(
            joined.contains(OVERLAY_COLUMNS),
            "no column overlay: {joined}"
        );
        assert!(
            joined.contains(OVERLAY_TABLES),
            "no table overlay: {joined}"
        );
        // The declared type (enum value list) is stored, SQL-quote-escaped.
        assert!(
            joined.contains("enum(''a'',''b'',''c'')"),
            "enum values not stored: {joined}"
        );
    }

    #[test]
    fn drop_table_removes_overlay_rows() {
        let joined = maintenance(&parse("DROP TABLE t")).join("\n");
        assert!(
            joined.contains(&format!("DELETE FROM {OVERLAY_COLUMNS}")),
            "no column delete: {joined}"
        );
        assert!(
            joined.contains(&format!("DELETE FROM {OVERLAY_TABLES}")),
            "no table delete: {joined}"
        );
    }

    #[test]
    fn comment_column_writes_overlay_row() {
        let ops = maintenance(&parse(
            "CREATE TABLE t (id int, note varchar(50) COMMENT 'hi')",
        ));
        let joined = ops.join("\n");
        assert!(joined.contains("'note'"), "no note row: {joined}");
        assert!(joined.contains("'hi'"), "comment not stored: {joined}");
    }

    #[test]
    fn rename_table_moves_overlay_rows() {
        let joined = maintenance(&parse("RENAME TABLE a TO b")).join("\n");
        assert!(joined.contains("SET table_name = 'b'"), "{joined}");
        assert!(joined.contains("WHERE table_name = 'a'"), "{joined}");
    }
}
