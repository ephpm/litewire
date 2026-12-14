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

/// Does `sql` read from the type-fidelity overlay? True when the (already
/// translated) statement names either overlay table, which is exactly the set
/// of catalog views that LEFT JOIN it (`information_schema.*`, `SHOW [FULL]
/// COLUMNS`, `SHOW CREATE`, and the Postgres/TDS equivalents). Callers use it
/// to create the overlay tables lazily, only for a statement that needs them —
/// never for an ordinary query, so a plain `SELECT`/`ATTACH`/DML statement
/// pays no overlay DDL.
#[must_use]
pub fn references_overlay(sql: &str) -> bool {
    sql.contains(OVERLAY_COLUMNS) || sql.contains(OVERLAY_TABLES)
}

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

/// Does `sql` write the type-fidelity overlay — one of the statements
/// [`maintenance`] emits (a `CREATE TABLE IF NOT EXISTS _litewire_…`, or an
/// `INSERT`/`DELETE`/`UPDATE` against `_litewire_columns` / `_litewire_tables`)?
///
/// The session uses this to run a DDL statement and the overlay writes
/// generated for it as one atomic unit. It matches only the leading keyword
/// plus the overlay table-name prefix, so an `information_schema` emulation
/// `SELECT` — which mentions the overlay only inside a hidden-table `LIKE`
/// filter — is never mistaken for an overlay write.
#[must_use]
pub fn is_overlay_write(sql: &str) -> bool {
    const PREFIXES: [&str; 5] = [
        "CREATE TABLE IF NOT EXISTS _LITEWIRE_",
        "INSERT OR REPLACE INTO _LITEWIRE_",
        "INSERT OR IGNORE INTO _LITEWIRE_",
        "DELETE FROM _LITEWIRE_",
        "UPDATE _LITEWIRE_",
    ];
    let up = sql.trim_start().to_ascii_uppercase();
    PREFIXES.iter().any(|p| up.starts_with(p))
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
        // A `CREATE TEMPORARY TABLE` is session-scoped and never reflected, so
        // it writes no overlay (a persistent overlay row would outlive it and
        // shadow a later real table of the same name).
        Statement::CreateTable(create) if create.temporary => Vec::new(),
        Statement::CreateTable(create) => {
            create_table(&create.name, &create.columns, create.if_not_exists)
        }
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
///
/// `if_not_exists` writes use `INSERT OR IGNORE` so a re-run `CREATE TABLE IF
/// NOT EXISTS` against an existing table does not overwrite overlay rows that
/// later DDL may have refined; a plain `CREATE` (which fails if the table
/// exists) always writes a fresh row with `INSERT OR REPLACE`.
fn create_table(name: &ObjectName, columns: &[ColumnDef], if_not_exists: bool) -> Vec<String> {
    let table = last_ident(name);
    let mut inserts = Vec::new();
    for col in columns {
        if let Some(extra) = column_extra(col) {
            inserts.push(insert_column_sql(&table, &extra, if_not_exists));
        }
    }
    if inserts.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(inserts.len() + 3);
    out.extend(create_overlay_tables());
    out.push(insert_table_sql(&table, if_not_exists));
    out.extend(inserts);
    out
}

/// Overlay maintenance for `ALTER TABLE`, keeping per-column rows in step with
/// the column change so a stale overlay row can never shadow a changed column:
/// `ADD` inserts, `MODIFY` deletes and re-inserts, `CHANGE` the same under the
/// new name, `DROP COLUMN` deletes, `RENAME COLUMN` updates the name, and
/// `RENAME TABLE` moves every row. `ADD`'s `_litewire_tables` row is written
/// `OR IGNORE` so it never nulls engine/charset/collation/auto_inc/comment a
/// `CREATE` recorded.
fn alter_table(name: &ObjectName, operations: &[AlterTableOperation]) -> Vec<String> {
    let table = last_ident(name);
    let mut writes = Vec::new();
    let mut renames = Vec::new();
    for op in operations {
        match op {
            AlterTableOperation::AddColumn { column_def, .. } => {
                if let Some(extra) = column_extra(column_def) {
                    writes.push(insert_table_sql(&table, true));
                    writes.push(insert_column_sql(&table, &extra, false));
                }
            }
            AlterTableOperation::ModifyColumn {
                col_name,
                data_type,
                options,
                ..
            } => {
                writes.push(delete_column_sql(&table, &col_name.value));
                if let Some(extra) = column_extra_parts(&col_name.value, data_type, options.iter())
                {
                    writes.push(insert_column_sql(&table, &extra, false));
                }
            }
            AlterTableOperation::ChangeColumn {
                old_name,
                new_name,
                data_type,
                options,
                ..
            } => {
                writes.push(delete_column_sql(&table, &old_name.value));
                if let Some(extra) = column_extra_parts(&new_name.value, data_type, options.iter())
                {
                    writes.push(insert_column_sql(&table, &extra, false));
                }
            }
            AlterTableOperation::DropColumn { column_name, .. } => {
                writes.push(delete_column_sql(&table, &column_name.value));
            }
            AlterTableOperation::RenameColumn {
                old_column_name,
                new_column_name,
            } => {
                writes.push(rename_column_sql(
                    &table,
                    &old_column_name.value,
                    &new_column_name.value,
                ));
            }
            AlterTableOperation::RenameTable { table_name } => {
                renames.extend(rename_table_sql(name, table_name));
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    if !writes.is_empty() {
        out.extend(create_overlay_tables());
        out.extend(writes);
    }
    out.extend(renames);
    out
}

/// `INSERT` of a table's `_litewire_tables` row (source dialect only). `OR
/// IGNORE` preserves a richer row an earlier `CREATE` wrote; `OR REPLACE` is
/// used for a fresh plain `CREATE`.
fn insert_table_sql(table: &str, or_ignore: bool) -> String {
    format!(
        "INSERT OR {} INTO {OVERLAY_TABLES} (table_name, source_dialect) VALUES ({}, 'mysql')",
        conflict(or_ignore),
        sql_str(table)
    )
}

/// `DELETE` one column's overlay row.
fn delete_column_sql(table: &str, column: &str) -> String {
    format!(
        "DELETE FROM {OVERLAY_COLUMNS} WHERE table_name = {} AND column_name = {}",
        sql_str(table),
        sql_str(column)
    )
}

/// `UPDATE` one column's overlay row to a new column name.
fn rename_column_sql(table: &str, old: &str, new: &str) -> String {
    format!(
        "UPDATE {OVERLAY_COLUMNS} SET column_name = {} WHERE table_name = {} AND column_name = {}",
        sql_str(new),
        sql_str(table),
        sql_str(old)
    )
}

/// `IGNORE` or `REPLACE` for an `INSERT OR ...` conflict clause.
fn conflict(or_ignore: bool) -> &'static str {
    if or_ignore { "IGNORE" } else { "REPLACE" }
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
    column_extra_parts(
        &col.name.value,
        &col.data_type,
        col.options.iter().map(|o| &o.option),
    )
}

/// [`column_extra`] over the loose `(name, data_type, options)` an `ALTER
/// TABLE ... MODIFY` / `CHANGE` carries (its options are bare [`ColumnOption`]s,
/// not [`sqlparser::ast::ColumnOptionDef`]s). Shared so a changed column stores
/// exactly what the same column would store on `CREATE`.
fn column_extra_parts<'a>(
    name: &str,
    data_type: &DataType,
    options: impl Iterator<Item = &'a ColumnOption>,
) -> Option<ColumnExtra> {
    let needs_list = matches!(data_type, DataType::Enum(..) | DataType::Set(_));
    // A faithfully-captured width/precision/anchor-bearing type (`char(n)`,
    // `varchar(n)`, `binary(n)`, `varbinary(n)`, `decimal(p,s)`, `datetime`,
    // `json`, …): the declared form carries detail a backend `pragma_table_info`
    // can drop. Turso normalizes `char(36)` to bare `char` and reports the width
    // away, so the stored schema alone no longer round-trips there. Storing the
    // full declared text in the overlay for every such column makes reflection
    // backend-independent: the resolver reads the overlay first and never has to
    // trust the pragma for a type the grammar could lose (design §6.2/§6.3).
    // The Fable review's prescription — the simplest robust rule — is to write
    // the declared_type row for every faithfully-captured column, which is
    // exactly the set [`crate::mysql::faithful_mysql`] recognises.
    let needs_declared = crate::mysql::faithful_mysql(data_type).is_some();
    let mut charset = None;
    let mut collation = None;
    let mut on_update = None;
    let mut comment = None;
    for opt in options {
        match opt {
            ColumnOption::CharacterSet(name) => charset = Some(last_ident(name)),
            ColumnOption::Collation(name) => collation = Some(last_ident(name)),
            ColumnOption::Comment(c) => comment = Some(c.clone()),
            ColumnOption::OnUpdate(expr) => on_update = Some(expr.to_string()),
            _ => {}
        }
    }
    if !needs_list
        && !needs_declared
        && charset.is_none()
        && collation.is_none()
        && on_update.is_none()
        && comment.is_none()
    {
        return None;
    }
    Some(ColumnExtra {
        column: name.to_string(),
        declared_type: column_declared_text(data_type),
        charset,
        collation,
        on_update,
        comment,
    })
}

/// `INSERT OR {REPLACE|IGNORE}` for one column's overlay row.
fn insert_column_sql(table: &str, extra: &ColumnExtra, or_ignore: bool) -> String {
    format!(
        "INSERT OR {} INTO {OVERLAY_COLUMNS} \
         (table_name, column_name, declared_type, charset, collation, on_update, comment, wire_hint) \
         VALUES ({}, {}, {}, {}, {}, {}, {}, NULL)",
        conflict(or_ignore),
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
    fn width_bearing_types_write_declared_type_overlay() {
        // Faithfully-captured width/precision types must store their full
        // declared text in the overlay so reflection stays faithful on a
        // backend whose pragma drops the width (Turso: `char(36)` -> `char`).
        let joined = maintenance(&parse(
            "CREATE TABLE posts (id char(36) NOT NULL, title varchar(255), \
             amount decimal(10,2), qty decimal(10), raw binary(16), \
             created datetime(6), seen time(3))",
        ))
        .join("\n");
        assert!(joined.contains("'id'"), "no id row: {joined}");
        assert!(
            joined.contains("'char(36)'"),
            "char(36) not stored: {joined}"
        );
        assert!(
            joined.contains("'varchar(255)'"),
            "varchar(255) not stored: {joined}"
        );
        assert!(
            joined.contains("'decimal(10,2)'"),
            "decimal(10,2) not stored: {joined}"
        );
        // Single-argument precision must survive the numeric-paren strip too:
        // before the keep-list was extended, `decimal(10)` / `datetime(6)` /
        // `time(3)` arrived at sqlparser already widthless and stored bare.
        assert!(
            joined.contains("'decimal(10)'"),
            "decimal(10) not stored: {joined}"
        );
        assert!(
            joined.contains("'datetime(6)'"),
            "datetime(6) not stored: {joined}"
        );
        assert!(joined.contains("'time(3)'"), "time(3) not stored: {joined}");
        assert!(
            joined.contains("'binary(16)'"),
            "binary(16) not stored: {joined}"
        );
    }

    #[test]
    fn affinity_only_columns_write_no_overlay() {
        // Integer / text-family columns still collapse to a bare affinity and
        // need no overlay row — the affinity fallback reflects them faithfully.
        let ops = maintenance(&parse(
            "CREATE TABLE t (a int, b bigint, c text, d longblob, e tinyint(1))",
        ));
        assert!(
            ops.is_empty(),
            "affinity-only columns should need no overlay: {ops:?}"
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

    #[test]
    fn modify_column_deletes_then_reinserts() {
        // enum -> varchar(50): the stale enum overlay row is removed and the new
        // faithful declared type written, so the column reflects as varchar(50),
        // not as the old enum nor as the pragma's bare `varchar` on Turso.
        let joined = maintenance(&parse("ALTER TABLE t MODIFY s varchar(50)")).join("\n");
        assert!(
            joined.contains(
                "DELETE FROM _litewire_columns WHERE table_name = 't' AND column_name = 's'"
            ),
            "{joined}"
        );
        assert!(
            joined.contains("'varchar(50)'"),
            "varchar(50) declared type not re-inserted: {joined}"
        );

        // varchar -> bigint: delete the old row and write none — an integer
        // collapses to a bare affinity and needs no overlay.
        let joined = maintenance(&parse("ALTER TABLE t MODIFY s bigint")).join("\n");
        assert!(
            joined.contains(
                "DELETE FROM _litewire_columns WHERE table_name = 't' AND column_name = 's'"
            ),
            "{joined}"
        );
        assert!(
            !joined.contains("INSERT OR"),
            "bigint needs no overlay row: {joined}"
        );

        // varchar -> enum: delete the old row, insert the new enum list.
        let joined = maintenance(&parse("ALTER TABLE t MODIFY s enum('x','y')")).join("\n");
        assert!(joined.contains("DELETE FROM _litewire_columns"), "{joined}");
        assert!(joined.contains("enum(''x'',''y'')"), "{joined}");
    }

    #[test]
    fn change_column_moves_row_to_new_name() {
        let joined = maintenance(&parse("ALTER TABLE t CHANGE old new enum('a','b')")).join("\n");
        assert!(
            joined.contains(
                "DELETE FROM _litewire_columns WHERE table_name = 't' AND column_name = 'old'"
            ),
            "{joined}"
        );
        assert!(joined.contains("'new'"), "new column row missing: {joined}");
        assert!(joined.contains("enum(''a'',''b'')"), "{joined}");
    }

    #[test]
    fn drop_column_deletes_overlay_row() {
        let joined = maintenance(&parse("ALTER TABLE t DROP COLUMN s")).join("\n");
        assert!(
            joined.contains(
                "DELETE FROM _litewire_columns WHERE table_name = 't' AND column_name = 's'"
            ),
            "{joined}"
        );
    }

    #[test]
    fn rename_column_updates_overlay_row_name() {
        let joined = maintenance(&parse("ALTER TABLE t RENAME COLUMN a TO b")).join("\n");
        assert!(
            joined.contains("UPDATE _litewire_columns SET column_name = 'b' WHERE table_name = 't' AND column_name = 'a'"),
            "{joined}"
        );
    }

    #[test]
    fn alter_add_column_does_not_overwrite_table_row() {
        // The _litewire_tables row for an ALTER ADD is OR IGNORE, so it never
        // nulls engine/charset/... a prior CREATE recorded.
        let joined = maintenance(&parse("ALTER TABLE t ADD COLUMN s enum('a','b')")).join("\n");
        assert!(
            joined.contains("INSERT OR IGNORE INTO _litewire_tables"),
            "{joined}"
        );
    }

    #[test]
    fn create_if_not_exists_uses_insert_or_ignore() {
        let joined = maintenance(&parse(
            "CREATE TABLE IF NOT EXISTS t (id int, s enum('a','b'))",
        ))
        .join("\n");
        assert!(
            joined.contains("INSERT OR IGNORE INTO _litewire_tables"),
            "{joined}"
        );
        assert!(
            joined.contains("INSERT OR IGNORE INTO _litewire_columns"),
            "{joined}"
        );
    }

    #[test]
    fn temporary_table_writes_no_overlay() {
        let ops = maintenance(&parse("CREATE TEMPORARY TABLE t (id int, s enum('a','b'))"));
        assert!(
            ops.is_empty(),
            "temp table should write no overlay: {ops:?}"
        );
    }

    #[test]
    fn is_overlay_write_matches_only_overlay_statements() {
        assert!(is_overlay_write(
            "INSERT OR REPLACE INTO _litewire_columns (table_name) VALUES ('t')"
        ));
        assert!(is_overlay_write(
            "DELETE FROM _litewire_columns WHERE x = 1"
        ));
        assert!(is_overlay_write(
            "CREATE TABLE IF NOT EXISTS _litewire_tables (x TEXT)"
        ));
        assert!(is_overlay_write("UPDATE _litewire_columns SET x = 1"));
        // A user statement and an information_schema emulation SELECT (which
        // only mentions the overlay inside a hidden-table filter) are not.
        assert!(!is_overlay_write("INSERT INTO posts (id) VALUES (1)"));
        assert!(!is_overlay_write(
            "SELECT name FROM sqlite_master WHERE name NOT LIKE '_litewire_%'"
        ));
    }
}
