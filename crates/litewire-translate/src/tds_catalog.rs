//! T-SQL (SQL Server) `sys.*` catalog views over the SQLite catalog.
//!
//! SQL Server clients introspect a database by selecting from the `sys.*`
//! system catalog views (and, for older tooling, the `INFORMATION_SCHEMA`
//! views and the `sp_columns` family of stored procedures). drizzle-kit's
//! MSSQL introspector, mssql-jdbc and Hibernate all read types from these
//! surfaces, so to report a column's real declared type (type fidelity,
//! [`crate::types`]) litewire has to answer them from the resolver rather
//! than from the collapsed SQLite affinity.
//!
//! This module mirrors [`crate::catalog`] (the `information_schema`
//! substitution) for T-SQL: it replaces a `sys.<view>` table reference
//! **inside the client's own query** with a derived table carrying that
//! view's SQL Server column names, so the client's projection, JOINs,
//! `WHERE`, `ORDER BY` and `LIMIT` all run unchanged against it. The
//! scalar functions `OBJECT_ID()`, `OBJECT_NAME()` and
//! `OBJECT_SCHEMA_NAME()` are rewritten to correlated subqueries over
//! `sqlite_master` so the common `WHERE c.object_id = OBJECT_ID('t')` form
//! resolves.
//!
//! # Type fidelity
//!
//! Every object's `object_id` is its `sqlite_master.rowid`, so `OBJECT_ID()`
//! / `OBJECT_NAME()` round-trip without a reverse name hash. `sys.columns`
//! maps each column's resolved declared type (design §6.3, implemented in
//! SQL here as it is for MySQL in [`crate::catalog`]) to a SQL Server
//! `system_type_id` / `user_type_id` plus `max_length` / `precision` /
//! `scale`; `sys.types` maps those ids back to the type name a client joins
//! for. Catalog integer columns (`object_id`, `system_type_id`,
//! `max_length`, …) are `CAST(.. AS INTEGER)` so the TDS COLMETADATA path
//! reports them as scalar integers, not strings (the same Turso
//! prepared-select guard [`crate::catalog`] documents).

use std::ops::ControlFlow;

use sqlparser::ast::{
    Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, ObjectName, Statement,
    TableAlias, TableFactor, VisitMut, VisitorMut,
};
use sqlparser::dialect::MsSqlDialect;
use sqlparser::parser::Parser;

use crate::TranslateError;
use crate::catalog::sql_str;

/// The one schema litewire reports for every object: SQL Server's default
/// `dbo` (`schema_id` 1, owned by principal 1).
const SCHEMA_NAME: &str = "dbo";

/// Placeholder table names spliced into the AST and replaced with the
/// emulation subquery after emission (see [`crate::catalog`] for the same
/// mechanism). The odd spelling keeps them from colliding with client SQL.
const PLACEHOLDER_PREFIX: &str = "__litewire_sys_";

/// A derived table over `sqlite_master` exposing `name`, `type` and `rowid`
/// (the `object_id`) for every user table and view. `sqlite_%` (SQLite's
/// own namespace) and `_litewire_%` (the type-fidelity overlay) are hidden,
/// matching [`crate::catalog`].
fn object_source(only: Option<&str>) -> String {
    let base = "SELECT name, type, rowid FROM sqlite_master \
                WHERE type IN ('table', 'view') \
                AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' \
                AND name NOT LIKE '\\_litewire\\_%' ESCAPE '\\'";
    match only {
        Some(t) => format!("({base} AND name = {} COLLATE NOCASE) AS m", sql_str(t)),
        None => format!("({base}) AS m"),
    }
}

/// SQLite expression recovering a column's declared type from its stored
/// `pragma_table_info.type`, stripping any affinity anchor — the same lookup
/// [`crate::catalog`] implements for MySQL. A bare affinity word (or empty
/// type) yields `''`, which [`effective_or_fallback`] routes to a
/// representative T-SQL type.
const EFFECTIVE_TYPE: &str = "(CASE \
    WHEN p.type = '' THEN '' \
    WHEN upper(p.type) IN ('INTEGER', 'REAL', 'TEXT', 'BLOB', 'NUMERIC') THEN '' \
    WHEN upper(p.type) LIKE 'TEXT %' THEN substr(p.type, 6) \
    WHEN upper(p.type) LIKE 'BLOB %' THEN substr(p.type, 6) \
    WHEN upper(p.type) LIKE 'REAL %' THEN substr(p.type, 6) \
    WHEN upper(p.type) LIKE 'INTEGER %' THEN substr(p.type, 9) \
    WHEN upper(p.type) LIKE 'NUMERIC %' THEN substr(p.type, 9) \
    ELSE p.type END)";

/// [`EFFECTIVE_TYPE`], or — for a bare storage affinity — a representative
/// T-SQL type with synthetic arguments so the rest of the pipeline parses it
/// uniformly: integer → `bigint`, real/numeric → `float`, text →
/// `nvarchar(max)`, blob/empty → `varbinary(max)`.
fn effective_or_fallback() -> String {
    format!(
        "CASE WHEN {EFFECTIVE_TYPE} = '' THEN (CASE \
         WHEN p.type = '' OR upper(p.type) = 'BLOB' THEN 'varbinary(max)' \
         WHEN upper(p.type) = 'INTEGER' THEN 'bigint' \
         WHEN upper(p.type) IN ('REAL', 'NUMERIC') THEN 'float' \
         ELSE 'nvarchar(max)' END) ELSE {EFFECTIVE_TYPE} END"
    )
}

/// A derived table `rc(object_id, table_name, column_id, col_name,
/// is_nullable, tname, sysid, max_length, prec, scl)` — one row per column of
/// the covered tables, with the resolved T-SQL type name / `system_type_id` /
/// length / precision / scale computed from the declared type.
///
/// Built as nested SELECTs (no CTE, so it composes as a `FROM` subquery on
/// every backend): innermost recovers the effective declared type, the middle
/// layers split off the base name and `(n[,s])` arguments, and the outer layer
/// maps the base name to SQL Server type metadata.
fn resolved_columns(only: Option<&str>) -> String {
    let src = object_source(only);
    let et2 = effective_or_fallback();

    // Level 0: object_id, ordinal, name, nullability, effective declared type.
    let inner = format!(
        "SELECT m.rowid AS object_id, m.name AS table_name, p.cid + 1 AS column_id, \
         p.name AS col_name, \
         (CASE WHEN p.\"notnull\" = 1 OR p.pk > 0 THEN 0 ELSE 1 END) AS is_nullable, \
         ({et2}) AS et \
         FROM {src} JOIN pragma_table_info(m.name) AS p"
    );

    // Level 1: base name + raw argument text.
    let mid = format!(
        "SELECT object_id, table_name, column_id, col_name, is_nullable, \
         lower(trim(CASE WHEN instr(et, '(') > 0 THEN substr(et, 1, instr(et, '(') - 1) \
           ELSE et END)) AS base, \
         trim(CASE WHEN instr(et, '(') > 0 AND instr(et, ')') > instr(et, '(') \
           THEN substr(et, instr(et, '(') + 1, instr(et, ')') - instr(et, '(') - 1) \
           ELSE '' END) AS args \
         FROM ({inner})"
    );

    // Level 2: numeric arguments.
    let mid2 = format!(
        "SELECT object_id, table_name, column_id, col_name, is_nullable, base, \
         (lower(args) = 'max') AS is_max, \
         CAST(CASE WHEN instr(args, ',') > 0 THEN substr(args, 1, instr(args, ',') - 1) \
           ELSE args END AS INTEGER) AS n, \
         CAST(CASE WHEN instr(args, ',') > 0 THEN substr(args, instr(args, ',') + 1) \
           ELSE '0' END AS INTEGER) AS scl \
         FROM ({mid})"
    );

    // Level 3: SQL Server type name, system_type_id, max_length, precision, scale.
    format!(
        "SELECT CAST(object_id AS INTEGER) AS object_id, table_name, \
         CAST(column_id AS INTEGER) AS column_id, col_name, \
         CAST(is_nullable AS INTEGER) AS is_nullable, \
         {TNAME} AS tname, CAST({SYSID} AS INTEGER) AS sysid, \
         CAST({MAXLEN} AS INTEGER) AS max_length, \
         CAST({PREC} AS INTEGER) AS prec, CAST({SCALE} AS INTEGER) AS scl \
         FROM ({mid2})"
    )
}

/// Base name → SQL Server type name.
const TNAME: &str = "CASE base \
    WHEN 'char' THEN 'char' WHEN 'character' THEN 'char' WHEN 'bpchar' THEN 'char' \
    WHEN 'nchar' THEN 'nchar' \
    WHEN 'varchar' THEN 'varchar' WHEN 'varchar2' THEN 'varchar' WHEN 'varying' THEN 'varchar' \
    WHEN 'nvarchar' THEN 'nvarchar' \
    WHEN 'text' THEN 'text' WHEN 'ntext' THEN 'ntext' \
    WHEN 'int' THEN 'int' WHEN 'integer' THEN 'int' WHEN 'int4' THEN 'int' \
    WHEN 'mediumint' THEN 'int' \
    WHEN 'bigint' THEN 'bigint' WHEN 'int8' THEN 'bigint' \
    WHEN 'smallint' THEN 'smallint' WHEN 'int2' THEN 'smallint' \
    WHEN 'tinyint' THEN 'tinyint' \
    WHEN 'bit' THEN 'bit' WHEN 'bool' THEN 'bit' WHEN 'boolean' THEN 'bit' \
    WHEN 'decimal' THEN 'decimal' WHEN 'dec' THEN 'decimal' WHEN 'fixed' THEN 'decimal' \
    WHEN 'numeric' THEN 'numeric' \
    WHEN 'float' THEN 'float' WHEN 'double' THEN 'float' \
    WHEN 'real' THEN 'real' \
    WHEN 'date' THEN 'date' WHEN 'time' THEN 'time' \
    WHEN 'datetime' THEN 'datetime' \
    WHEN 'datetime2' THEN 'datetime2' WHEN 'timestamp' THEN 'datetime2' \
    WHEN 'timestamptz' THEN 'datetime2' \
    WHEN 'smalldatetime' THEN 'smalldatetime' \
    WHEN 'binary' THEN 'binary' WHEN 'varbinary' THEN 'varbinary' WHEN 'image' THEN 'image' \
    WHEN 'uniqueidentifier' THEN 'uniqueidentifier' WHEN 'uuid' THEN 'uniqueidentifier' \
    WHEN 'json' THEN 'nvarchar' WHEN 'jsonb' THEN 'nvarchar' \
    WHEN 'money' THEN 'money' WHEN 'smallmoney' THEN 'smallmoney' \
    ELSE 'nvarchar' END";

/// Base name → SQL Server `system_type_id`.
const SYSID: &str = "CASE base \
    WHEN 'char' THEN 175 WHEN 'character' THEN 175 WHEN 'bpchar' THEN 175 \
    WHEN 'nchar' THEN 239 \
    WHEN 'varchar' THEN 167 WHEN 'varchar2' THEN 167 WHEN 'varying' THEN 167 \
    WHEN 'nvarchar' THEN 231 \
    WHEN 'text' THEN 35 WHEN 'ntext' THEN 99 \
    WHEN 'int' THEN 56 WHEN 'integer' THEN 56 WHEN 'int4' THEN 56 WHEN 'mediumint' THEN 56 \
    WHEN 'bigint' THEN 127 WHEN 'int8' THEN 127 \
    WHEN 'smallint' THEN 52 WHEN 'int2' THEN 52 \
    WHEN 'tinyint' THEN 48 \
    WHEN 'bit' THEN 104 WHEN 'bool' THEN 104 WHEN 'boolean' THEN 104 \
    WHEN 'decimal' THEN 106 WHEN 'dec' THEN 106 WHEN 'fixed' THEN 106 \
    WHEN 'numeric' THEN 108 \
    WHEN 'float' THEN 62 WHEN 'double' THEN 62 \
    WHEN 'real' THEN 59 \
    WHEN 'date' THEN 40 WHEN 'time' THEN 41 \
    WHEN 'datetime' THEN 61 \
    WHEN 'datetime2' THEN 42 WHEN 'timestamp' THEN 42 WHEN 'timestamptz' THEN 42 \
    WHEN 'smalldatetime' THEN 58 \
    WHEN 'binary' THEN 173 WHEN 'varbinary' THEN 165 WHEN 'image' THEN 34 \
    WHEN 'uniqueidentifier' THEN 36 WHEN 'uuid' THEN 36 \
    WHEN 'json' THEN 231 WHEN 'jsonb' THEN 231 \
    WHEN 'money' THEN 60 WHEN 'smallmoney' THEN 122 \
    ELSE 231 END";

/// Base name + args → `max_length` in bytes (`-1` for a MAX type), as SQL
/// Server reports it in `sys.columns`.
const MAXLEN: &str = "CASE \
    WHEN base IN ('char', 'character', 'bpchar', 'binary') \
      THEN (CASE WHEN is_max THEN -1 WHEN n <= 0 THEN 1 ELSE n END) \
    WHEN base = 'nchar' THEN (CASE WHEN is_max THEN -1 WHEN n <= 0 THEN 2 ELSE n * 2 END) \
    WHEN base IN ('varchar', 'varchar2', 'varying') \
      THEN (CASE WHEN is_max OR n <= 0 THEN -1 ELSE n END) \
    WHEN base = 'nvarchar' THEN (CASE WHEN is_max OR n <= 0 THEN -1 ELSE n * 2 END) \
    WHEN base = 'varbinary' THEN (CASE WHEN is_max OR n <= 0 THEN -1 ELSE n END) \
    WHEN base IN ('json', 'jsonb') THEN -1 \
    WHEN base IN ('text', 'ntext', 'image') THEN 16 \
    WHEN base IN ('int', 'integer', 'int4', 'mediumint') THEN 4 \
    WHEN base IN ('bigint', 'int8') THEN 8 \
    WHEN base IN ('smallint', 'int2') THEN 2 \
    WHEN base = 'tinyint' THEN 1 \
    WHEN base IN ('bit', 'bool', 'boolean') THEN 1 \
    WHEN base IN ('decimal', 'numeric', 'dec', 'fixed') \
      THEN (CASE WHEN (CASE WHEN n <= 0 THEN 18 ELSE n END) <= 9 THEN 5 \
                 WHEN (CASE WHEN n <= 0 THEN 18 ELSE n END) <= 19 THEN 9 \
                 WHEN (CASE WHEN n <= 0 THEN 18 ELSE n END) <= 28 THEN 13 ELSE 17 END) \
    WHEN base IN ('float', 'double') THEN 8 \
    WHEN base = 'real' THEN 4 \
    WHEN base = 'date' THEN 3 \
    WHEN base = 'time' THEN 5 \
    WHEN base IN ('datetime', 'datetime2', 'timestamp', 'timestamptz') THEN 8 \
    WHEN base = 'smalldatetime' THEN 4 \
    WHEN base = 'money' THEN 8 WHEN base = 'smallmoney' THEN 4 \
    WHEN base IN ('uniqueidentifier', 'uuid') THEN 16 \
    ELSE -1 END";

/// Base name + args → `precision`.
const PREC: &str = "CASE \
    WHEN base IN ('decimal', 'numeric', 'dec', 'fixed') THEN (CASE WHEN n <= 0 THEN 18 ELSE n END) \
    WHEN base IN ('int', 'integer', 'int4', 'mediumint') THEN 10 \
    WHEN base IN ('bigint', 'int8') THEN 19 \
    WHEN base IN ('smallint', 'int2') THEN 5 \
    WHEN base = 'tinyint' THEN 3 \
    WHEN base IN ('bit', 'bool', 'boolean') THEN 1 \
    WHEN base IN ('float', 'double') THEN 53 \
    WHEN base = 'real' THEN 24 \
    WHEN base = 'money' THEN 19 WHEN base = 'smallmoney' THEN 10 \
    ELSE 0 END";

/// Base name + args → `scale`.
const SCALE: &str = "CASE \
    WHEN base IN ('decimal', 'numeric', 'dec', 'fixed') THEN scl \
    WHEN base IN ('money', 'smallmoney') THEN 4 \
    WHEN base IN ('time', 'datetime2', 'timestamp', 'timestamptz') THEN 7 \
    WHEN base = 'datetime' THEN 3 \
    ELSE 0 END";

// ── sys.* view builders ──────────────────────────────────────────────────────

/// `sys.schemas`: the single `dbo` schema.
fn schemas_rows() -> String {
    format!(
        "SELECT '{SCHEMA_NAME}' AS name, CAST(1 AS INTEGER) AS schema_id, CAST(1 AS INTEGER) AS principal_id"
    )
}

/// `sys.database_principals`: the single `dbo` owner.
fn database_principals_rows() -> String {
    format!(
        "SELECT '{SCHEMA_NAME}' AS name, CAST(1 AS INTEGER) AS principal_id, 'S' AS type, \
         'SQL_USER' AS type_desc, CAST(1 AS INTEGER) AS is_fixed_role, \
         CAST(1 AS INTEGER) AS owning_principal_id"
    )
}

/// `object_id`/`name`/`schema_id`/`type` rows for tables, views, or both.
fn objects_rows(kinds: &str) -> String {
    format!(
        "SELECT CAST(m.rowid AS INTEGER) AS object_id, m.name AS name, \
         CAST(1 AS INTEGER) AS schema_id, \
         CASE m.type WHEN 'view' THEN 'V' ELSE 'U' END AS type, \
         CASE m.type WHEN 'view' THEN 'VIEW' ELSE 'USER_TABLE' END AS type_desc, \
         CAST(0 AS INTEGER) AS is_ms_shipped, CAST(1 AS INTEGER) AS principal_id, \
         CAST(0 AS INTEGER) AS parent_object_id \
         FROM {} WHERE m.type IN ({kinds})",
        object_source(None)
    )
}

/// `sys.tables`.
fn tables_rows() -> String {
    objects_rows("'table'")
}

/// `sys.views`.
fn views_rows() -> String {
    objects_rows("'view'")
}

/// `sys.objects`: tables and views.
fn objects_all_rows() -> String {
    objects_rows("'table', 'view'")
}

/// `sys.columns` (and `sys.all_columns`): one row per column, type-faithful.
fn columns_rows() -> String {
    format!(
        "SELECT object_id, column_id, col_name AS name, \
         sysid AS system_type_id, sysid AS user_type_id, \
         CAST(max_length AS INTEGER) AS max_length, \
         CAST(prec AS INTEGER) AS precision, CAST(scl AS INTEGER) AS scale, \
         is_nullable, CAST(0 AS INTEGER) AS is_identity, CAST(0 AS INTEGER) AS is_computed, \
         CAST(NULL AS TEXT) AS collation_name, CAST(0 AS INTEGER) AS default_object_id, \
         CAST(0 AS INTEGER) AS rule_object_id, CAST(0 AS INTEGER) AS is_rowguidcol, \
         CAST(0 AS INTEGER) AS is_filestream \
         FROM ({})",
        resolved_columns(None)
    )
}

/// The built-in SQL Server scalar types this emulation can report, as
/// `(name, system_type_id, max_length, precision, scale)`.
const BUILTIN_TYPES: &[(&str, i32, i32, i32, i32)] = &[
    ("char", 175, 8000, 0, 0),
    ("nchar", 239, 8000, 0, 0),
    ("varchar", 167, -1, 0, 0),
    ("nvarchar", 231, -1, 0, 0),
    ("text", 35, 16, 0, 0),
    ("ntext", 99, 16, 0, 0),
    ("int", 56, 4, 10, 0),
    ("bigint", 127, 8, 19, 0),
    ("smallint", 52, 2, 5, 0),
    ("tinyint", 48, 1, 3, 0),
    ("bit", 104, 1, 1, 0),
    ("decimal", 106, 17, 38, 0),
    ("numeric", 108, 17, 38, 0),
    ("real", 59, 4, 24, 0),
    ("float", 62, 8, 53, 0),
    ("money", 60, 8, 19, 4),
    ("smallmoney", 122, 4, 10, 4),
    ("date", 40, 3, 10, 0),
    ("time", 41, 5, 16, 7),
    ("datetime", 61, 8, 23, 3),
    ("datetime2", 42, 8, 27, 7),
    ("smalldatetime", 58, 4, 16, 0),
    ("binary", 173, 8000, 0, 0),
    ("varbinary", 165, -1, 0, 0),
    ("image", 34, 16, 0, 0),
    ("uniqueidentifier", 36, 16, 0, 0),
    ("sql_variant", 98, 8016, 0, 0),
    ("xml", 241, -1, 0, 0),
];

/// `sys.types`: the built-in scalar types, keyed by `system_type_id` /
/// `user_type_id` (equal, for built-ins) so `sys.columns JOIN sys.types`
/// resolves to the type name.
fn types_rows() -> String {
    let mut rows = String::new();
    for (i, (name, id, maxlen, prec, scale)) in BUILTIN_TYPES.iter().enumerate() {
        if i == 0 {
            rows.push_str(&format!(
                "SELECT '{name}' AS name, CAST({id} AS INTEGER) AS system_type_id, \
                 CAST({id} AS INTEGER) AS user_type_id, CAST({maxlen} AS INTEGER) AS max_length, \
                 CAST({prec} AS INTEGER) AS precision, CAST({scale} AS INTEGER) AS scale, \
                 CAST(1 AS INTEGER) AS is_nullable, CAST(0 AS INTEGER) AS is_user_defined, \
                 CAST(4 AS INTEGER) AS schema_id, CAST(NULL AS TEXT) AS collation_name, \
                 CAST(0 AS INTEGER) AS is_table_type, CAST(0 AS INTEGER) AS is_assembly_type, \
                 CAST(0 AS INTEGER) AS default_object_id, CAST(0 AS INTEGER) AS rule_object_id"
            ));
        } else {
            rows.push_str(&format!(
                " UNION ALL SELECT '{name}', {id}, {id}, {maxlen}, {prec}, {scale}, 1, 0, 4, \
                 NULL, 0, 0, 0, 0"
            ));
        }
    }
    rows
}

/// `sys.identity_columns`: empty — litewire strips `IDENTITY` on create.
fn identity_columns_rows() -> String {
    "SELECT CAST(NULL AS INTEGER) AS object_id, CAST(NULL AS INTEGER) AS column_id, \
     CAST(NULL AS TEXT) AS name, CAST(NULL AS INTEGER) AS seed_value, \
     CAST(NULL AS INTEGER) AS increment_value, CAST(NULL AS INTEGER) AS last_value WHERE 0"
        .to_string()
}

/// `sys.computed_columns`: empty — SQLite computed columns are not introspected here.
fn computed_columns_rows() -> String {
    "SELECT CAST(NULL AS INTEGER) AS object_id, CAST(NULL AS INTEGER) AS column_id, \
     CAST(NULL AS TEXT) AS name, CAST(NULL AS TEXT) AS definition, \
     CAST(0 AS INTEGER) AS is_persisted WHERE 0"
        .to_string()
}

/// `sys.foreign_keys`: one row per foreign key, from `pragma_foreign_key_list`.
fn foreign_keys_rows() -> String {
    format!(
        "SELECT CAST(m.rowid AS INTEGER) AS object_id, \
         (m.name || '_fk_' || f.id) AS name, CAST(m.rowid AS INTEGER) AS parent_object_id, \
         CAST((SELECT r.rowid FROM sqlite_master r WHERE r.name = f.\"table\" COLLATE NOCASE) \
           AS INTEGER) AS referenced_object_id, \
         f.on_delete AS delete_referential_action_desc, \
         f.on_update AS update_referential_action_desc \
         FROM {} JOIN pragma_foreign_key_list(m.name) AS f WHERE f.seq = 0",
        object_source(None)
    )
}

/// `sys.foreign_key_columns`: one row per foreign key column.
fn foreign_key_columns_rows() -> String {
    format!(
        "SELECT CAST(m.rowid AS INTEGER) AS constraint_object_id, \
         CAST(f.seq + 1 AS INTEGER) AS constraint_column_id, \
         CAST(m.rowid AS INTEGER) AS parent_object_id, \
         CAST((SELECT pc.cid + 1 FROM pragma_table_info(m.name) AS pc WHERE pc.name = f.\"from\") \
           AS INTEGER) AS parent_column_id, \
         CAST((SELECT r.rowid FROM sqlite_master r WHERE r.name = f.\"table\" COLLATE NOCASE) \
           AS INTEGER) AS referenced_object_id, \
         CAST(1 AS INTEGER) AS referenced_column_id \
         FROM {} JOIN pragma_foreign_key_list(m.name) AS f",
        object_source(None)
    )
}

/// `sys.indexes`: one row per index, from `pragma_index_list`.
fn indexes_rows() -> String {
    format!(
        "SELECT CAST(m.rowid AS INTEGER) AS object_id, CAST(il.seq + 1 AS INTEGER) AS index_id, \
         il.name AS name, (1 - il.\"unique\") AS is_unique_not, \
         il.\"unique\" AS is_unique, \
         CASE il.origin WHEN 'pk' THEN 1 ELSE 0 END AS is_primary_key, \
         CAST(2 AS INTEGER) AS type, 'NONCLUSTERED' AS type_desc \
         FROM {} JOIN pragma_index_list(m.name) AS il",
        object_source(None)
    )
}

/// `sys.index_columns`: one row per index column, from `pragma_index_info`.
fn index_columns_rows() -> String {
    format!(
        "SELECT CAST(m.rowid AS INTEGER) AS object_id, CAST(il.seq + 1 AS INTEGER) AS index_id, \
         CAST((SELECT pc.cid + 1 FROM pragma_table_info(m.name) AS pc WHERE pc.name = ii.name) \
           AS INTEGER) AS column_id, \
         CAST(ii.seqno + 1 AS INTEGER) AS key_ordinal, CAST(0 AS INTEGER) AS is_descending_key \
         FROM {} JOIN pragma_index_list(m.name) AS il \
         JOIN pragma_index_info(il.name) AS ii",
        object_source(None)
    )
}

/// `sys.sql_modules`: the view definitions.
fn sql_modules_rows() -> String {
    format!(
        "SELECT CAST(m.rowid AS INTEGER) AS object_id, \
         (SELECT sql FROM sqlite_master s WHERE s.name = m.name) AS definition \
         FROM {} WHERE m.type = 'view'",
        object_source(None)
    )
}

/// `sys.check_constraints`: empty — SQLite keeps CHECK clauses only inside
/// the table's CREATE text.
fn check_constraints_rows() -> String {
    "SELECT CAST(NULL AS INTEGER) AS object_id, CAST(NULL AS TEXT) AS name, \
     CAST(NULL AS INTEGER) AS parent_object_id, CAST(NULL AS INTEGER) AS parent_column_id, \
     CAST(NULL AS TEXT) AS definition WHERE 0"
        .to_string()
}

/// `sys.default_constraints`: empty — column defaults are not surfaced as
/// named constraints here.
fn default_constraints_rows() -> String {
    "SELECT CAST(NULL AS INTEGER) AS object_id, CAST(NULL AS TEXT) AS name, \
     CAST(NULL AS INTEGER) AS parent_object_id, CAST(NULL AS INTEGER) AS parent_column_id, \
     CAST(NULL AS TEXT) AS definition WHERE 0"
        .to_string()
}

/// `sys.extended_properties`: empty.
fn extended_properties_rows() -> String {
    "SELECT CAST(NULL AS INTEGER) AS class, CAST(NULL AS INTEGER) AS major_id, \
     CAST(NULL AS INTEGER) AS minor_id, CAST(NULL AS TEXT) AS name, CAST(NULL AS TEXT) AS value \
     WHERE 0"
        .to_string()
}

/// A `sys.<view>` emulation: its canonical name and the builder that produces
/// its row-source SQL.
type Emulation = (&'static str, fn() -> String);

/// The emulation builder for `sys.<view>`, if there is one.
fn emulation_for(view: &str) -> Option<Emulation> {
    let f: Emulation = match view.to_ascii_lowercase().as_str() {
        "schemas" => ("schemas", schemas_rows),
        "database_principals" => ("database_principals", database_principals_rows),
        "tables" => ("tables", tables_rows),
        "views" => ("views", views_rows),
        "objects" => ("objects", objects_all_rows),
        "columns" => ("columns", columns_rows),
        "all_columns" => ("all_columns", columns_rows),
        "types" => ("types", types_rows),
        "identity_columns" => ("identity_columns", identity_columns_rows),
        "computed_columns" => ("computed_columns", computed_columns_rows),
        "foreign_keys" => ("foreign_keys", foreign_keys_rows),
        "foreign_key_columns" => ("foreign_key_columns", foreign_key_columns_rows),
        "indexes" => ("indexes", indexes_rows),
        "index_columns" => ("index_columns", index_columns_rows),
        "sql_modules" => ("sql_modules", sql_modules_rows),
        "check_constraints" => ("check_constraints", check_constraints_rows),
        "default_constraints" => ("default_constraints", default_constraints_rows),
        "extended_properties" => ("extended_properties", extended_properties_rows),
        _ => return None,
    };
    Some(f)
}

// ── sp_columns (ODBC SQLColumns) ─────────────────────────────────────────────

/// The `sp_columns` / `sp_columns_100` / `sp_columns_170` result set for one
/// table, with the type name, precision, length and scale rendered from the
/// resolver. mssql-jdbc and Hibernate read `TYPE_NAME`, `PRECISION`, `LENGTH`,
/// `SCALE` and `NULLABLE` from here.
///
/// `DATA_TYPE` carries the ODBC SQL type code; it is approximate for the
/// less-common types (clients key off `TYPE_NAME`).
pub(crate) fn sp_columns_sql(table: &str) -> String {
    format!(
        "SELECT 'litewire' AS TABLE_QUALIFIER, '{SCHEMA_NAME}' AS TABLE_OWNER, \
         table_name AS TABLE_NAME, col_name AS COLUMN_NAME, \
         CAST({ODBC_DATA_TYPE} AS INTEGER) AS DATA_TYPE, tname AS TYPE_NAME, \
         CAST({SP_PRECISION} AS INTEGER) AS PRECISION, \
         CAST({SP_LENGTH} AS INTEGER) AS LENGTH, \
         CAST(scl AS INTEGER) AS SCALE, CAST(10 AS INTEGER) AS RADIX, \
         CAST(is_nullable AS INTEGER) AS NULLABLE, CAST(NULL AS TEXT) AS REMARKS, \
         CAST(NULL AS TEXT) AS COLUMN_DEF, CAST({ODBC_DATA_TYPE} AS INTEGER) AS SQL_DATA_TYPE, \
         CAST(NULL AS INTEGER) AS SQL_DATETIME_SUB, CAST({SP_LENGTH} AS INTEGER) AS CHAR_OCTET_LENGTH, \
         CAST(column_id AS INTEGER) AS ORDINAL_POSITION, \
         CASE WHEN is_nullable = 1 THEN 'YES' ELSE 'NO' END AS IS_NULLABLE, \
         CAST(sysid AS INTEGER) AS SS_DATA_TYPE \
         FROM ({}) ORDER BY column_id",
        resolved_columns(Some(table))
    )
}

/// `PRECISION` / `COLUMN_SIZE`: the display size — character length for
/// strings, numeric precision for numbers, byte length otherwise.
const SP_PRECISION: &str = "CASE \
    WHEN tname IN ('char', 'varchar', 'binary', 'varbinary') \
      THEN (CASE WHEN max_length < 0 THEN 2147483647 ELSE max_length END) \
    WHEN tname IN ('nchar', 'nvarchar') \
      THEN (CASE WHEN max_length < 0 THEN 1073741823 ELSE max_length / 2 END) \
    WHEN tname IN ('decimal', 'numeric', 'int', 'bigint', 'smallint', 'tinyint', 'bit', \
                   'float', 'real', 'money', 'smallmoney') THEN prec \
    ELSE max_length END";

/// `LENGTH` / `CHAR_OCTET_LENGTH`: the byte length.
const SP_LENGTH: &str = "CASE WHEN max_length < 0 THEN 2147483647 ELSE max_length END";

/// `DATA_TYPE`: the ODBC SQL type code (approximate; clients key on `TYPE_NAME`).
const ODBC_DATA_TYPE: &str = "CASE tname \
    WHEN 'char' THEN 1 WHEN 'varchar' THEN 12 WHEN 'text' THEN -1 \
    WHEN 'nchar' THEN -8 WHEN 'nvarchar' THEN -9 WHEN 'ntext' THEN -10 \
    WHEN 'int' THEN 4 WHEN 'bigint' THEN -5 WHEN 'smallint' THEN 5 WHEN 'tinyint' THEN -6 \
    WHEN 'bit' THEN -7 \
    WHEN 'decimal' THEN 3 WHEN 'numeric' THEN 2 \
    WHEN 'float' THEN 6 WHEN 'real' THEN 7 \
    WHEN 'money' THEN 3 WHEN 'smallmoney' THEN 3 \
    WHEN 'date' THEN 91 WHEN 'time' THEN 92 \
    WHEN 'datetime' THEN 93 WHEN 'datetime2' THEN 93 WHEN 'smalldatetime' THEN 93 \
    WHEN 'binary' THEN -2 WHEN 'varbinary' THEN -3 WHEN 'image' THEN -4 \
    WHEN 'uniqueidentifier' THEN -11 \
    ELSE 12 END";

// ── Substitution ─────────────────────────────────────────────────────────────

/// Cheap pre-check: could `sql` reference the T-SQL catalog at all?
pub(crate) fn mentions_sys_catalog(sql: &str) -> bool {
    let lower = sql.to_ascii_lowercase();
    lower.contains("sys.")
        || lower.contains("object_id")
        || lower.contains("object_name")
        || lower.contains("object_schema_name")
}

/// Unquoted text of each part of an object name.
fn name_parts(name: &ObjectName) -> Vec<&str> {
    name.0
        .iter()
        .filter_map(|p| p.as_ident().map(|i| i.value.as_str()))
        .collect()
}

/// Replaces `sys.<view>` table references with placeholders.
struct SysSubstitute {
    found: Vec<(String, String)>,
}

impl VisitorMut for SysSubstitute {
    type Break = TranslateError;

    fn pre_visit_table_factor(&mut self, tf: &mut TableFactor) -> ControlFlow<Self::Break> {
        let TableFactor::Table {
            name, alias, args, ..
        } = tf
        else {
            return ControlFlow::Continue(());
        };
        let parts = name_parts(name);
        let [schema, view] = parts.as_slice() else {
            return ControlFlow::Continue(());
        };
        if !schema.eq_ignore_ascii_case("sys") || args.is_some() {
            return ControlFlow::Continue(());
        }
        let Some((canonical, build)) = emulation_for(view) else {
            // A sys.* view litewire does not emulate: leave it for SQLite to
            // reject, rather than silently returning unrelated rows.
            return ControlFlow::Continue(());
        };
        let placeholder = format!("{PLACEHOLDER_PREFIX}{canonical}");
        if !self.found.iter().any(|(p, _)| *p == placeholder) {
            self.found.push((placeholder.clone(), build()));
        }
        *name = ObjectName::from(vec![Ident::new(placeholder)]);
        if alias.is_none() {
            *alias = Some(TableAlias {
                name: Ident::new(canonical),
                columns: vec![],
            });
        }
        ControlFlow::Continue(())
    }
}

/// Parse a single scalar expression (wrapped in a throwaway SELECT).
fn parse_scalar_expr(sql: &str) -> Result<Expr, TranslateError> {
    use sqlparser::ast::{SelectItem, SetExpr};
    let wrapper = format!("SELECT {sql} AS __x");
    let mut stmts = Parser::parse_sql(&MsSqlDialect {}, &wrapper)
        .map_err(|e| TranslateError::Parse(format!("in OBJECT_* rewrite: {e}")))?;
    let [Statement::Query(q)] = stmts.as_mut_slice() else {
        return Err(TranslateError::Unsupported(
            "OBJECT_* rewrite produced a non-query".into(),
        ));
    };
    let SetExpr::Select(select) = q.body.as_mut() else {
        return Err(TranslateError::Unsupported(
            "OBJECT_* rewrite produced a non-select".into(),
        ));
    };
    match select.projection.first() {
        Some(SelectItem::ExprWithAlias { expr, .. }) => Ok(expr.clone()),
        _ => Err(TranslateError::Unsupported(
            "OBJECT_* rewrite lost its expression".into(),
        )),
    }
}

/// The single unnamed argument of a scalar function call, as SQL text.
fn single_arg_text(args: &FunctionArguments) -> Option<String> {
    let FunctionArguments::List(list) = args else {
        return None;
    };
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(e))] = list.args.as_slice() else {
        return None;
    };
    Some(e.to_string())
}

/// Rewrites `OBJECT_ID()` / `OBJECT_NAME()` / `OBJECT_SCHEMA_NAME()` to
/// correlated subqueries over `sqlite_master` (object_id == rowid).
struct ObjectFns {
    err: Option<TranslateError>,
}

impl VisitorMut for ObjectFns {
    type Break = ();

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        let Expr::Function(f) = expr else {
            return ControlFlow::Continue(());
        };
        let fname = f.name.to_string().to_ascii_lowercase();
        let replacement = match fname.as_str() {
            "object_id" => single_arg_text(&f.args).map(|arg| {
                format!(
                    "(SELECT m.rowid FROM sqlite_master m \
                     WHERE m.name = {arg} COLLATE NOCASE AND m.type IN ('table', 'view'))"
                )
            }),
            "object_name" => single_arg_text(&f.args)
                .map(|arg| format!("(SELECT m.name FROM sqlite_master m WHERE m.rowid = {arg})")),
            "object_schema_name" => Some(format!("'{SCHEMA_NAME}'")),
            _ => None,
        };
        if let Some(sql) = replacement {
            match parse_scalar_expr(&sql) {
                Ok(e) => *expr = e,
                Err(e) => self.err = Some(e),
            }
        }
        ControlFlow::Continue(())
    }
}

/// Replace every emulated `sys.<view>` reference in `stmt` with a placeholder
/// table, and rewrite `OBJECT_*()` scalar functions.
///
/// Returns the `(placeholder, emulation SQL)` pairs [`crate::catalog::splice`]
/// needs after the statement is emitted; empty when the statement touches no
/// emulated `sys.*` view.
///
/// # Errors
///
/// [`TranslateError`] if an `OBJECT_*()` rewrite cannot be parsed back.
pub(crate) fn substitute_sys_catalog(
    stmt: &mut Statement,
) -> Result<Vec<(String, String)>, TranslateError> {
    let mut sub = SysSubstitute { found: Vec::new() };
    if let ControlFlow::Break(e) = stmt.visit(&mut sub) {
        return Err(e);
    }
    let mut fns = ObjectFns { err: None };
    let _ = stmt.visit(&mut fns);
    if let Some(e) = fns.err {
        return Err(e);
    }
    Ok(sub.found)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlparser::dialect::SQLiteDialect;

    /// The generated SQL parses as exactly one SQLite statement.
    fn assert_single_statement(sql: &str) {
        let stmts = Parser::parse_sql(&SQLiteDialect {}, sql)
            .unwrap_or_else(|e| panic!("generated SQL does not parse ({e}): {sql}"));
        assert_eq!(stmts.len(), 1, "expected one statement: {sql}");
    }

    #[test]
    fn columns_emulation_parses() {
        assert_single_statement(&columns_rows());
        assert_single_statement(&types_rows());
        assert_single_statement(&sp_columns_sql("thetable"));
    }

    #[test]
    fn every_emulation_parses() {
        for view in [
            "schemas",
            "database_principals",
            "tables",
            "views",
            "objects",
            "columns",
            "all_columns",
            "types",
            "identity_columns",
            "computed_columns",
            "foreign_keys",
            "foreign_key_columns",
            "indexes",
            "index_columns",
            "sql_modules",
            "check_constraints",
            "default_constraints",
            "extended_properties",
        ] {
            let (_, build) = emulation_for(view).unwrap_or_else(|| panic!("no emulation: {view}"));
            assert_single_statement(&build());
        }
    }

    #[test]
    fn sp_columns_table_name_is_quoted() {
        let sql = sp_columns_sql("o'brien");
        assert!(sql.contains("'o''brien'"), "{sql}");
    }

    #[test]
    fn mentions_sys_catalog_detects() {
        assert!(mentions_sys_catalog("SELECT * FROM sys.columns"));
        assert!(mentions_sys_catalog("SELECT OBJECT_ID('t')"));
        assert!(!mentions_sys_catalog("SELECT * FROM posts"));
    }

    fn substitute(sql: &str) -> (Statement, Vec<(String, String)>) {
        let mut stmt = Parser::parse_sql(&MsSqlDialect {}, sql)
            .unwrap()
            .pop()
            .unwrap();
        let found = substitute_sys_catalog(&mut stmt).unwrap();
        (stmt, found)
    }

    #[test]
    fn substitutes_sys_columns_join_types() {
        let (stmt, found) = substitute(
            "SELECT c.name, t.name FROM sys.columns c \
             JOIN sys.types t ON c.user_type_id = t.user_type_id",
        );
        let rendered = stmt.to_string();
        assert!(rendered.contains("__litewire_sys_columns"), "{rendered}");
        assert!(rendered.contains("__litewire_sys_types"), "{rendered}");
        assert_eq!(found.len(), 2);
    }

    #[test]
    fn rewrites_object_id() {
        let (stmt, _) =
            substitute("SELECT 1 FROM sys.columns c WHERE c.object_id = OBJECT_ID('t')");
        let rendered = stmt.to_string();
        assert!(rendered.contains("sqlite_master"), "{rendered}");
        assert!(rendered.contains("'t'"), "{rendered}");
        assert!(
            !rendered.to_ascii_uppercase().contains("OBJECT_ID("),
            "{rendered}"
        );
    }

    #[test]
    fn unemulated_sys_view_is_left_alone() {
        let (stmt, found) = substitute("SELECT * FROM sys.dm_os_waits");
        assert!(found.is_empty());
        assert!(stmt.to_string().contains("sys.dm_os_waits"));
    }

    #[test]
    fn translate_substitutes_and_splices_sys_schemas() {
        let r = crate::translate(
            "SELECT s.name AS schema_name FROM sys.schemas s",
            crate::Dialect::TDS,
        )
        .unwrap();
        let sql = match &r[0] {
            crate::TranslateResult::Sql(s) => s.clone(),
            other => panic!("expected Sql, got {other:?}"),
        };
        assert!(!sql.contains("sys.schemas"), "sys.schemas survived: {sql}");
        assert!(sql.contains("dbo"), "emulation not spliced: {sql}");
    }

    #[test]
    fn translate_sys_columns_join_types() {
        let r = crate::translate(
            "SELECT c.name, t.name FROM sys.columns c \
             JOIN sys.types t ON c.user_type_id = t.user_type_id \
             WHERE c.object_id = OBJECT_ID('t')",
            crate::Dialect::TDS,
        )
        .unwrap();
        let sql = match &r[0] {
            crate::TranslateResult::Sql(s) => s.clone(),
            other => panic!("expected Sql, got {other:?}"),
        };
        assert!(!sql.contains("sys.columns"), "sys.columns survived: {sql}");
        assert!(!sql.contains("sys.types"), "sys.types survived: {sql}");
        assert!(
            !sql.to_ascii_uppercase().contains("OBJECT_ID("),
            "OBJECT_ID survived: {sql}"
        );
    }
}
