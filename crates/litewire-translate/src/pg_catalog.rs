//! PostgreSQL-shaped views of the SQLite catalog (`pg_catalog`).
//!
//! A stock PostgreSQL driver or ORM introspects the server with `pg_catalog`
//! queries the moment it connects (Npgsql loads `pg_type`; Rails reads
//! `pg_type`, `pg_attribute`, `pg_class`; SQLAlchemy and `psql` read
//! `pg_class`/`pg_namespace`). This module answers them the same way
//! [`crate::catalog`] answers `information_schema` for MySQL: a reference to a
//! `pg_catalog` relation **inside the client's own query** is replaced by a
//! derived table carrying PostgreSQL's real column names, built over
//! `sqlite_master` / `pragma_table_info`. The client's own projection, joins,
//! `WHERE` and `ORDER BY` then run unchanged against it.
//!
//! # Identity
//!
//! Object identifiers are stable and derived from `sqlite_master.rowid`:
//! a table, view or index is `rowid + 16384`; the primary-key index SQLite
//! does not materialise for a rowid-alias key, and the constraints, live at
//! fixed offsets above that (see [`IDX_PK_OFFSET`], [`CON_PK_OFFSET`],
//! [`CON_FK_OFFSET`]). Every table lives in schema `public` (oid 2200).
//!
//! # Types
//!
//! Column types come from the type-fidelity resolver, **overlay first**
//! (`catalog::effective_type`, the SQL form of [`crate::types::resolve`]): the
//! `_litewire_columns` overlay row if any, else the declared type in
//! `pragma_table_info` with the affinity anchor stripped, else the bare
//! affinity fallback. So a declared `character varying(255)` or
//! `numeric(10,2)` survives on a backend (Turso) whose own pragma drops the
//! width. The resolved declared text is mapped to a PostgreSQL type oid and
//! `atttypmod` ([`TYPE_NAME_OIDS`] mirrors the resolver's base-name grammar and
//! is checked against [`crate::types::parse_declared`] by a test), and
//! `format_type(atttypid, atttypmod)` renders it back.
//!
//! # Functions and casts
//!
//! `format_type`, `pg_get_expr`, `pg_get_constraintdef`, `pg_get_indexdef`,
//! `current_schema()`, `current_database()`, `version()`, `current_setting`,
//! `obj_description`/`col_description`, `pg_table_is_visible`, `x::regclass`,
//! `ANY (ARRAY[...])`, `::name`-style casts and friends are rewritten in the
//! AST (see [`Pass`]).
//!
//! # What is not emulated
//!
//! See the list on [`RELATIONS`]: relations absent there are an explicit error,
//! never an empty or unrelated result. Several are present but empty
//! (`pg_enum`, `pg_range`, `pg_description`, ...) because a client needs the
//! relation to exist, not to hold rows.

use std::ops::ControlFlow;

use sqlparser::ast::{
    BinaryOperator, CastKind, DataType, Expr, Function, FunctionArg, FunctionArgExpr,
    FunctionArguments, Ident, ObjectName, Statement, TableAlias, TableFactor, Value, VisitMut,
    VisitorMut,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;

use crate::TranslateError;
use crate::catalog::{effective_type, sql_str};
use crate::pg_guc;

/// Marker comment at the head of every emulation subquery. A wire frontend uses
/// it to recognise a catalog result (whose boolean-valued columns SQLite holds
/// as `0`/`1`) -- see [`bool_columns`].
pub const CATALOG_MARKER: &str = "/*litewire:pg_catalog*/";

/// The one schema every table lives in.
const SCHEMA: &str = "public";
/// What `current_database()` reports (the same value MySQL's `DATABASE()` has).
const DATABASE: &str = "main";
/// The one role.
const ROLE: &str = "litewire";

/// `oid` of the `public` namespace.
const NS_PUBLIC: i64 = 2200;
/// `oid` of `pg_catalog`.
const NS_CATALOG: i64 = 11;

/// Offset of the synthesised primary-key *index* of a rowid-alias key.
pub const IDX_PK_OFFSET: i64 = 16_777_216;
/// Offset of a table's primary-key *constraint*.
pub const CON_PK_OFFSET: i64 = 33_554_432;
/// Offset of foreign-key constraints (`+ rowid * 64 + fk id`).
pub const CON_FK_OFFSET: i64 = 50_331_648;

/// Relation names a statement may reference (`pg_catalog.<name>` or bare).
///
/// Implemented from `sqlite_master` / pragmas: `pg_class`, `pg_namespace`,
/// `pg_attribute`, `pg_attrdef`, `pg_type`, `pg_index`, `pg_constraint`
/// (primary and foreign keys), `pg_tables`, `pg_views`, `pg_indexes`,
/// `pg_database`, `pg_roles`/`pg_authid`/`pg_user`, `pg_settings`.
///
/// Present but empty (the relation exists with its real columns, no rows):
/// `pg_enum`, `pg_range`, `pg_description`, `pg_proc`, `pg_extension`,
/// `pg_inherits`, `pg_depend`, `pg_sequence`.
///
/// Not emulated: unique/check constraints in `pg_constraint`, index columns in
/// `pg_attribute`, `pg_am`, `pg_collation`, `pg_trigger`, `pg_stat_*`, ...
pub const RELATIONS: &[&str] = &[
    "pg_class",
    "pg_namespace",
    "pg_attribute",
    "pg_attrdef",
    "pg_type",
    "pg_index",
    "pg_constraint",
    "pg_tables",
    "pg_views",
    "pg_indexes",
    "pg_database",
    "pg_roles",
    "pg_authid",
    "pg_user",
    "pg_settings",
    "pg_enum",
    "pg_range",
    "pg_description",
    "pg_proc",
    "pg_extension",
    "pg_inherits",
    "pg_depend",
    "pg_sequence",
];

// ── SQL fragments ───────────────────────────────────────────────────────────

/// Hides SQLite's internal tables and the type-fidelity overlay, for a
/// `sqlite_master` alias `m` (an index is judged by the table it belongs to).
const HIDDEN: &str = "m.tbl_name NOT LIKE 'sqlite\\_%' ESCAPE '\\' \
                      AND m.tbl_name NOT LIKE '\\_litewire\\_%' ESCAPE '\\'";

/// A table (alias `m`) has primary-key columns but SQLite keeps no index for
/// them -- an `INTEGER PRIMARY KEY` rowid alias.
const ROWID_PK: &str = "EXISTS (SELECT 1 FROM pragma_table_info(m.name) AS pk WHERE pk.pk > 0) \
     AND NOT EXISTS (SELECT 1 FROM pragma_index_list(m.name) AS pl WHERE pl.origin = 'pk')";

/// Ordered primary-key column numbers of table `m`, space separated
/// (`int2vector` text).
const PK_ATTNUMS: &str = "(SELECT group_concat(k.cid + 1, ' ') FROM \
     (SELECT cid FROM pragma_table_info(m.name) WHERE pk > 0 ORDER BY pk) AS k)";

/// Ordered primary-key column names of table `m`.
const PK_NAMES: &str = "(SELECT group_concat(k.name, ', ') FROM \
     (SELECT name FROM pragma_table_info(m.name) WHERE pk > 0 ORDER BY pk) AS k)";

/// An empty relation with the given columns.
fn empty_relation(columns: &[&str]) -> String {
    let cols: Vec<String> = columns.iter().map(|c| format!("NULL AS {c}")).collect();
    format!("{CATALOG_MARKER} SELECT {} WHERE 0", cols.join(", "))
}

/// `pg_namespace`.
fn namespace_rows() -> String {
    format!(
        "{CATALOG_MARKER} SELECT {NS_CATALOG} AS oid, 'pg_catalog' AS nspname, 10 AS nspowner, NULL AS nspacl \
         UNION ALL SELECT 99, 'pg_toast', 10, NULL \
         UNION ALL SELECT 13, 'information_schema', 10, NULL \
         UNION ALL SELECT {NS_PUBLIC}, '{SCHEMA}', 10, NULL"
    )
}

/// `pg_class`: tables, views, indexes, and the primary-key index SQLite does
/// not materialise for a rowid-alias key.
fn class_rows() -> String {
    let has_index = format!(
        "(EXISTS (SELECT 1 FROM sqlite_master x WHERE x.type = 'index' AND x.tbl_name = m.name) \
         OR ({ROWID_PK}))"
    );
    format!(
        "{CATALOG_MARKER} SELECT (m.rowid + 16384) AS oid, m.name COLLATE NOCASE AS relname, \
         {NS_PUBLIC} AS relnamespace, 0 AS reltype, 0 AS reloftype, 10 AS relowner, \
         CASE m.type WHEN 'index' THEN 403 ELSE 2 END AS relam, 0 AS relfilenode, \
         0 AS reltablespace, 0 AS relpages, -1 AS reltuples, 0 AS relallvisible, \
         0 AS reltoastrelid, CASE WHEN m.type = 'table' AND {has_index} THEN 1 ELSE 0 END AS relhasindex, \
         0 AS relisshared, 'p' AS relpersistence, \
         CASE m.type WHEN 'view' THEN 'v' WHEN 'index' THEN 'i' ELSE 'r' END AS relkind, \
         CASE m.type WHEN 'index' THEN (SELECT count(*) FROM pragma_index_info(m.name)) \
           ELSE (SELECT count(*) FROM pragma_table_info(m.name)) END AS relnatts, \
         0 AS relchecks, 0 AS relhasrules, 0 AS relhastriggers, 0 AS relhassubclass, \
         0 AS relrowsecurity, 0 AS relforcerowsecurity, 1 AS relispopulated, \
         'd' AS relreplident, 0 AS relispartition, 0 AS relrewrite, 0 AS relfrozenxid, \
         0 AS relminmxid, NULL AS relacl, NULL AS reloptions, NULL AS relpartbound \
         FROM sqlite_master m WHERE m.type IN ('table', 'view', 'index') AND {HIDDEN} \
         UNION ALL \
         SELECT (m.rowid + 16384 + {IDX_PK_OFFSET}), m.name || '_pkey', {NS_PUBLIC}, 0, 0, 10, 403, 0, 0, 0, \
         -1, 0, 0, 0, 0, 'p', 'i', (SELECT count(*) FROM pragma_table_info(m.name) WHERE pk > 0), \
         0, 0, 0, 0, 0, 0, 1, 'd', 0, 0, 0, 0, NULL, NULL, NULL \
         FROM sqlite_master m WHERE m.type = 'table' AND {HIDDEN} AND {ROWID_PK}"
    )
}

/// `pg_tables`.
fn tables_rows() -> String {
    format!(
        "{CATALOG_MARKER} SELECT '{SCHEMA}' AS schemaname, m.name COLLATE NOCASE AS tablename, \
         '{ROLE}' AS tableowner, NULL AS tablespace, \
         CASE WHEN EXISTS (SELECT 1 FROM sqlite_master x WHERE x.type = 'index' AND x.tbl_name = m.name) \
           OR ({ROWID_PK}) THEN 1 ELSE 0 END AS hasindexes, \
         0 AS hasrules, 0 AS hastriggers, 0 AS rowsecurity \
         FROM sqlite_master m WHERE m.type = 'table' AND {HIDDEN}"
    )
}

/// `pg_views`.
fn views_rows() -> String {
    format!(
        "{CATALOG_MARKER} SELECT '{SCHEMA}' AS schemaname, m.name COLLATE NOCASE AS viewname, \
         '{ROLE}' AS viewowner, \
         CASE WHEN instr(upper(m.sql), ' AS ') > 0 THEN substr(m.sql, instr(upper(m.sql), ' AS ') + 4) \
           ELSE m.sql END AS definition \
         FROM sqlite_master m WHERE m.type = 'view' AND {HIDDEN}"
    )
}

/// `pg_indexes`.
fn indexes_rows() -> String {
    format!(
        "{CATALOG_MARKER} SELECT '{SCHEMA}' AS schemaname, m.tbl_name COLLATE NOCASE AS tablename, \
         m.name COLLATE NOCASE AS indexname, NULL AS tablespace, m.sql AS indexdef \
         FROM sqlite_master m WHERE m.type = 'index' AND {HIDDEN}"
    )
}

/// `pg_database`: the one database.
fn database_rows() -> String {
    format!(
        "{CATALOG_MARKER} SELECT 1 AS oid, '{DATABASE}' AS datname, 10 AS datdba, 6 AS encoding, \
         'C' AS datcollate, 'C' AS datctype, 0 AS datistemplate, 1 AS datallowconn, \
         -1 AS datconnlimit, 1663 AS dattablespace, NULL AS datacl"
    )
}

/// `pg_roles` / `pg_authid`: the one role.
fn roles_rows() -> String {
    format!(
        "{CATALOG_MARKER} SELECT 10 AS oid, '{ROLE}' AS rolname, 1 AS rolsuper, 1 AS rolinherit, \
         1 AS rolcreaterole, 1 AS rolcreatedb, 1 AS rolcanlogin, 0 AS rolreplication, \
         -1 AS rolconnlimit, NULL AS rolpassword, NULL AS rolvaliduntil, 1 AS rolbypassrls, \
         NULL AS rolconfig"
    )
}

/// `pg_user`: the one role.
fn user_rows() -> String {
    format!(
        "{CATALOG_MARKER} SELECT '{ROLE}' AS usename, 10 AS usesysid, 1 AS usecreatedb, \
         1 AS usesuper, 0 AS userepl, 1 AS usebypassrls, NULL AS passwd, NULL AS valuntil, \
         NULL AS useconfig"
    )
}

/// `pg_settings`: the built-in parameters at their defaults.
fn settings_rows() -> String {
    let mut parts: Vec<String> = Vec::new();
    for (i, g) in pg_guc::GUCS.iter().enumerate() {
        let v = sql_str(g.default);
        let head = if i == 0 {
            format!(
                "SELECT {} AS name, {v} AS setting, NULL AS unit, 'Session' AS category, \
                 '' AS short_desc, NULL AS extra_desc, 'user' AS context, 'string' AS vartype, \
                 'default' AS source, NULL AS min_val, NULL AS max_val, NULL AS enumvals, \
                 {v} AS boot_val, {v} AS reset_val, NULL AS sourcefile, NULL AS sourceline, \
                 0 AS pending_restart",
                sql_str(g.name)
            )
        } else {
            format!(
                "SELECT {}, {v}, NULL, 'Session', '', NULL, 'user', 'string', 'default', NULL, \
                 NULL, NULL, {v}, {v}, NULL, NULL, 0",
                sql_str(g.name)
            )
        };
        parts.push(head);
    }
    format!("{CATALOG_MARKER} {}", parts.join(" UNION ALL "))
}

// ── pg_type ────────────────────────────────────────────────────────────────

/// One built-in type: `(oid, name, typlen, byval, category, array oid, preferred)`.
type TypeRow = (i64, &'static str, i64, bool, char, i64, bool);

/// The base types a client expects to find, with their real PostgreSQL oids.
/// Each has an array type (`_name`) at its listed oid.
const BASE_TYPES: &[TypeRow] = &[
    (16, "bool", 1, true, 'B', 1000, true),
    (17, "bytea", -1, false, 'U', 1001, false),
    (18, "char", 1, true, 'Z', 1002, false),
    (19, "name", 64, false, 'S', 1003, false),
    (20, "int8", 8, true, 'N', 1016, false),
    (21, "int2", 2, true, 'N', 1005, false),
    (23, "int4", 4, true, 'N', 1007, false),
    (24, "regproc", 4, true, 'N', 1008, false),
    (25, "text", -1, false, 'S', 1009, true),
    (26, "oid", 4, true, 'N', 1028, true),
    (28, "xid", 4, true, 'U', 1011, false),
    (114, "json", -1, false, 'U', 199, false),
    (142, "xml", -1, false, 'U', 143, false),
    (650, "cidr", -1, false, 'I', 651, false),
    (700, "float4", 4, true, 'N', 1021, false),
    (701, "float8", 8, true, 'N', 1022, true),
    (790, "money", 8, true, 'N', 791, false),
    (829, "macaddr", 6, false, 'U', 1040, false),
    (869, "inet", -1, false, 'I', 1041, true),
    (1042, "bpchar", -1, false, 'S', 1014, false),
    (1043, "varchar", -1, false, 'S', 1015, false),
    (1082, "date", 4, true, 'D', 1182, false),
    (1083, "time", 8, true, 'D', 1183, false),
    (1114, "timestamp", 8, true, 'D', 1115, false),
    (1184, "timestamptz", 8, true, 'D', 1185, true),
    (1186, "interval", 16, false, 'T', 1187, true),
    (1266, "timetz", 12, false, 'D', 1270, false),
    (1560, "bit", -1, false, 'V', 1561, false),
    (1562, "varbit", -1, false, 'V', 1563, true),
    (1700, "numeric", -1, false, 'N', 1231, false),
    (2205, "regclass", 4, true, 'N', 2210, false),
    (2206, "regtype", 4, true, 'N', 2211, false),
    (2950, "uuid", 16, false, 'U', 2951, false),
    (3802, "jsonb", -1, false, 'U', 3807, false),
];

/// Pseudo-types (`typtype = 'p'`): `(oid, name, typlen, array oid or 0)`.
const PSEUDO_TYPES: &[(i64, &str, i64, i64)] = &[
    (705, "unknown", -2, 0),
    (2249, "record", -1, 2287),
    (2278, "void", 4, 0),
];

/// How `format_type` spells each base type (the typmod-free form).
fn display_name(name: &str) -> &'static str {
    match name {
        "bool" => "boolean",
        "bytea" => "bytea",
        "char" => "\"char\"",
        "name" => "name",
        "int8" => "bigint",
        "int2" => "smallint",
        "int4" => "integer",
        "regproc" => "regproc",
        "text" => "text",
        "oid" => "oid",
        "xid" => "xid",
        "json" => "json",
        "xml" => "xml",
        "cidr" => "cidr",
        "float4" => "real",
        "float8" => "double precision",
        "money" => "money",
        "macaddr" => "macaddr",
        "inet" => "inet",
        "bpchar" => "character",
        "varchar" => "character varying",
        "date" => "date",
        "time" => "time without time zone",
        "timestamp" => "timestamp without time zone",
        "timestamptz" => "timestamp with time zone",
        "interval" => "interval",
        "timetz" => "time with time zone",
        "bit" => "bit",
        "varbit" => "bit varying",
        "numeric" => "numeric",
        "regclass" => "regclass",
        "regtype" => "regtype",
        "uuid" => "uuid",
        "jsonb" => "jsonb",
        _ => "???",
    }
}

fn type_input_name(name: &str) -> String {
    match name {
        "bool" => "boolin".into(),
        other => format!("{other}in"),
    }
}

/// `pg_type`.
fn type_rows() -> String {
    // Column list (first row names it); typtype/typcategory/typinput... follow
    // PostgreSQL's `pg_type`.
    let mut rows: Vec<String> = Vec::new();
    let mut first = true;
    let mut push = |oid: i64,
                    name: &str,
                    len: i64,
                    byval: bool,
                    typtype: char,
                    category: char,
                    preferred: bool,
                    elem: i64,
                    array: i64,
                    input: &str,
                    base: &str| {
        let b = |v: bool| i64::from(v);
        let body = if first {
            first = false;
            format!(
                "SELECT {oid} AS oid, {} AS typname, {NS_CATALOG} AS typnamespace, 10 AS typowner, \
                 {len} AS typlen, {} AS typbyval, '{typtype}' AS typtype, '{category}' AS typcategory, \
                 {} AS typispreferred, 1 AS typisdefined, ',' AS typdelim, 0 AS typrelid, \
                 {elem} AS typelem, {array} AS typarray, {} AS typinput, {} AS typoutput, \
                 {} AS typreceive, {} AS typsend, 'i' AS typalign, 'p' AS typstorage, \
                 0 AS typnotnull, 0 AS typbasetype, -1 AS typtypmod, 0 AS typndims, \
                 0 AS typcollation, NULL AS typdefault, NULL AS typacl",
                sql_str(name),
                b(byval),
                b(preferred),
                sql_str(input),
                sql_str(&format!("{base}out")),
                sql_str(&format!("{base}recv")),
                sql_str(&format!("{base}send")),
            )
        } else {
            format!(
                "SELECT {oid}, {}, {NS_CATALOG}, 10, {len}, {}, '{typtype}', '{category}', {}, 1, ',', 0, \
                 {elem}, {array}, {}, {}, {}, {}, 'i', 'p', 0, 0, -1, 0, 0, NULL, NULL",
                sql_str(name),
                b(byval),
                b(preferred),
                sql_str(input),
                sql_str(&format!("{base}out")),
                sql_str(&format!("{base}recv")),
                sql_str(&format!("{base}send")),
            )
        };
        rows.push(body);
    };
    for &(oid, name, len, byval, cat, array, pref) in BASE_TYPES {
        push(
            oid,
            name,
            len,
            byval,
            'b',
            cat,
            pref,
            0,
            array,
            &type_input_name(name),
            name,
        );
    }
    for &(_, name, _, _, _, array, _) in BASE_TYPES {
        let elem = BASE_TYPES.iter().find(|t| t.1 == name).map_or(0, |t| t.0);
        push(
            array,
            &format!("_{name}"),
            -1,
            false,
            'b',
            'A',
            false,
            elem,
            0,
            "array_in",
            "array_",
        );
    }
    for &(oid, name, len, array) in PSEUDO_TYPES {
        push(
            oid,
            name,
            len,
            false,
            'p',
            'P',
            false,
            0,
            array,
            &format!("{name}_in"),
            name,
        );
        if array != 0 {
            push(
                array,
                &format!("_{name}"),
                -1,
                false,
                'p',
                'A',
                false,
                oid,
                0,
                "array_in",
                "array_",
            );
        }
    }
    format!("{CATALOG_MARKER} {}", rows.join(" UNION ALL "))
}

// ── declared type -> oid / typmod ──────────────────────────────────────────

/// Declared-type base names (the first word of the resolved declared text,
/// lower-cased) and the PostgreSQL type each maps to. The authoritative
/// grammar is [`crate::types::parse_declared`]; a test checks every entry here
/// against it (`bool`/`int`/`decimal`/... must land on the matching
/// [`crate::types::CanonicalType`]). Cases the base name alone cannot decide
/// (`tinyint(1)`, `character varying`, `... with time zone`, `jsonb`) are
/// special-cased in [`oid_case`].
pub const TYPE_NAME_OIDS: &[(&str, i64)] = &[
    ("bool", 16),
    ("boolean", 16),
    ("tinyint", 21),
    ("smallint", 21),
    ("int2", 21),
    ("mediumint", 23),
    ("int", 23),
    ("integer", 23),
    ("int4", 23),
    ("bigint", 20),
    ("int8", 20),
    ("decimal", 1700),
    ("numeric", 1700),
    ("dec", 1700),
    ("fixed", 1700),
    ("float", 700),
    ("real", 700),
    ("double", 701),
    ("char", 1042),
    ("character", 1042),
    ("nchar", 1042),
    ("bpchar", 1042),
    ("varchar", 1043),
    ("varchar2", 1043),
    ("nvarchar", 1043),
    ("text", 25),
    ("tinytext", 25),
    ("mediumtext", 25),
    ("longtext", 25),
    ("clob", 25),
    ("enum", 25),
    ("set", 25),
    ("binary", 17),
    ("varbinary", 17),
    ("blob", 17),
    ("tinyblob", 17),
    ("mediumblob", 17),
    ("longblob", 17),
    ("bytea", 17),
    ("image", 17),
    ("date", 1082),
    ("time", 1083),
    ("datetime", 1114),
    ("datetime2", 1114),
    ("smalldatetime", 1114),
    ("timestamp", 1114),
    ("timestamptz", 1184),
    ("json", 114),
    ("jsonb", 3802),
    ("uuid", 2950),
    ("uniqueidentifier", 2950),
    ("bit", 1560),
    ("interval", 1186),
    ("money", 790),
];

/// SQL (over the short columns `l` = lower-cased resolved declared type,
/// `fw` = its first word, `ptype` = the raw stored type) giving the
/// `pg_type` oid. An empty resolved type falls back on the stored type's
/// SQLite affinity, as the MySQL catalog does.
fn oid_case() -> String {
    let mut by_oid: Vec<(i64, Vec<&str>)> = Vec::new();
    for &(name, oid) in TYPE_NAME_OIDS {
        match by_oid.iter_mut().find(|(o, _)| *o == oid) {
            Some((_, names)) => names.push(name),
            None => by_oid.push((oid, vec![name])),
        }
    }
    let mut s = String::from(
        "CASE WHEN l = '' THEN CASE upper(ptype) WHEN 'INTEGER' THEN 20 \
         WHEN 'REAL' THEN 701 WHEN 'NUMERIC' THEN 1700 WHEN 'BLOB' THEN 17 ELSE 25 END \
         WHEN l LIKE 'tinyint(1)%' THEN 16 \
         WHEN l LIKE 'bit varying%' THEN 1562 \
         WHEN l LIKE 'character varying%' OR l LIKE 'char varying%' THEN 1043 \
         WHEN l LIKE 'double%' THEN 701 \
         WHEN fw = 'time' AND l LIKE '%with time zone%' AND l NOT LIKE '%without time zone%' THEN 1266 \
         WHEN fw = 'timestamp' AND l LIKE '%with time zone%' AND l NOT LIKE '%without time zone%' THEN 1184 ",
    );
    for (oid, names) in by_oid {
        let list: Vec<String> = names.iter().map(|n| sql_str(n)).collect();
        s.push_str(&format!("WHEN fw IN ({}) THEN {oid} ", list.join(", ")));
    }
    s.push_str("ELSE 25 END");
    s
}

// ── pg_attribute ───────────────────────────────────────────────────────────

/// SQL for the three stages deriving type info; see [`attribute_rows`].
fn attribute_rows() -> String {
    let et = effective_type();
    let oid_case = oid_case();
    // Stage 1: one row per column of every table/view, with the overlay-first
    // effective declared type (`l`) and the raw stored type.
    let s1 = format!(
        "SELECT (m.rowid + 16384) AS attrelid, p.name AS attname, p.cid + 1 AS attnum, \
         p.\"notnull\" AS c_notnull, p.pk AS c_pk, \
         CASE WHEN p.dflt_value IS NOT NULL AND upper(p.dflt_value) <> 'NULL' THEN 1 ELSE 0 END AS has_def, \
         lower(trim({et})) AS l, p.type AS ptype \
         FROM sqlite_master m JOIN pragma_table_info(m.name) AS p \
         LEFT JOIN {overlay} AS o \
           ON o.table_name = m.name COLLATE NOCASE AND o.column_name = p.name COLLATE NOCASE \
         WHERE m.type IN ('table', 'view') AND {HIDDEN}",
        overlay = crate::overlay::OVERLAY_COLUMNS,
    );
    // Stage 2: first word and the text inside the first parentheses.
    let s2 = format!(
        "SELECT s1.*, \
         CASE WHEN instr(l, ' ') > 0 AND (instr(l, '(') = 0 OR instr(l, ' ') < instr(l, '(')) \
              THEN substr(l, 1, instr(l, ' ') - 1) \
              WHEN instr(l, '(') > 0 THEN substr(l, 1, instr(l, '(') - 1) ELSE l END AS fw, \
         CASE WHEN instr(l, '(') > 0 AND instr(l, ')') > instr(l, '(') \
              THEN substr(l, instr(l, '(') + 1, instr(l, ')') - instr(l, '(') - 1) END AS ar \
         FROM ({s1}) AS s1"
    );
    // Stage 3: the pg_type oid.
    let s3 = format!("SELECT s2.*, ({oid_case}) AS toid FROM ({s2}) AS s2");
    // Outer: derive the pg_attribute fields from `toid` and `ar`.
    format!(
        "{CATALOG_MARKER} SELECT attrelid, attname COLLATE NOCASE AS attname, toid AS atttypid, \
         -1 AS attstattarget, \
         CASE toid WHEN 16 THEN 1 WHEN 20 THEN 8 WHEN 21 THEN 2 WHEN 23 THEN 4 WHEN 700 THEN 4 \
           WHEN 701 THEN 8 WHEN 1082 THEN 4 WHEN 1114 THEN 8 WHEN 1184 THEN 8 WHEN 2950 THEN 16 \
           ELSE -1 END AS attlen, \
         attnum, 0 AS attndims, -1 AS attcacheoff, \
         CASE WHEN ar IS NULL OR NOT (ar GLOB '[0-9]*') THEN -1 \
           WHEN toid IN (1042, 1043) THEN CAST(ar AS INTEGER) + 4 \
           WHEN toid = 1700 THEN CASE WHEN instr(ar, ',') > 0 \
             THEN CAST(substr(ar, 1, instr(ar, ',') - 1) AS INTEGER) * 65536 \
                  + CAST(substr(ar, instr(ar, ',') + 1) AS INTEGER) + 4 \
             ELSE CAST(ar AS INTEGER) * 65536 + 4 END \
           WHEN toid IN (1083, 1114, 1184, 1266, 1560, 1562) THEN CAST(ar AS INTEGER) \
           ELSE -1 END AS atttypmod, \
         CASE WHEN toid IN (16, 20, 21, 23, 26, 700, 701, 1082, 1083, 1114, 1184) THEN 1 ELSE 0 END AS attbyval, \
         'i' AS attalign, 'p' AS attstorage, '' AS attcompression, \
         CASE WHEN c_notnull = 1 OR c_pk > 0 THEN 1 ELSE 0 END AS attnotnull, \
         has_def AS atthasdef, 0 AS atthasmissing, '' AS attidentity, '' AS attgenerated, \
         0 AS attisdropped, 1 AS attislocal, 0 AS attinhcount, \
         CASE WHEN toid IN (25, 1042, 1043) THEN 100 ELSE 0 END AS attcollation, \
         NULL AS attacl, NULL AS attoptions, NULL AS attfdwoptions, NULL AS attmissingval \
         FROM ({s3}) AS s3"
    )
}

/// `pg_attrdef`: one row per column with a (non-`NULL`) default.
fn attrdef_rows() -> String {
    format!(
        "{CATALOG_MARKER} SELECT (67108864 + m.rowid * 256 + p.cid) AS oid, (m.rowid + 16384) AS adrelid, \
         p.cid + 1 AS adnum, \
         CASE WHEN substr(p.dflt_value, 1, 1) = '''' THEN p.dflt_value || '::text' ELSE p.dflt_value END AS adbin, \
         CASE WHEN substr(p.dflt_value, 1, 1) = '''' THEN p.dflt_value || '::text' ELSE p.dflt_value END AS adsrc \
         FROM sqlite_master m JOIN pragma_table_info(m.name) AS p \
         WHERE m.type = 'table' AND {HIDDEN} \
         AND p.dflt_value IS NOT NULL AND upper(p.dflt_value) <> 'NULL'"
    )
}

// ── pg_index / pg_constraint ───────────────────────────────────────────────

/// `pg_index`, with a hidden `__def` column (`pg_get_indexdef`).
fn index_rows() -> String {
    format!(
        "{CATALOG_MARKER} SELECT (SELECT x.rowid + 16384 FROM sqlite_master x WHERE x.name = il.name) AS indexrelid, \
         (m.rowid + 16384) AS indrelid, \
         (SELECT count(*) FROM pragma_index_info(il.name)) AS indnatts, \
         (SELECT count(*) FROM pragma_index_info(il.name)) AS indnkeyatts, \
         il.\"unique\" AS indisunique, CASE WHEN il.origin = 'pk' THEN 1 ELSE 0 END AS indisprimary, \
         0 AS indisexclusion, 1 AS indimmediate, 0 AS indisclustered, 1 AS indisvalid, \
         0 AS indcheckxmin, 1 AS indisready, 1 AS indislive, 0 AS indisreplident, \
         (SELECT group_concat(CASE WHEN k.cid < 0 THEN 0 ELSE k.cid + 1 END, ' ') FROM \
            (SELECT cid FROM pragma_index_info(il.name) ORDER BY seqno) AS k) AS indkey, \
         '' AS indcollation, '' AS indclass, '' AS indoption, NULL AS indexprs, NULL AS indpred, \
         'CREATE ' || CASE WHEN il.\"unique\" = 1 THEN 'UNIQUE ' ELSE '' END || 'INDEX ' || il.name \
           || ' ON {SCHEMA}.' || m.name || ' USING btree (' || \
           COALESCE((SELECT group_concat(k.name, ', ') FROM \
              (SELECT name FROM pragma_index_info(il.name) ORDER BY seqno) AS k), '') || ')' AS __def \
         FROM sqlite_master m JOIN pragma_index_list(m.name) AS il \
         WHERE m.type = 'table' AND {HIDDEN} \
         UNION ALL \
         SELECT (m.rowid + 16384 + {IDX_PK_OFFSET}), (m.rowid + 16384), \
         (SELECT count(*) FROM pragma_table_info(m.name) WHERE pk > 0), \
         (SELECT count(*) FROM pragma_table_info(m.name) WHERE pk > 0), 1, 1, 0, 1, 0, 1, 0, 1, 1, 0, \
         {PK_ATTNUMS}, '', '', '', NULL, NULL, \
         'CREATE UNIQUE INDEX ' || m.name || '_pkey ON {SCHEMA}.' || m.name || ' USING btree (' || {PK_NAMES} || ')' \
         FROM sqlite_master m WHERE m.type = 'table' AND {HIDDEN} AND {ROWID_PK}"
    )
}

/// SQL mapping a SQLite foreign-key action to PostgreSQL's one-letter code.
fn fk_action(col: &str) -> String {
    format!(
        "CASE upper({col}) WHEN 'CASCADE' THEN 'c' WHEN 'SET NULL' THEN 'n' \
         WHEN 'SET DEFAULT' THEN 'd' WHEN 'RESTRICT' THEN 'r' ELSE 'a' END"
    )
}

/// `pg_constraint` (primary and foreign keys), with a hidden `__def` column
/// (`pg_get_constraintdef`).
fn constraint_rows() -> String {
    let braces = |inner: &str| format!("'{{' || {inner} || '}}'");
    let pk_conindid = format!(
        "COALESCE((SELECT sx.rowid + 16384 FROM pragma_index_list(m.name) AS il \
         JOIN sqlite_master sx ON sx.name = il.name WHERE il.origin = 'pk'), \
         m.rowid + 16384 + {IDX_PK_OFFSET})"
    );
    let fk_cols_cid = "(SELECT group_concat(t.cid + 1, ',') FROM \
         pragma_foreign_key_list(m.name) AS g JOIN pragma_table_info(m.name) AS t ON t.name = g.\"from\" \
         WHERE g.id = f.id)";
    let fk_parent_cid = "(SELECT group_concat(pt.cid + 1, ',') FROM \
         pragma_foreign_key_list(m.name) AS g JOIN pragma_table_info(g.\"table\") AS pt \
         ON pt.name = COALESCE(NULLIF(g.\"to\", ''), \
            (SELECT q.name FROM pragma_table_info(g.\"table\") AS q WHERE q.pk = g.seq + 1)) \
         WHERE g.id = f.id)";
    let fk_cols_name = "(SELECT group_concat(g.\"from\", ', ') FROM pragma_foreign_key_list(m.name) AS g WHERE g.id = f.id)";
    let fk_parent_name = "(SELECT group_concat(COALESCE(NULLIF(g.\"to\", ''), \
         (SELECT q.name FROM pragma_table_info(g.\"table\") AS q WHERE q.pk = g.seq + 1)), ', ') \
         FROM pragma_foreign_key_list(m.name) AS g WHERE g.id = f.id)";
    format!(
        "{CATALOG_MARKER} SELECT (m.rowid + 16384 + {CON_PK_OFFSET}) AS oid, m.name || '_pkey' AS conname, \
         {NS_PUBLIC} AS connamespace, 'p' AS contype, 0 AS condeferrable, 0 AS condeferred, \
         1 AS convalidated, (m.rowid + 16384) AS conrelid, 0 AS contypid, {pk_conindid} AS conindid, \
         0 AS conparentid, 0 AS confrelid, ' ' AS confupdtype, ' ' AS confdeltype, ' ' AS confmatchtype, \
         1 AS conislocal, 0 AS coninhcount, 1 AS connoinherit, \
         {pk_conkey} AS conkey, NULL AS confkey, NULL AS conbin, \
         'PRIMARY KEY (' || {PK_NAMES} || ')' AS __def \
         FROM sqlite_master m WHERE m.type = 'table' AND {HIDDEN} \
         AND EXISTS (SELECT 1 FROM pragma_table_info(m.name) AS pk WHERE pk.pk > 0) \
         UNION ALL \
         SELECT ({CON_FK_OFFSET} + m.rowid * 64 + f.id), m.name || '_' || f.\"from\" || '_fkey', {NS_PUBLIC}, 'f', 0, 0, 1, \
         (m.rowid + 16384), 0, 0, 0, \
         (SELECT x.rowid + 16384 FROM sqlite_master x WHERE x.name = f.\"table\" COLLATE NOCASE), \
         {upd}, {del}, 's', 1, 0, 1, {fk_conkey}, {fk_confkey}, NULL, \
         'FOREIGN KEY (' || {fk_cols_name} || ') REFERENCES ' || f.\"table\" || '(' || {fk_parent_name} || ')' \
           || CASE WHEN {del} <> 'a' THEN ' ON DELETE ' || upper(f.on_delete) ELSE '' END \
           || CASE WHEN {upd} <> 'a' THEN ' ON UPDATE ' || upper(f.on_update) ELSE '' END \
         FROM sqlite_master m JOIN pragma_foreign_key_list(m.name) AS f \
         WHERE m.type = 'table' AND {HIDDEN} AND f.seq = 0",
        pk_conkey = braces(
            "(SELECT group_concat(k.cid + 1, ',') FROM \
             (SELECT cid FROM pragma_table_info(m.name) WHERE pk > 0 ORDER BY pk) AS k)"
        ),
        upd = fk_action("f.on_update"),
        del = fk_action("f.on_delete"),
        fk_conkey = braces(fk_cols_cid),
        fk_confkey = braces(fk_parent_cid),
    )
}

/// The emulation SQL for relation `name`, if it is one of [`RELATIONS`].
fn relation_sql(name: &str) -> Option<String> {
    Some(match name {
        "pg_class" => class_rows(),
        "pg_namespace" => namespace_rows(),
        "pg_attribute" => attribute_rows(),
        "pg_attrdef" => attrdef_rows(),
        "pg_type" => type_rows(),
        "pg_index" => index_rows(),
        "pg_constraint" => constraint_rows(),
        "pg_tables" => tables_rows(),
        "pg_views" => views_rows(),
        "pg_indexes" => indexes_rows(),
        "pg_database" => database_rows(),
        "pg_roles" | "pg_authid" => roles_rows(),
        "pg_user" => user_rows(),
        "pg_settings" => settings_rows(),
        "pg_enum" => empty_relation(&["oid", "enumtypid", "enumsortorder", "enumlabel"]),
        "pg_range" => empty_relation(&[
            "rngtypid",
            "rngsubtype",
            "rngmultitypid",
            "rngcollation",
            "rngsubopc",
            "rngcanonical",
            "rngsubdiff",
        ]),
        "pg_description" => empty_relation(&["objoid", "classoid", "objsubid", "description"]),
        "pg_proc" => empty_relation(&[
            "oid",
            "proname",
            "pronamespace",
            "proowner",
            "prolang",
            "prokind",
            "prorettype",
            "proargtypes",
            "prosrc",
        ]),
        "pg_extension" => empty_relation(&[
            "oid",
            "extname",
            "extowner",
            "extnamespace",
            "extrelocatable",
            "extversion",
        ]),
        "pg_inherits" => empty_relation(&["inhrelid", "inhparent", "inhseqno"]),
        "pg_depend" => empty_relation(&[
            "classid",
            "objid",
            "objsubid",
            "refclassid",
            "refobjid",
            "refobjsubid",
            "deptype",
        ]),
        "pg_sequence" => empty_relation(&["seqrelid", "seqtypid", "seqstart", "seqincrement"]),
        _ => return None,
    })
}

/// Column names of the catalog relations whose values are booleans.
///
/// SQLite stores a boolean as `0`/`1` and these derived-table columns carry no
/// declared type, so a wire frontend cannot tell `attnotnull` from an integer.
/// The PostgreSQL frontend consults this (only for a statement carrying
/// [`CATALOG_MARKER`]) to send these columns as `bool`, which is what the
/// client's driver expects to read.
#[must_use]
pub fn bool_columns() -> &'static [&'static str] {
    &[
        "typbyval",
        "typispreferred",
        "typisdefined",
        "typnotnull",
        "attnotnull",
        "atthasdef",
        "atthasmissing",
        "attisdropped",
        "attislocal",
        "attbyval",
        "relhasindex",
        "relisshared",
        "relhasrules",
        "relhastriggers",
        "relhassubclass",
        "relrowsecurity",
        "relforcerowsecurity",
        "relispopulated",
        "relispartition",
        "indisunique",
        "indisprimary",
        "indisexclusion",
        "indimmediate",
        "indisclustered",
        "indisvalid",
        "indcheckxmin",
        "indisready",
        "indislive",
        "indisreplident",
        "condeferrable",
        "condeferred",
        "convalidated",
        "conislocal",
        "connoinherit",
        "datistemplate",
        "datallowconn",
        "rolsuper",
        "rolinherit",
        "rolcreaterole",
        "rolcreatedb",
        "rolcanlogin",
        "rolreplication",
        "rolbypassrls",
        "usecreatedb",
        "usesuper",
        "userepl",
        "usebypassrls",
        "hasindexes",
        "hasrules",
        "hastriggers",
        "rowsecurity",
        "extrelocatable",
        "pending_restart",
    ]
}

// ── AST pass ───────────────────────────────────────────────────────────────

/// Placeholder table name spliced into the AST and replaced with the emulation
/// subquery after emission. The closing `__` keeps one placeholder from being a
/// prefix of another (`pg_index` / `pg_indexes`).
fn placeholder(relation: &str) -> String {
    format!("__litewire_pg_{relation}__")
}

fn name_parts(name: &ObjectName) -> Vec<String> {
    name.0
        .iter()
        .filter_map(|p| p.as_ident().map(|i| i.value.clone()))
        .collect()
}

fn str_expr(s: &str) -> Expr {
    Expr::value(Value::SingleQuotedString(s.to_string()))
}

fn num_expr(n: i64) -> Expr {
    Expr::value(Value::Number(n.to_string(), false))
}

fn null_expr() -> Expr {
    Expr::value(Value::Null)
}

/// The string literal inside `e`, looking through parentheses.
fn literal(e: &Expr) -> Option<&str> {
    match e {
        Expr::Value(v) => match &v.value {
            Value::SingleQuotedString(s) => Some(s.as_str()),
            _ => None,
        },
        Expr::Nested(inner) => literal(inner),
        _ => None,
    }
}

/// An expression safe to splice into several places without parentheses.
fn is_simple(e: &Expr) -> bool {
    matches!(
        e,
        Expr::Identifier(_)
            | Expr::CompoundIdentifier(_)
            | Expr::Value(_)
            | Expr::Function(_)
            | Expr::Nested(_)
    )
}

fn parenthesized(e: &Expr) -> Expr {
    if is_simple(e) {
        e.clone()
    } else {
        Expr::Nested(Box::new(e.clone()))
    }
}

/// Parse a static template expression (SQLite SQL that also parses as
/// PostgreSQL), then replace its `__a`/`__b`/... identifiers by `args`.
fn from_template(template: &str, args: &[(&str, &Expr)]) -> Result<Expr, TranslateError> {
    let dialect = PostgreSqlDialect {};
    let mut expr = Parser::new(&dialect)
        .try_with_sql(template)
        .and_then(|mut p| p.parse_expr())
        .map_err(|e| TranslateError::Parse(format!("pg_catalog template: {e}")))?;
    struct Subst<'a>(&'a [(&'a str, &'a Expr)]);
    impl VisitorMut for Subst<'_> {
        type Break = ();
        fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
            if let Expr::Identifier(id) = e
                && id.quote_style.is_none()
                && let Some((_, repl)) = self.0.iter().find(|(n, _)| *n == id.value)
            {
                *e = parenthesized(repl);
            }
            ControlFlow::Continue(())
        }
    }
    let _ = expr.visit(&mut Subst(args));
    Ok(expr)
}

/// Positional unnamed arguments of a call, or `None` for a named/wildcard one.
fn call_args(f: &Function) -> Option<Vec<Expr>> {
    match &f.args {
        FunctionArguments::None => Some(Vec::new()),
        FunctionArguments::List(l) => l
            .args
            .iter()
            .map(|a| match a {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(e.clone()),
                _ => None,
            })
            .collect(),
        FunctionArguments::Subquery(_) => None,
    }
}

/// The unqualified lower-cased function name, if unqualified or qualified by
/// `pg_catalog`.
fn func_name(f: &Function) -> Option<String> {
    let parts = name_parts(&f.name);
    match parts.as_slice() {
        [n] => Some(n.to_ascii_lowercase()),
        [s, n] if s.eq_ignore_ascii_case("pg_catalog") => Some(n.to_ascii_lowercase()),
        _ => None,
    }
}

/// SQL cleaning a regclass-style name: strips double quotes and a schema prefix.
fn clean_name_sql(x: &str) -> String {
    format!(
        "(CASE WHEN instr(replace({x}, '\"', ''), '.') > 0 \
         THEN substr(replace({x}, '\"', ''), instr(replace({x}, '\"', ''), '.') + 1) \
         ELSE replace({x}, '\"', '') END)"
    )
}

/// `format_type(oid, typmod)` as a `CASE` over the type table.
fn format_type_template() -> String {
    let mut s = String::from("CASE __a ");
    for &(oid, name, ..) in BASE_TYPES {
        let disp = display_name(name);
        let body = match name {
            "bpchar" | "varchar" => {
                format!("'{disp}' || CASE WHEN __b > 4 THEN '(' || (__b - 4) || ')' ELSE '' END")
            }
            "numeric" => format!(
                "'{disp}' || CASE WHEN __b >= 4 THEN '(' || ((__b - 4) / 65536) || ',' || ((__b - 4) % 65536) || ')' ELSE '' END"
            ),
            "time" | "timestamp" | "timestamptz" | "timetz" => {
                let (head, tail) = match disp.split_once(' ') {
                    Some((h, t)) => (h, format!(" {t}")),
                    None => (disp, String::new()),
                };
                format!(
                    "'{head}' || CASE WHEN __b >= 0 THEN '(' || __b || ')' ELSE '' END || '{tail}'"
                )
            }
            "bit" | "varbit" => {
                format!("'{disp}' || CASE WHEN __b >= 0 THEN '(' || __b || ')' ELSE '' END")
            }
            _ => format!("'{}'", disp.replace('\'', "''")),
        };
        s.push_str(&format!("WHEN {oid} THEN {body} "));
    }
    for &(_, name, _, _, _, array, _) in BASE_TYPES {
        s.push_str(&format!(
            "WHEN {array} THEN '{}[]' ",
            display_name(name).replace('\'', "''")
        ));
    }
    s.push_str("WHEN 0 THEN '-' WHEN 2249 THEN 'record' WHEN 705 THEN 'unknown' WHEN 2278 THEN 'void' ELSE '???' END");
    s
}

/// A `pg_catalog` rewriting pass over one statement.
struct Pass {
    /// `(placeholder, emulation SQL)` pairs to splice in after emission.
    found: Vec<(String, String)>,
    /// First error hit; the traversal stops on it.
    error: Option<TranslateError>,
}

impl Pass {
    fn use_relation(&mut self, relation: &str) -> String {
        let ph = placeholder(relation);
        if !self.found.iter().any(|(p, _)| *p == ph)
            && let Some(sql) = relation_sql(relation)
        {
            self.found.push((ph.clone(), sql));
        }
        ph
    }

    /// Rewrite one function call to a PostgreSQL built-in's SQLite form.
    fn function(&mut self, f: &Function) -> Result<Option<Expr>, TranslateError> {
        let Some(name) = func_name(f) else {
            return Ok(None);
        };
        let Some(args) = call_args(f) else {
            return Ok(None);
        };
        let out = match (name.as_str(), args.len()) {
            ("version", 0) => str_expr(pg_guc::PG_VERSION_STRING),
            ("current_database" | "current_catalog", 0) => str_expr(DATABASE),
            ("current_schema", 0) => str_expr(SCHEMA),
            ("current_user" | "session_user" | "user", 0) => str_expr(ROLE),
            ("pg_backend_pid", 0) => num_expr(1),
            ("pg_is_in_recovery", 0) => num_expr(0),
            ("pg_encoding_to_char", 1) => str_expr("UTF8"),
            ("pg_get_userbyid", 1) => str_expr(ROLE),
            ("pg_table_is_visible" | "pg_type_is_visible" | "pg_function_is_visible", 1) => {
                num_expr(1)
            }
            (
                "has_table_privilege"
                | "has_schema_privilege"
                | "has_database_privilege"
                | "has_column_privilege"
                | "has_any_column_privilege",
                _,
            ) => num_expr(1),
            ("obj_description" | "col_description" | "shobj_description", 1..=3) => null_expr(),
            ("pg_get_serial_sequence", 2) => null_expr(),
            ("pg_get_expr", 2 | 3) => parenthesized(&args[0]),
            ("set_config", 3) => parenthesized(&args[1]),
            ("current_setting", 1 | 2) => {
                let tpl = pg_guc::current_setting_case("__a");
                from_template(&tpl, &[("__a", &args[0])])?
            }
            ("format_type", 2) => from_template(
                &format_type_template(),
                &[("__a", &args[0]), ("__b", &args[1])],
            )?,
            ("to_regclass", 1) => self.regclass(&args[0])?,
            ("pg_get_constraintdef", 1 | 2) => {
                let ph = self.use_relation("pg_constraint");
                let tpl = format!(
                    "(SELECT __d FROM (SELECT oid AS __k, __def AS __d FROM {ph}) WHERE __k = __a)"
                );
                from_template(&tpl, &[("__a", &args[0])])?
            }
            ("pg_get_indexdef", 1 | 3) => {
                let ph = self.use_relation("pg_index");
                let tpl = format!(
                    "(SELECT __d FROM (SELECT indexrelid AS __k, __def AS __d FROM {ph}) WHERE __k = __a)"
                );
                from_template(&tpl, &[("__a", &args[0])])?
            }
            _ => return Ok(None),
        };
        Ok(Some(out))
    }

    /// `x::regclass`: the oid of the named relation (an integer `x` is already
    /// an oid and passes through).
    fn regclass(&mut self, inner: &Expr) -> Result<Expr, TranslateError> {
        let lookup = |name_sql: &str| {
            format!(
                "(SELECT __k FROM (SELECT rowid + 16384 AS __k, name AS __n FROM sqlite_master \
                 WHERE type IN ('table', 'view', 'index')) WHERE __n = {name_sql} COLLATE NOCASE)"
            )
        };
        if let Some(lit) = literal(inner) {
            let cleaned = lit.replace('"', "");
            let bare = cleaned.rsplit('.').next().unwrap_or(&cleaned).to_string();
            let tpl = lookup(&sql_str(&bare));
            return from_template(&tpl, &[]);
        }
        let tpl = format!(
            "(CASE WHEN typeof(__a) = 'integer' THEN __a ELSE {} END)",
            lookup(&clean_name_sql("__a"))
        );
        from_template(&tpl, &[("__a", inner)])
    }

    /// Rewrite a cast to a catalog-only type (`::regclass`, `::oid`, ...).
    fn cast(&mut self, expr: &Expr, data_type: &DataType) -> Result<Option<Expr>, TranslateError> {
        let target = match data_type {
            DataType::Regclass => "regclass".to_string(),
            DataType::Custom(name, _) => {
                let parts = name_parts(name);
                match parts.as_slice() {
                    [n] => n.to_ascii_lowercase(),
                    [s, n] if s.eq_ignore_ascii_case("pg_catalog") => n.to_ascii_lowercase(),
                    _ => return Ok(None),
                }
            }
            _ => return Ok(None),
        };
        Ok(Some(match target.as_str() {
            "regclass" => self.regclass(expr)?,
            // Identifier types are plain integers/text here.
            "oid" | "regnamespace" | "regtype" | "regrole" | "int2vector" | "oidvector" => {
                parenthesized(expr)
            }
            "regproc" | "regprocedure" | "regoper" | "regoperator" => match literal(expr) {
                // `'array_in(cstring,oid,integer)'::regprocedure` compares to
                // `pg_type.typinput`, which holds the bare function name.
                Some(s) => str_expr(s.split('(').next().unwrap_or(s).trim()),
                None => parenthesized(expr),
            },
            "name" | "char" => {
                // `::name` / `::"char"`: SQLite text.
                Expr::Cast {
                    kind: CastKind::Cast,
                    expr: Box::new(expr.clone()),
                    data_type: DataType::Text,
                    format: None,
                }
            }
            _ => return Ok(None),
        }))
    }
}

impl VisitorMut for Pass {
    type Break = ();

    fn pre_visit_table_factor(&mut self, tf: &mut TableFactor) -> ControlFlow<()> {
        let TableFactor::Table {
            name, alias, args, ..
        } = tf
        else {
            return ControlFlow::Continue(());
        };
        if args.is_some() {
            return ControlFlow::Continue(());
        }
        let parts = name_parts(name);
        let (qualified, table) = match parts.as_slice() {
            [t] => (false, t.to_ascii_lowercase()),
            [s, t] if s.eq_ignore_ascii_case("pg_catalog") => (true, t.to_ascii_lowercase()),
            _ => return ControlFlow::Continue(()),
        };
        if !RELATIONS.contains(&table.as_str()) {
            if qualified {
                self.error = Some(TranslateError::Unsupported(format!(
                    "pg_catalog.{table} is not emulated by litewire (supported: {})",
                    RELATIONS.join(", ")
                )));
                return ControlFlow::Break(());
            }
            return ControlFlow::Continue(());
        }
        let ph = self.use_relation(&table);
        *name = ObjectName::from(vec![Ident::new(ph)]);
        if alias.is_none() {
            *alias = Some(TableAlias {
                name: Ident::new(table),
                columns: vec![],
            });
        }
        ControlFlow::Continue(())
    }

    /// `$n` -> `?n` (SQLite's numbered parameter), everywhere in the
    /// statement. Done here, before any built-in is expanded into a template
    /// that repeats its argument: a `$1` repeated in a subquery would
    /// otherwise count as a second, unbound parameter.
    fn pre_visit_value(&mut self, value: &mut Value) -> ControlFlow<()> {
        if let Value::Placeholder(p) = value
            && let Some(n) = p.strip_prefix('$')
            && !n.is_empty()
            && n.chars().all(|c| c.is_ascii_digit())
        {
            *p = format!("?{n}");
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        let replacement: Result<Option<Expr>, TranslateError> = match expr {
            Expr::Function(f) => self.function(f),
            // Keyword-style calls without parentheses.
            Expr::Identifier(id) if id.quote_style.is_none() => {
                Ok(match id.value.to_ascii_lowercase().as_str() {
                    "current_schema" => Some(str_expr(SCHEMA)),
                    "current_catalog" => Some(str_expr(DATABASE)),
                    "current_user" | "session_user" => Some(str_expr(ROLE)),
                    _ => None,
                })
            }
            Expr::Cast {
                expr: inner,
                data_type,
                ..
            } => self.cast(inner, data_type),
            // `x = ANY (ARRAY[a, b])` / `x = ANY (current_schemas(..))` -> IN.
            Expr::AnyOp {
                left,
                compare_op: BinaryOperator::Eq,
                right,
                ..
            } => Ok(any_to_in(left, right, false)),
            Expr::AllOp {
                left,
                compare_op: BinaryOperator::NotEq,
                right,
            } => Ok(any_to_in(left, right, true)),
            _ => Ok(None),
        };
        match replacement {
            Ok(Some(r)) => *expr = r,
            Ok(None) => {}
            Err(e) => {
                self.error = Some(e);
                return ControlFlow::Break(());
            }
        }
        // `x::type` -> `CAST(x AS type)`: SQLite has no `::`, and a CAST's
        // result is decided by the *name* of the target type.
        if let Err(e) = fix_cast(expr) {
            self.error = Some(e);
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}

/// The text of a SQLite `CAST` target that gives a sane affinity: it contains
/// one of SQLite's affinity keywords (`INT`, `CHAR`, `CLOB`, `TEXT`, `BLOB`,
/// `REAL`, `FLOA`, `DOUB`).
fn has_affinity_keyword(dt: &DataType) -> bool {
    let s = dt.to_string().to_ascii_uppercase();
    [
        "INT", "CHAR", "CLOB", "TEXT", "BLOB", "REAL", "FLOA", "DOUB",
    ]
    .iter()
    .any(|k| s.contains(k))
}

/// Make a PostgreSQL cast mean what it says in SQLite.
///
/// SQLite picks a `CAST` target's affinity from substrings of its *name*, so
/// `CAST(x AS TIMESTAMPTZ)` is `NUMERIC` and turns `'2024-01-01 ...'` into
/// `2024`, `'true'::boolean` into `0`, a uuid into `inf`. So the target is
/// collapsed to its storage affinity first (dates/times, `json[b]`, `uuid`,
/// `interval` -> `TEXT`; `bytea` -> `BLOB`; `numeric` -> `REAL`), a boolean
/// target becomes a `CASE` over PostgreSQL's boolean literals, and a target
/// with no sane mapping is an error rather than a silently wrong value.
/// `x::date` is left to the `date()` rewrite in `common`.
fn fix_cast(expr: &mut Expr) -> Result<(), TranslateError> {
    let Expr::Cast {
        kind,
        expr: inner,
        data_type,
        ..
    } = expr
    else {
        return Ok(());
    };
    if !matches!(*kind, CastKind::DoubleColon | CastKind::Cast) {
        return Ok(());
    }
    let custom = match data_type {
        DataType::Custom(name, _) => name.to_string().to_ascii_lowercase(),
        _ => String::new(),
    };
    if matches!(data_type, DataType::Boolean | DataType::Bool)
        || matches!(custom.as_str(), "bool" | "boolean")
    {
        let tpl = "CASE lower(trim(CAST(__a AS TEXT))) \
                   WHEN 't' THEN 1 WHEN 'true' THEN 1 WHEN 'on' THEN 1 WHEN 'yes' THEN 1 \
                   WHEN 'y' THEN 1 WHEN '1' THEN 1 \
                   WHEN 'f' THEN 0 WHEN 'false' THEN 0 WHEN 'off' THEN 0 WHEN 'no' THEN 0 \
                   WHEN 'n' THEN 0 WHEN '0' THEN 0 ELSE NULL END";
        *expr = from_template(tpl, &[("__a", inner)])?;
        return Ok(());
    }
    if *data_type == DataType::Date {
        *kind = CastKind::Cast;
        return Ok(());
    }
    let target = match custom.as_str() {
        "timestamptz" | "timetz" | "timestamp" | "time" | "interval" | "jsonb" | "json"
        | "uuid" | "xml" | "inet" | "cidr" | "macaddr" | "citext" => Some(DataType::Text),
        "bytea" => Some(DataType::Blob(None)),
        "numeric" | "decimal" | "money" | "float4" | "float8" => Some(DataType::Real),
        "int2" | "int4" | "int8" | "oid" => Some(DataType::Integer(None)),
        _ => None,
    };
    let collapsed = match target {
        Some(t) => t,
        None => crate::postgres::collapse_data_type(data_type),
    };
    if matches!(collapsed, DataType::Custom(..)) || !has_affinity_keyword(&collapsed) {
        return Err(TranslateError::Unsupported(format!(
            "cast to {data_type} has no SQLite equivalent (a CAST to it would silently \
             convert to a number)"
        )));
    }
    *data_type = collapsed;
    *kind = CastKind::Cast;
    Ok(())
}

/// `left = ANY(ARRAY[..])` as `left IN (..)` (negated for `<> ALL`).
fn any_to_in(left: &Expr, right: &Expr, negated: bool) -> Option<Expr> {
    let list = match right {
        Expr::Array(a) => a.elem.clone(),
        Expr::Nested(inner) => match inner.as_ref() {
            Expr::Array(a) => a.elem.clone(),
            _ => return None,
        },
        Expr::Function(f) => {
            let n = func_name(f)?;
            if n == "current_schemas" {
                vec![str_expr(SCHEMA)]
            } else {
                return None;
            }
        }
        _ => return None,
    };
    Some(Expr::InList {
        expr: Box::new(left.clone()),
        list,
        negated,
    })
}

/// Rewrite a PostgreSQL statement's catalog references and built-ins in place.
///
/// Returns the `(placeholder, emulation SQL)` pairs
/// [`crate::catalog::splice`] needs once the statement is emitted; empty when
/// the statement touches no catalog relation.
///
/// # Errors
///
/// [`TranslateError::Unsupported`] for an unknown `pg_catalog.<relation>`.
pub(crate) fn rewrite(stmt: &mut Statement) -> Result<Vec<(String, String)>, TranslateError> {
    let mut pass = Pass {
        found: Vec::new(),
        error: None,
    };
    let _ = stmt.visit(&mut pass);
    match pass.error {
        Some(e) => Err(e),
        None => Ok(pass.found),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{CanonicalType, parse_declared};
    use crate::{Dialect, TranslateResult, translate};

    fn sql(q: &str) -> String {
        match translate(q, Dialect::PostgreSQL)
            .unwrap_or_else(|e| panic!("{q}: {e}"))
            .first()
        {
            Some(TranslateResult::Sql(s)) => s.clone(),
            other => panic!("{q}: expected Sql, got {other:?}"),
        }
    }

    #[test]
    fn version_is_postgres_shaped() {
        let s = sql("SELECT version()");
        assert!(s.contains("PostgreSQL 15.0 (litewire)"), "{s}");
        assert!(!s.contains("8.0.36"), "{s}");
    }

    #[test]
    fn session_identity_functions() {
        let s = sql("SELECT current_schema(), current_database(), current_user");
        assert!(s.contains("'public'"), "{s}");
        assert!(s.contains("'main'"), "{s}");
        assert!(s.contains("'litewire'"), "{s}");
        let s = sql("SELECT pg_catalog.current_schema()");
        assert!(s.contains("'public'"), "{s}");
    }

    #[test]
    fn unqualified_and_qualified_relations_are_substituted() {
        for q in [
            "SELECT oid, typname FROM pg_type",
            "SELECT oid, typname FROM pg_catalog.pg_type",
            "SELECT * FROM pg_catalog.pg_namespace WHERE nspname = 'public'",
            "SELECT * FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace",
            "SELECT * FROM pg_attribute",
            "SELECT * FROM pg_attrdef",
            "SELECT * FROM pg_index",
            "SELECT * FROM pg_constraint",
            "SELECT * FROM pg_description",
            "SELECT * FROM pg_enum",
            "SELECT * FROM pg_database",
            "SELECT * FROM pg_roles",
        ] {
            let s = sql(q);
            assert!(s.contains(CATALOG_MARKER), "{q}: {s}");
            assert!(!s.contains("__litewire_pg_"), "{q}: placeholder left: {s}");
        }
    }

    #[test]
    fn index_and_indexes_placeholders_do_not_collide() {
        let s = sql("SELECT * FROM pg_index i JOIN pg_indexes x ON 1 = 1");
        assert!(!s.contains("__litewire_pg_"), "{s}");
        assert!(s.contains("indexrelid"), "{s}");
        assert!(s.contains("indexdef"), "{s}");
    }

    #[test]
    fn unknown_qualified_relation_is_an_error() {
        let err = translate("SELECT * FROM pg_catalog.pg_nope", Dialect::PostgreSQL).unwrap_err();
        assert!(err.to_string().contains("pg_nope"), "{err}");
    }

    #[test]
    fn user_table_with_pg_prefix_is_untouched_unless_known() {
        let s = sql("SELECT * FROM pg_mine");
        assert!(s.contains("pg_mine") && !s.contains(CATALOG_MARKER), "{s}");
    }

    #[test]
    fn pg_type_has_real_oids_and_arrays() {
        let s = sql("SELECT oid FROM pg_type");
        for needle in [
            "16 AS oid",
            "'bool'",
            "'int4'",
            "'_int4'",
            "'jsonb'",
            "'uuid'",
            "'numeric'",
            "'timestamptz'",
        ] {
            assert!(s.contains(needle), "missing {needle}");
        }
        // Array of int4 is oid 1007 with element 23.
        assert!(s.contains("SELECT 1007, '_int4'"), "{s}");
    }

    #[test]
    fn regclass_literal_becomes_oid_lookup() {
        let s = sql("SELECT 'public.\"users\"'::regclass");
        assert!(s.contains("sqlite_master"), "{s}");
        assert!(s.contains("'users'"), "{s}");
        assert!(!s.contains("::"), "{s}");
        assert!(!s.contains("public"), "schema prefix kept: {s}");
    }

    #[test]
    fn regclass_of_expression_passes_integers_through() {
        let s = sql("SELECT a.attname FROM pg_attribute a WHERE a.attrelid = $1::regclass");
        assert!(s.contains("typeof("), "{s}");
        assert!(s.contains("sqlite_master"), "{s}");
    }

    #[test]
    fn numbered_placeholders_stay_one_parameter_when_expanded() {
        let s = sql("SELECT 1 FROM pg_attribute WHERE attrelid = $1::regclass");
        assert!(s.contains("?1"), "{s}");
        assert!(!s.contains("$1"), "{s}");
        // The regclass template repeats its argument; every copy is `?1`.
        assert!(s.matches("?1").count() >= 2, "{s}");
        assert!(!s.contains("?2"), "{s}");
    }

    #[test]
    fn regclass_literal_is_quoted_not_spliced() {
        // A hostile name stays inside its string literal.
        let s = sql("SELECT 'a''); DROP TABLE t; --'::regclass");
        assert!(s.contains("'a''); DROP TABLE t; --'"), "{s}");
        // Outside the literal there is no statement separator.
        let outside = s.replace("'a''); DROP TABLE t; --'", "''");
        assert!(!outside.contains(';'), "{s}");
    }

    #[test]
    fn format_type_is_rendered_inline() {
        let s = sql("SELECT format_type(a.atttypid, a.atttypmod) FROM pg_attribute a");
        assert!(s.contains("character varying"), "{s}");
        assert!(s.contains("double precision"), "{s}");
        assert!(!s.contains("format_type"), "{s}");
    }

    #[test]
    fn functions_become_constants_or_subqueries() {
        let s = sql("SELECT pg_get_expr(d.adbin, d.adrelid) FROM pg_attrdef d");
        assert!(s.contains("d.adbin"), "{s}");
        assert!(!s.contains("pg_get_expr"), "{s}");
        let s = sql("SELECT pg_get_constraintdef(c.oid) FROM pg_constraint c");
        assert!(s.contains("PRIMARY KEY ("), "{s}");
        assert!(!s.contains("pg_get_constraintdef"), "{s}");
        let s = sql("SELECT pg_get_indexdef(i.indexrelid) FROM pg_index i");
        assert!(s.contains("USING btree"), "{s}");
        let s = sql("SELECT obj_description(1, 'pg_class'), col_description(1, 1)");
        assert!(s.to_ascii_uppercase().contains("NULL"), "{s}");
        let s = sql("SELECT * FROM pg_class WHERE pg_table_is_visible(oid)");
        assert!(!s.contains("pg_table_is_visible"), "{s}");
        let s = sql("SELECT current_setting('server_version')");
        assert!(s.contains("15.0 (litewire)"), "{s}");
    }

    #[test]
    fn any_array_becomes_in_list() {
        let s = sql("SELECT relname FROM pg_class WHERE relkind = ANY (ARRAY['r', 'v'])");
        assert!(s.to_ascii_uppercase().contains("IN ('R', 'V')"), "{s}");
        let s = sql(
            "SELECT relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = ANY (current_schemas(false))",
        );
        assert!(s.contains("IN ('public')"), "{s}");
    }

    /// SQLite chooses a CAST's affinity from its target's *name*; every PG
    /// target must therefore be rewritten to one that keeps the value.
    #[test]
    fn casts_never_use_a_numeric_affinity_name() {
        for (src, expect) in [
            ("'2024-01-01 10:00:00+00'::timestamptz", "AS TEXT)"),
            ("'2024-01-01 10:00:00'::timestamp", "AS TEXT)"),
            ("'10:00'::time", "AS TEXT)"),
            ("'1 day'::interval", "AS TEXT)"),
            ("'550e8400-e29b-41d4-a716-446655440000'::uuid", "AS TEXT)"),
            ("'{\"a\":1}'::jsonb", "AS TEXT)"),
            ("'{\"a\":1}'::json", "AS TEXT)"),
            ("'x'::bytea", "AS BLOB)"),
            ("'1.5'::numeric(10,2)", "AS REAL)"),
            ("'7'::int4", "AS INT4)"),
            ("CAST('2024-01-01 10:00:00+00' AS timestamptz)", "AS TEXT)"),
            ("'2024-01-01'::date", "date("),
            ("'a'::varchar(10)", "AS TEXT)"),
        ] {
            let s = sql(&format!("SELECT {src}"));
            assert!(s.contains(expect), "{src}: {s}");
            assert!(!s.contains("::"), "{src}: {s}");
            for bad in [
                "TIMESTAMPTZ",
                "UUID",
                "JSONB",
                "BOOLEAN",
                "BYTEA",
                "INTERVAL",
            ] {
                assert!(
                    !s.to_ascii_uppercase().contains(&format!("AS {bad}")),
                    "{src}: {s}"
                );
            }
        }
    }

    #[test]
    fn boolean_casts_read_postgres_boolean_literals() {
        for src in [
            "'true'::boolean",
            "'t'::bool",
            "$1::boolean",
            "CAST('on' AS BOOLEAN)",
        ] {
            let s = sql(&format!("SELECT {src}"));
            assert!(s.contains("WHEN 'true' THEN 1"), "{src}: {s}");
            assert!(s.contains("WHEN 'false' THEN 0"), "{src}: {s}");
            assert!(!s.to_ascii_uppercase().contains("AS BOOL"), "{src}: {s}");
        }
    }

    #[test]
    fn cast_to_an_unmappable_type_is_an_error_not_a_wrong_value() {
        let err = translate("SELECT '1'::point", Dialect::PostgreSQL).unwrap_err();
        assert!(err.to_string().contains("point"), "{err}");
    }

    #[test]
    fn double_colon_casts_become_cast() {
        let s = sql("SELECT 1::text, '2'::int4");
        assert!(!s.contains("::"), "{s}");
        assert!(s.to_ascii_uppercase().contains("CAST("), "{s}");
    }

    #[test]
    fn regprocedure_cast_compares_by_function_name() {
        let s = sql(
            "SELECT oid FROM pg_type WHERE typinput = 'array_in(cstring,oid,integer)'::regprocedure",
        );
        assert!(s.contains("= 'array_in'"), "{s}");
    }

    #[test]
    fn no_catalog_means_no_change() {
        let s = sql("SELECT a, b FROM t WHERE a = 1");
        assert!(!s.contains(CATALOG_MARKER), "{s}");
    }

    /// The name -> oid table agrees with the type-fidelity resolver's grammar.
    #[test]
    fn type_name_table_matches_the_resolver() {
        let oid_of = |c: &CanonicalType| -> Option<i64> {
            Some(match c {
                CanonicalType::Bool => 16,
                CanonicalType::Int { bytes, .. } => match bytes {
                    1 | 2 => 21,
                    3 | 4 => 23,
                    _ => 20,
                },
                CanonicalType::Decimal { .. } => 1700,
                CanonicalType::Float32 => 700,
                CanonicalType::Float64 => 701,
                CanonicalType::Char { .. } => 1042,
                CanonicalType::Varchar { .. } => 1043,
                CanonicalType::Text { .. }
                | CanonicalType::Enum { .. }
                | CanonicalType::Set { .. } => 25,
                CanonicalType::Binary { .. }
                | CanonicalType::Varbinary { .. }
                | CanonicalType::Blob { .. } => 17,
                CanonicalType::Date => 1082,
                CanonicalType::Time { .. } => 1083,
                CanonicalType::DateTime { .. } => 1114,
                CanonicalType::Timestamp { tz, .. } => {
                    if *tz {
                        1184
                    } else {
                        1114
                    }
                }
                CanonicalType::Json => 114,
                CanonicalType::Uuid { .. } => 2950,
                CanonicalType::Bit { .. } => 1560,
                CanonicalType::Opaque { .. } => return None,
            })
        };
        for &(name, oid) in TYPE_NAME_OIDS {
            // `jsonb` is the one name the resolver folds into `Json` (114).
            if name == "jsonb" {
                assert_eq!(oid, 3802);
                continue;
            }
            // Types the resolver does not model (opaque) are extras here.
            if matches!(name, "interval" | "money") {
                assert!(oid_of(&parse_declared(name)).is_none(), "{name}");
                continue;
            }
            let canonical = parse_declared(name);
            let expect = oid_of(&canonical)
                .unwrap_or_else(|| panic!("{name} parsed as opaque: {canonical:?}"));
            // tinyint without a width is smallint here (the `(1)` form is Bool
            // and special-cased in `oid_case`).
            assert_eq!(oid, expect, "{name} -> {canonical:?}");
        }
        // tinyint(1) is the boolean idiom in both.
        assert_eq!(parse_declared("tinyint(1)"), CanonicalType::Bool);
        assert!(oid_case().contains("l LIKE 'tinyint(1)%' THEN 16"));
    }

    #[test]
    fn every_array_type_references_a_known_element() {
        let s = type_rows();
        for &(oid, name, _, _, _, array, _) in BASE_TYPES {
            assert!(
                s.contains(&format!("SELECT {array}, '_{name}'")),
                "array row for {name} ({oid})"
            );
        }
    }

    #[test]
    fn overlay_type_is_consulted_first() {
        let s = sql("SELECT atttypid FROM pg_attribute");
        let o = s.find("o.declared_type").expect("overlay referenced");
        let p = s.find("p.type = ''").expect("pragma fallback referenced");
        assert!(o < p, "overlay must precede the pragma type");
        assert!(crate::overlay::references_overlay(&s));
    }
}
