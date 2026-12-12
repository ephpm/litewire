//! MySQL-shaped views of the SQLite catalog.
//!
//! One place builds the SQLite SQL that answers "which tables, columns and
//! indexes exist" in the shape MySQL reports them. Two consumers share it:
//!
//! * the `SHOW TABLES` / `SHOW COLUMNS` / `SHOW INDEX` emulation in
//!   [`crate::metadata`], which projects the rows under MySQL's `SHOW`
//!   column names (`Field`, `Key_name`, ...), and
//! * the `information_schema` substitution in this module, which replaces
//!   a reference to `information_schema.tables` (`columns`, `statistics`,
//!   `schemata`) **inside the client's own query** with a derived table
//!   carrying MySQL's `information_schema` column names. The client's
//!   projection, `WHERE`, `ORDER BY` and `LIMIT` then run unchanged against
//!   it — nothing is filtered by pattern-matching the SQL text, so no
//!   predicate can be silently dropped.
//!
//! Name-valued columns (table, column and index names) carry
//! `COLLATE NOCASE`, so `WHERE Key_name = 'S_LIST'` matches `s_list`. That
//! mirrors MySQL, whose catalog compares column and index names
//! case-insensitively, and SQLite, whose table names are case-insensitive.
//!
//! Every table/database name interpolated here goes through [`sql_str`], a
//! quoted SQLite string literal, never a bare splice.

use std::ops::ControlFlow;

use sqlparser::ast::{
    BinaryOperator, Expr, Ident, ObjectName, Statement, TableAlias, TableFactor, Value, VisitMut,
    VisitorMut,
};

use crate::TranslateError;

/// Schemas that are *not* the user's database. Every other schema name a
/// client mentions refers to the one database litewire serves on this
/// connection (litewire has no notion of several databases).
pub(crate) const SYSTEM_SCHEMAS: [&str; 6] = [
    "information_schema",
    "mysql",
    "performance_schema",
    "sys",
    "pg_catalog",
    "sqlite_temp_master",
];

/// The schema name the emulation reports — the same value the translated
/// `DATABASE()` / `SCHEMA()` return, so `table_schema = DATABASE()` holds.
pub(crate) const SCHEMA_NAME: &str = "main";

/// Is `name` one of the [`SYSTEM_SCHEMAS`]?
pub(crate) fn is_system_schema(name: &str) -> bool {
    SYSTEM_SCHEMAS.iter().any(|s| s.eq_ignore_ascii_case(name))
}

/// Quote `s` as a SQLite string literal.
pub(crate) fn sql_str(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// The `_litewire_columns` overlay's declared type for this column, or SQL
/// `NULL` when there is no overlay row. The `o` alias is the `LEFT JOIN` to
/// [`crate::overlay::OVERLAY_COLUMNS`] that [`column_rows`] (and the
/// `SHOW CREATE TABLE` builder) establish.
///
/// The resolver consults the overlay **first** (design §6.3), and type fidelity
/// now populates it for every faithfully-captured column — the full declared
/// text, verbatim and with no affinity anchor: `char(36)`, `decimal(10,2)`, a
/// `binary(16)` width, an `enum`/`set` value list. This is what makes
/// reflection backend-independent. SQLite's own storage schema keeps `char(36)`
/// verbatim, but Turso's `pragma_table_info` normalizes it to bare `char` and
/// drops the `(36)`; reading the overlay first means the pragma is never
/// trusted for a type a backend could lose.
///
/// A query that references this must join `_litewire_columns AS o`; the wire
/// serving path ensures the overlay tables exist before running such SQL.
pub(crate) const OVERLAY_TYPE: &str = "NULLIF(TRIM(COALESCE(o.declared_type, '')), '')";

/// The declared type recovered from the stored `pragma_table_info.type`
/// (affinity anchor stripped), or `''` for a bare affinity / empty type.
///
/// Type fidelity ([`crate::types`]) preserves the declared type into the
/// stored schema — verbatim (`char(36)`, `varchar(255)`), or behind an
/// affinity anchor word when a verbatim type would resolve to a different
/// SQLite affinity (`BLOB binary(16)`, `TEXT datetime`, `REAL decimal(10,2)`).
/// This strips any such anchor. A *bare* affinity word
/// (`INTEGER`/`REAL`/`TEXT`/`BLOB`/`NUMERIC`) or an empty type carries no
/// declared type — every pre-fidelity (collapsed) column, and still every
/// integer/float/text/blob under the current policy — and yields `''`, routing
/// the affinity fallback to today's representative MySQL type. It is the
/// second step of [`effective_type`], consulted only when the overlay is empty.
const PRAGMA_EFFECTIVE_TYPE: &str = "(CASE \
    WHEN p.type = '' THEN '' \
    WHEN upper(p.type) IN ('INTEGER', 'REAL', 'TEXT', 'BLOB', 'NUMERIC') THEN '' \
    WHEN upper(p.type) LIKE 'TEXT %' THEN substr(p.type, 6) \
    WHEN upper(p.type) LIKE 'BLOB %' THEN substr(p.type, 6) \
    WHEN upper(p.type) LIKE 'REAL %' THEN substr(p.type, 6) \
    WHEN upper(p.type) LIKE 'INTEGER %' THEN substr(p.type, 9) \
    WHEN upper(p.type) LIKE 'NUMERIC %' THEN substr(p.type, 9) \
    ELSE p.type END)";

/// The resolver's effective declared type in SQL (design §6.3): the
/// `_litewire_columns` overlay row first, else the type recovered from
/// `pragma_table_info`. Still `''` only when neither carries a declared type
/// (a bare affinity), which routes to the affinity fallback. Every caller must
/// have `_litewire_columns AS o` joined (see [`OVERLAY_TYPE`]).
///
/// This is the one place the overlay-first order lives, so it is foundational
/// and backend-independent: `information_schema.columns`, `SHOW [FULL] COLUMNS`,
/// `DESCRIBE` and `SHOW CREATE TABLE` all build on it and so reflect faithfully
/// on Turso, where the bare pragma would have reported `char` for `char(36)`.
pub(crate) fn effective_type() -> String {
    format!(
        "(CASE WHEN {OVERLAY_TYPE} IS NOT NULL THEN {OVERLAY_TYPE} ELSE {PRAGMA_EFFECTIVE_TYPE} END)"
    )
}

/// Today's affinity fallback, used when the effective type is `''` (a bare
/// storage affinity): integer → `bigint`, real/numeric → `double`, text →
/// `longtext`, blob → `longblob`. `longtext`/`longblob` keep clients from
/// applying a length cap (WordPress's `wpdb` reads this). `ptype` is the SQL
/// expression (or column) holding the raw stored `pragma_table_info.type`.
fn fallback_type(ptype: &str) -> String {
    format!(
        "CASE \
         WHEN {ptype} = '' OR upper({ptype}) = 'TEXT' THEN 'longtext' \
         WHEN upper({ptype}) = 'INTEGER' THEN 'bigint' \
         WHEN upper({ptype}) IN ('REAL', 'NUMERIC') THEN 'double' \
         WHEN upper({ptype}) = 'BLOB' THEN 'longblob' \
         ELSE 'longtext' END"
    )
}

/// MySQL `COLUMN_TYPE` (full declaration, e.g. `char(36)`): the resolved
/// declared type, or the affinity fallback for a bare type. `tinyint(1)` /
/// `TINYINT` (the boolean idiom; Turso normalizes away the width) is reported
/// as `tinyint(1)` so ORMs cast the column to bool — but only when the overlay
/// carries nothing (`ov IS NULL`), so an explicit overlay declared type always
/// wins.
///
/// The three arguments are SQL expressions (or short column identifiers from an
/// enclosing subquery) for the resolved effective type `et`, the raw stored
/// type `ptype`, and the overlay declared type `ov` (SQL `NULL` when absent).
/// Taking them as identifiers lets the caller resolve `et` once in a subquery
/// rather than inline the whole resolver CASE at every use — which keeps the
/// generated SQL shallow enough for Turso's recursive-descent parser, whose
/// stack deeply nested repetition overflows.
fn column_type_expr(et: &str, ptype: &str, ov: &str) -> String {
    let fallback = fallback_type(ptype);
    // Lowercase the type keyword but keep the parenthesised remainder verbatim.
    // An `enum`/`set` member list is case-sensitive data (`enum('Alpha','Beta')`),
    // so folding it to lower case changes the column's domain — a `mysqldump`
    // replay then fails under strict mode / a `_bin` collation, or silently maps
    // `'Alpha'` rows to `'alpha'`. `char(36)` / `decimal(10,2)` are unaffected
    // (their arguments carry no letters). In `column_rows` `et` is a resolved
    // subquery identifier, so the repeated reference costs nothing there.
    format!(
        "CASE \
         WHEN upper({ptype}) IN ('TINYINT(1)', 'TINYINT') AND {ov} IS NULL THEN 'tinyint(1)' \
         WHEN {et} = '' THEN {fallback} \
         WHEN instr({et}, '(') > 0 \
           THEN lower(substr({et}, 1, instr({et}, '(') - 1)) || substr({et}, instr({et}, '(')) \
         ELSE lower({et}) END"
    )
}

/// MySQL `DATA_TYPE` (bare name, e.g. `char`): [`column_type_expr`] with the
/// `(length)` / `(p,s)` / value-list suffix removed. See [`column_type_expr`]
/// for the arguments.
fn data_type_expr(et: &str, ptype: &str, ov: &str) -> String {
    let fallback = fallback_type(ptype);
    let base = format!(
        "CASE WHEN instr({et}, '(') > 0 \
         THEN substr({et}, 1, instr({et}, '(') - 1) \
         ELSE {et} END"
    );
    format!(
        "CASE \
         WHEN upper({ptype}) IN ('TINYINT(1)', 'TINYINT') AND {ov} IS NULL THEN 'tinyint' \
         WHEN {et} = '' THEN {fallback} \
         ELSE lower(trim({base})) END"
    )
}

/// SQLite condition: does the column reflect as a character/text type (so it
/// reports a charset, collation and character length)? Checks the resolved
/// declared type `et`, not the raw stored type, so an affinity anchor word does
/// not make `TEXT datetime` look text-typed. `ptype` is the raw stored type.
fn is_text_expr(et: &str, ptype: &str) -> String {
    format!(
        "(CASE WHEN {et} = '' THEN ({ptype} = '' OR upper({ptype}) = 'TEXT') \
         ELSE (upper({et}) LIKE '%CHAR%' OR upper({et}) LIKE '%TEXT%' \
               OR upper({et}) LIKE '%CLOB%' OR upper({et}) LIKE 'ENUM%' \
               OR upper({et}) LIKE 'SET%') END)"
    )
}

/// SQL extracting the single non-negative integer inside the first `(...)` of
/// type-expression `t` (`varchar(255)` → `255`), or `NULL` when the
/// parentheses are absent or hold anything but one integer (`decimal(10,2)`,
/// `enum('a','b')`). Used for `CHARACTER_MAXIMUM_LENGTH`.
fn single_len_arg(t: &str) -> String {
    let inner = format!("substr({t}, instr({t}, '(') + 1, instr({t}, ')') - instr({t}, '(') - 1)");
    // A single non-negative integer round-trips through INTEGER<->TEXT
    // unchanged (`255` -> 255 -> `255`); `10,2`, `'a','b'`, an empty argument,
    // or one with leading zeros/spaces does not. Expressed without GLOB, which
    // the pinned sqlparser can't parse (this catalog SQL is also the oracle the
    // metadata injection tests parse).
    format!(
        "(CASE WHEN instr({t}, '(') > 0 AND instr({t}, ')') > instr({t}, '(') \
         AND ({inner}) = CAST(CAST(({inner}) AS INTEGER) AS TEXT) \
         THEN CAST(({inner}) AS INTEGER) END)"
    )
}

/// SQL for the text inside the first `(...)` of type-expression `t`, or `''`
/// when there are none. Used to split a `decimal(p,s)` argument list.
fn paren_inner(t: &str) -> String {
    format!(
        "(CASE WHEN instr({t}, '(') > 0 AND instr({t}, ')') > instr({t}, '(') \
         THEN substr({t}, instr({t}, '(') + 1, instr({t}, ')') - instr({t}, '(') - 1) \
         ELSE '' END)"
    )
}

/// SQLite condition: does the resolved declared type `t` name a fixed-point
/// `decimal`/`numeric`?
fn is_decimal(t: &str) -> String {
    format!(
        "(lower({t}) LIKE 'decimal%' OR lower({t}) LIKE 'numeric%' \
         OR lower({t}) LIKE 'dec(%' OR lower({t}) LIKE 'fixed%')"
    )
}

/// SQLite condition: does the resolved declared type `t` name a temporal type
/// that carries a fractional-seconds precision (`time`/`datetime`/`timestamp`,
/// but not `date`)?
fn is_temporal_precision(t: &str) -> String {
    format!(
        "(lower({t}) LIKE 'time%' OR lower({t}) LIKE 'datetime%' \
         OR lower({t}) LIKE 'timestamp%')"
    )
}

/// The SQLite expression mapping `pragma_table_info`'s `dflt_value` to the
/// value MySQL reports in `information_schema.COLUMNS.COLUMN_DEFAULT` /
/// `SHOW COLUMNS`.`Default`.
///
/// SQLite returns `dflt_value` as the *source text* of the DEFAULT clause, so
/// `DEFAULT NULL` comes back as the 4-character string `NULL` (not SQL NULL)
/// and a string default comes back quoted (`'foo'`). MySQL reports SQL NULL
/// for a `NULL` or absent default, and the unquoted value for a string
/// default. mysqldump emits `DEFAULT NULL` on every nullable column, so
/// without this mapping essentially every nullable column of an imported
/// schema reports the literal string `"NULL"` — which ORMs that seed form
/// fields from the default then write back verbatim. Map:
///   * absent default (`dflt_value` already SQL NULL) -> SQL NULL;
///   * the bare `NULL` keyword (any case, unquoted) -> SQL NULL;
///   * a quoted string literal -> its contents, with `''` unescaped to `'`;
///   * everything else (numbers, `CURRENT_TIMESTAMP`, expressions) -> as-is.
const COLUMN_DEFAULT: &str = "CASE \
    WHEN p.dflt_value IS NULL THEN NULL \
    WHEN upper(p.dflt_value) = 'NULL' THEN NULL \
    WHEN length(p.dflt_value) >= 2 \
        AND substr(p.dflt_value, 1, 1) = '''' \
        AND substr(p.dflt_value, length(p.dflt_value), 1) = '''' \
      THEN replace(substr(p.dflt_value, 2, length(p.dflt_value) - 2), '''''', '''') \
    ELSE p.dflt_value END";

/// Which tables a catalog query covers.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Tables<'a> {
    /// One named table (or view). Matched case-insensitively against the
    /// catalog, like SQLite resolves table names; an unknown name yields no
    /// rows.
    One(&'a str),
    /// Every user table and view.
    All,
}

impl Tables<'_> {
    /// A derived table `m(name, type)` listing the covered tables.
    fn source(self) -> String {
        // `sqlite_%` is SQLite's own internal namespace; `_litewire_%` is this
        // feature's type-fidelity overlay (design §5.2). Both are hidden from
        // every listing surface, exactly as `sqlite_sequence` is — listing
        // only: CDC/replication carries all tables generically and keeps no
        // such filter.
        let base = "SELECT name, type FROM sqlite_master WHERE type IN ('table', 'view') \
                    AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' \
                    AND name NOT LIKE '\\_litewire\\_%' ESCAPE '\\'";
        match self {
            Tables::One(t) => format!("({base} AND name = {} COLLATE NOCASE) AS m", sql_str(t)),
            Tables::All => format!("({base}) AS m"),
        }
    }
}

/// `information_schema.TABLES`-shaped rows for every user table and view.
pub(crate) fn table_rows() -> String {
    format!(
        "SELECT 'def' AS TABLE_CATALOG, '{SCHEMA_NAME}' AS TABLE_SCHEMA, \
         m.name COLLATE NOCASE AS TABLE_NAME, \
         CASE m.type WHEN 'view' THEN 'VIEW' ELSE 'BASE TABLE' END AS TABLE_TYPE, \
         CASE m.type WHEN 'view' THEN NULL ELSE 'InnoDB' END AS ENGINE, \
         10 AS VERSION, 'Dynamic' AS ROW_FORMAT, NULL AS TABLE_ROWS, \
         0 AS AVG_ROW_LENGTH, 0 AS DATA_LENGTH, 0 AS MAX_DATA_LENGTH, \
         0 AS INDEX_LENGTH, 0 AS DATA_FREE, NULL AS AUTO_INCREMENT, \
         NULL AS CREATE_TIME, NULL AS UPDATE_TIME, NULL AS CHECK_TIME, \
         'utf8mb4_unicode_ci' AS TABLE_COLLATION, NULL AS CHECKSUM, \
         '' AS CREATE_OPTIONS, '' AS TABLE_COMMENT \
         FROM {}",
        Tables::All.source()
    )
}

/// `information_schema.COLUMNS`-shaped rows for the covered tables.
///
/// Built as an inner subquery that resolves each column's effective declared
/// type (`et`), raw stored type (`ptype`) and overlay declared type (`ov`)
/// **once** into named columns, wrapped by an outer projection that derives
/// every MySQL field from those short identifiers. Resolving once matters: the
/// overlay-first resolver CASE is large, and inlining it at each type-detail
/// field (`DATA_TYPE`, `COLUMN_TYPE`, the text/length checks) produced SQL deep
/// enough to overflow Turso's recursive-descent parser.
pub(crate) fn column_rows(tables: Tables<'_>) -> String {
    // ── inner subquery: resolve each column's type once, LEFT-joining the
    //    overlay so the declared type survives a backend pragma that drops it ─
    // UNI: the column is the whole of a single-column UNIQUE index.
    // MUL: the column leads some other index. (PRI > UNI > MUL, as MySQL.)
    let uni = "EXISTS (SELECT 1 FROM pragma_index_list(m.name) AS il \
               WHERE il.\"unique\" = 1 \
               AND (SELECT count(*) FROM pragma_index_info(il.name)) = 1 \
               AND (SELECT ii.name FROM pragma_index_info(il.name) AS ii) = p.name)";
    let mul = "EXISTS (SELECT 1 FROM pragma_index_list(m.name) AS il \
               JOIN pragma_index_info(il.name) AS ii \
               WHERE ii.seqno = 0 AND ii.name = p.name)";
    // An INTEGER PRIMARY KEY is SQLite's rowid alias: it auto-assigns. This
    // reads the *raw* stored type (exactly `INTEGER`), which is correct —
    // fidelity never stores a preserved type as bare `INTEGER`, and an integer
    // PK still collapses to `INTEGER` to keep the rowid alias.
    let auto = "p.pk = 1 AND upper(p.type) = 'INTEGER' \
                AND (SELECT count(*) FROM pragma_table_info(m.name) AS q WHERE q.pk > 0) = 1";
    let et = effective_type();
    let inner = format!(
        "SELECT m.name AS tname, p.cid AS cid, p.name AS cname, \
         p.\"notnull\" AS c_notnull, p.pk AS c_pk, \
         {COLUMN_DEFAULT} AS col_default, \
         {et} AS et, {OVERLAY_TYPE} AS ov, p.type AS ptype, \
         o.charset AS o_charset, o.collation AS o_collation, \
         CASE WHEN {uni} THEN 1 ELSE 0 END AS is_uni, \
         CASE WHEN {mul} THEN 1 ELSE 0 END AS is_mul, \
         CASE WHEN {auto} THEN 1 ELSE 0 END AS is_auto \
         FROM {} JOIN pragma_table_info(m.name) AS p \
         LEFT JOIN {OVERLAY_COLUMNS} AS o \
           ON o.table_name = m.name COLLATE NOCASE AND o.column_name = p.name COLLATE NOCASE",
        tables.source(),
        OVERLAY_COLUMNS = crate::overlay::OVERLAY_COLUMNS,
    );

    // ── outer projection: derive every MySQL field from the resolved columns ─
    let data_type = data_type_expr("et", "ptype", "ov");
    let column_type = column_type_expr("et", "ptype", "ov");
    let is_text = is_text_expr("et", "ptype");
    // CHARACTER_MAXIMUM_LENGTH: the declared `(n)` for char/varchar; the
    // historical 4294967295 for unbounded text / enum / set (no single-int
    // argument). `CHARACTER_OCTET_LENGTH` mirrors it.
    let char_len = format!(
        "CASE WHEN {is_text} THEN COALESCE({}, 4294967295) END",
        single_len_arg("et")
    );
    // NUMERIC_PRECISION / NUMERIC_SCALE: parsed from a `decimal(p,s)` argument
    // list (MySQL's DECIMAL defaults are 10,0 when omitted). Only decimals
    // report these; integers/floats keep NULL (litewire does not preserve
    // integer display width — design limitation).
    let paren = paren_inner("et");
    let precision = format!(
        "CAST(CASE WHEN {dec} THEN \
           CASE WHEN {paren} = '' THEN 10 \
                WHEN instr({paren}, ',') > 0 THEN substr({paren}, 1, instr({paren}, ',') - 1) \
                ELSE {paren} END \
         END AS INTEGER)",
        dec = is_decimal("et"),
    );
    let scale = format!(
        "CAST(CASE WHEN {dec} THEN \
           CASE WHEN {paren} = '' THEN 0 \
                WHEN instr({paren}, ',') > 0 THEN substr({paren}, instr({paren}, ',') + 1) \
                ELSE 0 END \
         END AS INTEGER)",
        dec = is_decimal("et"),
    );
    // DATETIME_PRECISION: the fractional-seconds `(p)` for time/datetime/
    // timestamp (0 when omitted); NULL for date and non-temporal types.
    let dt_precision = format!(
        "CAST(CASE WHEN {temporal} THEN COALESCE({}, 0) END AS INTEGER)",
        single_len_arg("et"),
        temporal = is_temporal_precision("et"),
    );
    // Collation / charset: the overlay's when the app declared one, else the
    // server default for a text column.
    let charset =
        format!("CASE WHEN {is_text} THEN COALESCE(NULLIF(o_charset, ''), 'utf8mb4') END");
    let collation = format!(
        "CASE WHEN {is_text} THEN COALESCE(NULLIF(o_collation, ''), 'utf8mb4_unicode_ci') END"
    );
    format!(
        "SELECT 'def' AS TABLE_CATALOG, '{SCHEMA_NAME}' AS TABLE_SCHEMA, \
         tname COLLATE NOCASE AS TABLE_NAME, \
         cname COLLATE NOCASE AS COLUMN_NAME, \
         cid + 1 AS ORDINAL_POSITION, \
         col_default AS COLUMN_DEFAULT, \
         CASE WHEN c_notnull = 1 OR c_pk > 0 THEN 'NO' ELSE 'YES' END AS IS_NULLABLE, \
         {data_type} AS DATA_TYPE, \
         {char_len} AS CHARACTER_MAXIMUM_LENGTH, \
         {char_len} AS CHARACTER_OCTET_LENGTH, \
         {precision} AS NUMERIC_PRECISION, {scale} AS NUMERIC_SCALE, \
         {dt_precision} AS DATETIME_PRECISION, \
         {charset} AS CHARACTER_SET_NAME, \
         {collation} AS COLLATION_NAME, \
         {column_type} AS COLUMN_TYPE, \
         CASE WHEN c_pk > 0 THEN 'PRI' WHEN is_uni = 1 THEN 'UNI' WHEN is_mul = 1 THEN 'MUL' \
           ELSE '' END AS COLUMN_KEY, \
         CASE WHEN is_auto = 1 THEN 'auto_increment' ELSE '' END AS EXTRA, \
         'select,insert,update,references' AS PRIVILEGES, \
         '' AS COLUMN_COMMENT, '' AS GENERATION_EXPRESSION, NULL AS SRS_ID \
         FROM ({inner}) AS c"
    )
}

/// SQLite SQL producing MySQL `SHOW CREATE TABLE <table>` output: one row
/// `(Table, Create Table)` whose second column is valid MySQL DDL rendered
/// from the resolver — backticked identifiers, faithful column types
/// (`` `id` char(36) NOT NULL ``), `PRIMARY KEY` / `UNIQUE KEY` / `KEY`
/// clauses, and `ENGINE=` / `DEFAULT CHARSET=` taken from the
/// [`crate::overlay::OVERLAY_TABLES`] row when present. No row for an unknown
/// table (as MySQL errors; the wire layer maps the empty result the same way
/// the old passthrough did).
///
/// This is what makes `mysqldump` against litewire emit loadable MySQL: the
/// dump replays this DDL, and litewire's own `CREATE TABLE` translator parses
/// every construct it produces. References the overlay tables, so the serving
/// path must ensure they exist first (see the MySQL session's overlay
/// bootstrap).
pub(crate) fn create_table_sql(table: &str) -> String {
    // The table name is a literal here, spliced into every `pragma_*` call and
    // overlay lookup. It cannot be the correlated `sqlite_master.name`: SQLite
    // has no LATERAL, so a table-valued function nested inside a derived table
    // (as the column/key list subqueries are) cannot take its argument from the
    // enclosing query — the whole concatenation would evaluate to NULL. Passing
    // the name as a literal keeps each subquery self-contained; `pragma_*`
    // resolves the table case-insensitively, as the outer match does.
    let lit = sql_str(table);
    // Resolve each column's effective type (`et`) and overlay type (`ov`) once
    // in an inner subquery (as [`column_rows`] does), then derive the column
    // line from the short identifiers. `column_type_expr` now references `et`
    // several times — to lowercase the keyword while keeping an enum/set member
    // list's case — so inlining the full `effective_type()` CASE at every use
    // would repeat it and deepen the SQL enough to worry Turso's parser.
    let column_type = column_type_expr("et", "ptype", "ov");
    // Index name as MySQL knows it (mirrors [`index_rows`]): the table prefix
    // the translator adds is stripped, and an inline-UNIQUE `sqlite_autoindex`
    // is named after its first column.
    let index_name = format!(
        "CASE \
        WHEN il.origin = 'u' AND il.name LIKE 'sqlite\\_autoindex\\_%' ESCAPE '\\' \
          THEN (SELECT x.name FROM pragma_index_info(il.name) AS x WHERE x.seqno = 0) \
        WHEN length(il.name) > length({lit}) + 2 \
          AND substr(il.name, 1, length({lit}) + 2) = {lit} || '__' COLLATE NOCASE \
          THEN substr(il.name, length({lit}) + 3) \
        ELSE il.name END"
    );
    // AUTO_INCREMENT: the single-column INTEGER PRIMARY KEY rowid alias (see
    // [`column_rows`]), resolved once in the inner subquery.
    let is_auto = format!(
        "CASE WHEN p.pk = 1 AND upper(p.type) = 'INTEGER' \
           AND (SELECT count(*) FROM pragma_table_info({lit}) AS q WHERE q.pk > 0) = 1 \
         THEN 1 ELSE 0 END"
    );
    let et = effective_type();
    let cols = format!(
        "(SELECT group_concat(line, ',' || char(10)) FROM (\
           SELECT '  `' || replace(cname, '`', '``') || '` ' || ({column_type}) \
             || (CASE WHEN c_notnull = 1 OR c_pk > 0 THEN ' NOT NULL' ELSE '' END) \
             || (CASE WHEN c_default IS NOT NULL THEN ' DEFAULT ' || c_default \
                      WHEN c_notnull = 0 AND c_pk = 0 THEN ' DEFAULT NULL' \
                      ELSE '' END) \
             || (CASE WHEN is_auto = 1 THEN ' AUTO_INCREMENT' ELSE '' END) AS line, cid \
           FROM (SELECT p.name AS cname, p.\"notnull\" AS c_notnull, p.pk AS c_pk, \
                   p.dflt_value AS c_default, p.cid AS cid, p.type AS ptype, \
                   {et} AS et, {OVERLAY_TYPE} AS ov, {is_auto} AS is_auto \
                 FROM pragma_table_info({lit}) AS p \
                 LEFT JOIN {cols_tbl} AS o \
                   ON o.table_name = {lit} COLLATE NOCASE AND o.column_name = p.name COLLATE NOCASE) \
           ORDER BY cid))",
        cols_tbl = crate::overlay::OVERLAY_COLUMNS,
    );
    let pk = format!(
        "(SELECT CASE WHEN count(*) = 0 THEN '' \
               ELSE ',' || char(10) || '  PRIMARY KEY (' \
                    || group_concat('`' || replace(name2, '`', '``') || '`', ',') || ')' END \
               FROM (SELECT pp.name AS name2 FROM pragma_table_info({lit}) AS pp \
                     WHERE pp.pk > 0 ORDER BY pp.pk))"
    );
    let keys = format!(
        "(SELECT COALESCE(group_concat(kline, ''), '') FROM (\
           SELECT ',' || char(10) || '  ' \
             || (CASE WHEN il.\"unique\" = 1 THEN 'UNIQUE KEY' ELSE 'KEY' END) \
             || ' `' || replace({index_name}, '`', '``') || '` (' \
             || (SELECT group_concat('`' || replace(ii.name, '`', '``') || '`', ',') FROM (\
                   SELECT iii.name AS name FROM pragma_index_info(il.name) AS iii \
                   ORDER BY iii.seqno) AS ii) \
             || ')' AS kline \
           FROM pragma_index_list({lit}) AS il WHERE il.origin <> 'pk' \
           ORDER BY il.\"unique\" DESC, il.seq DESC))"
    );
    let suffix = format!(
        "' ENGINE=' || COALESCE((SELECT NULLIF(t.engine, '') FROM {tbls} AS t \
           WHERE t.table_name = {lit} COLLATE NOCASE), 'InnoDB') \
         || ' DEFAULT CHARSET=' || COALESCE((SELECT NULLIF(t.charset, '') FROM {tbls} AS t \
           WHERE t.table_name = {lit} COLLATE NOCASE), 'utf8mb4')",
        tbls = crate::overlay::OVERLAY_TABLES,
    );
    format!(
        "SELECT name AS \"Table\", \
         'CREATE TABLE `' || replace(name, '`', '``') || '` (' || char(10) \
         || {cols} || {pk} || {keys} || char(10) || ')' || {suffix} AS \"Create Table\" \
         FROM sqlite_master WHERE type = 'table' AND name = {lit} COLLATE NOCASE"
    )
}

/// `information_schema.STATISTICS`-shaped rows (one per index column) for
/// the covered tables, plus a hidden `__ord` sort key that lists `PRIMARY`
/// first and the remaining indexes in creation order, as MySQL does.
///
/// The primary key is synthesized from `pragma_table_info` (an `INTEGER
/// PRIMARY KEY` has no index of its own in SQLite); the automatic index
/// SQLite builds for any other primary key (`origin = 'pk'`) is therefore
/// skipped so the key is not listed twice.
///
/// Index names are reported as MySQL knows them: the table prefix the
/// translator adds (`subscribers__s_list`, see
/// [`crate::mysql::sqlite_index_name`]) is removed, and SQLite's
/// `sqlite_autoindex_*` for an inline `UNIQUE` column constraint is named
/// after its first column, as MySQL names an unnamed key. Indexes created
/// under their bare name by an older litewire show unchanged.
pub(crate) fn index_rows(tables: Tables<'_>) -> String {
    let src = tables.source();
    let index_name = "CASE \
        WHEN il.origin = 'u' AND il.name LIKE 'sqlite\\_autoindex\\_%' ESCAPE '\\' \
          THEN (SELECT x.name FROM pragma_index_info(il.name) AS x WHERE x.seqno = 0) \
        WHEN length(il.name) > length(m.name) + 2 \
          AND substr(il.name, 1, length(m.name) + 2) = m.name || '__' COLLATE NOCASE \
          THEN substr(il.name, length(m.name) + 3) \
        ELSE il.name END";
    format!(
        "SELECT m.name COLLATE NOCASE AS TABLE_NAME, 0 AS NON_UNIQUE, \
         'PRIMARY' COLLATE NOCASE AS INDEX_NAME, p.pk AS SEQ_IN_INDEX, \
         p.name COLLATE NOCASE AS COLUMN_NAME, '' AS NULLABLE, -1000000000 AS __ord \
         FROM {src} JOIN pragma_table_info(m.name) AS p WHERE p.pk > 0 \
         UNION ALL \
         SELECT m.name, 1 - il.\"unique\", {index_name}, ii.seqno + 1, ii.name, \
         CASE WHEN c.\"notnull\" = 1 OR c.pk > 0 THEN '' ELSE 'YES' END, -il.seq \
         FROM {src} JOIN pragma_index_list(m.name) AS il \
         JOIN pragma_index_info(il.name) AS ii \
         LEFT JOIN pragma_table_info(m.name) AS c ON c.name = ii.name \
         WHERE il.origin <> 'pk'"
    )
}

/// `information_schema.STATISTICS`-shaped rows with every MySQL column.
fn statistics_rows() -> String {
    format!(
        "SELECT 'def' AS TABLE_CATALOG, '{SCHEMA_NAME}' AS TABLE_SCHEMA, TABLE_NAME, \
         NON_UNIQUE, '{SCHEMA_NAME}' AS INDEX_SCHEMA, INDEX_NAME, SEQ_IN_INDEX, \
         COLUMN_NAME, 'A' AS COLLATION, NULL AS CARDINALITY, NULL AS SUB_PART, \
         NULL AS PACKED, NULLABLE, 'BTREE' AS INDEX_TYPE, '' AS COMMENT, \
         '' AS INDEX_COMMENT, 'YES' AS IS_VISIBLE, NULL AS EXPRESSION \
         FROM ({}) ORDER BY TABLE_NAME, __ord, SEQ_IN_INDEX",
        index_rows(Tables::All)
    )
}

/// `information_schema.SCHEMATA`-shaped rows: the one database.
fn schemata_rows() -> String {
    format!(
        "SELECT 'def' AS CATALOG_NAME, '{SCHEMA_NAME}' COLLATE NOCASE AS SCHEMA_NAME, \
         'utf8mb4' AS DEFAULT_CHARACTER_SET_NAME, \
         'utf8mb4_unicode_ci' AS DEFAULT_COLLATION_NAME, NULL AS SQL_PATH, \
         'NO' AS DEFAULT_ENCRYPTION"
    )
}

/// SQLite expression naming foreign key `f` of table `m` the way MySQL
/// names an unnamed InnoDB one (`<table>_ibfk_<n>`). SQLite foreign keys
/// carry no names; `f.id` is stable per table, so the name is too.
const FK_NAME: &str = "(m.name || '_ibfk_' || (f.id + 1)) COLLATE NOCASE";

/// `information_schema.KEY_COLUMN_USAGE`-shaped rows: one per foreign key
/// column, derived from `pragma_foreign_key_list`. Primary and unique key
/// columns are not listed (SQLite names no such constraints); an implicit
/// reference to the parent's primary key (`REFERENCES t`) is resolved to
/// the parent's key column at the same position.
///
/// The integer columns are `CAST(.. AS INTEGER)`: on Turso a prepared
/// (binary-protocol) select of an integer *expression* read through a derived
/// table drops the connection unless the expression carries a declared type
/// (the same happens for `information_schema.columns.ORDINAL_POSITION`).
fn key_column_usage_rows() -> String {
    format!(
        "SELECT 'def' AS CONSTRAINT_CATALOG, '{SCHEMA_NAME}' AS CONSTRAINT_SCHEMA, \
         {FK_NAME} AS CONSTRAINT_NAME, 'def' AS TABLE_CATALOG, \
         '{SCHEMA_NAME}' AS TABLE_SCHEMA, m.name COLLATE NOCASE AS TABLE_NAME, \
         f.\"from\" COLLATE NOCASE AS COLUMN_NAME, \
         CAST(f.seq + 1 AS INTEGER) AS ORDINAL_POSITION, \
         CAST(f.seq + 1 AS INTEGER) AS POSITION_IN_UNIQUE_CONSTRAINT, \
         '{SCHEMA_NAME}' AS REFERENCED_TABLE_SCHEMA, \
         f.\"table\" COLLATE NOCASE AS REFERENCED_TABLE_NAME, \
         COALESCE(NULLIF(f.\"to\", ''), k.name) COLLATE NOCASE AS REFERENCED_COLUMN_NAME \
         FROM {} JOIN pragma_foreign_key_list(m.name) AS f \
         LEFT JOIN pragma_table_info(f.\"table\") AS k ON k.pk = f.seq + 1",
        Tables::All.source()
    )
}

/// `information_schema.REFERENTIAL_CONSTRAINTS`-shaped rows: one per foreign
/// key, derived from `pragma_foreign_key_list` (see [`key_column_usage_rows`]
/// for the constraint naming).
fn referential_constraints_rows() -> String {
    format!(
        "SELECT 'def' AS CONSTRAINT_CATALOG, '{SCHEMA_NAME}' AS CONSTRAINT_SCHEMA, \
         {FK_NAME} AS CONSTRAINT_NAME, 'def' AS UNIQUE_CONSTRAINT_CATALOG, \
         '{SCHEMA_NAME}' AS UNIQUE_CONSTRAINT_SCHEMA, \
         'PRIMARY' AS UNIQUE_CONSTRAINT_NAME, 'NONE' AS MATCH_OPTION, \
         f.on_update AS UPDATE_RULE, f.on_delete AS DELETE_RULE, \
         m.name COLLATE NOCASE AS TABLE_NAME, \
         f.\"table\" COLLATE NOCASE AS REFERENCED_TABLE_NAME \
         FROM {} JOIN pragma_foreign_key_list(m.name) AS f WHERE f.seq = 0",
        Tables::All.source()
    )
}

/// `information_schema.TABLE_CONSTRAINTS`-shaped rows: each table's primary
/// key and each foreign key (named as in [`key_column_usage_rows`]). `UNIQUE`
/// and `CHECK` constraints are not listed: SQLite names neither, and its
/// `CHECK` clauses are not introspectable.
fn table_constraints_rows() -> String {
    let src = Tables::All.source();
    format!(
        "SELECT 'def' AS CONSTRAINT_CATALOG, '{SCHEMA_NAME}' AS CONSTRAINT_SCHEMA, \
         'PRIMARY' COLLATE NOCASE AS CONSTRAINT_NAME, '{SCHEMA_NAME}' AS TABLE_SCHEMA, \
         m.name COLLATE NOCASE AS TABLE_NAME, 'PRIMARY KEY' AS CONSTRAINT_TYPE, \
         'YES' AS ENFORCED \
         FROM {src} WHERE m.type = 'table' \
         AND EXISTS (SELECT 1 FROM pragma_table_info(m.name) AS p WHERE p.pk > 0) \
         UNION ALL \
         SELECT 'def', '{SCHEMA_NAME}', {FK_NAME}, '{SCHEMA_NAME}', \
         m.name COLLATE NOCASE, 'FOREIGN KEY', 'YES' \
         FROM {src} JOIN pragma_foreign_key_list(m.name) AS f WHERE f.seq = 0"
    )
}

/// `information_schema.CHECK_CONSTRAINTS`-shaped rows: always empty. SQLite
/// keeps `CHECK` clauses only inside the table's `CREATE` text.
fn check_constraints_rows() -> String {
    format!(
        "SELECT 'def' AS CONSTRAINT_CATALOG, '{SCHEMA_NAME}' AS CONSTRAINT_SCHEMA, \
         '' AS CONSTRAINT_NAME, '' AS CHECK_CLAUSE WHERE 0"
    )
}

// ── information_schema substitution ─────────────────────────────────────────

/// Placeholder table names spliced into the AST and replaced with the
/// emulation subquery after emission. The odd spelling keeps them from
/// colliding with anything a client writes.
const PLACEHOLDER_PREFIX: &str = "__litewire_is_";

/// An emulated table: its canonical name and the builder of its SQL.
type Emulation = (&'static str, fn() -> String);

/// The emulation for `information_schema.<table>`, if there is one.
fn emulation_for(table: &str) -> Option<Emulation> {
    match table.to_ascii_lowercase().as_str() {
        "tables" => Some(("tables", table_rows)),
        "columns" => Some(("columns", || column_rows(Tables::All))),
        "statistics" => Some(("statistics", statistics_rows)),
        "schemata" => Some(("schemata", schemata_rows)),
        "key_column_usage" => Some(("key_column_usage", key_column_usage_rows)),
        "table_constraints" => Some(("table_constraints", table_constraints_rows)),
        "check_constraints" => Some(("check_constraints", check_constraints_rows)),
        "referential_constraints" => {
            Some(("referential_constraints", referential_constraints_rows))
        }
        _ => None,
    }
}

/// Unquoted text of each part of an object name.
fn name_parts(name: &ObjectName) -> Vec<&str> {
    name.0
        .iter()
        .filter_map(|p| p.as_ident().map(|i| i.value.as_str()))
        .collect()
}

/// Columns whose comparisons name a schema and therefore get rewritten by
/// [`SchemaPredicates`].
fn is_schema_column(expr: &Expr) -> bool {
    let ident = match expr {
        Expr::Identifier(i) => i,
        Expr::CompoundIdentifier(parts) => match parts.last() {
            Some(i) => i,
            None => return false,
        },
        _ => return false,
    };
    [
        "table_schema",
        "schema_name",
        "index_schema",
        "constraint_schema",
        "referenced_table_schema",
    ]
    .iter()
    .any(|c| ident.value.eq_ignore_ascii_case(c))
}

/// Replaces `information_schema.<t>` table references with placeholders.
struct Substitute {
    /// `(placeholder, emulation SQL)` pairs to splice in after emission.
    found: Vec<(String, String)>,
}

impl VisitorMut for Substitute {
    type Break = TranslateError;

    fn pre_visit_table_factor(&mut self, tf: &mut TableFactor) -> ControlFlow<Self::Break> {
        let TableFactor::Table {
            name, alias, args, ..
        } = tf
        else {
            return ControlFlow::Continue(());
        };
        let parts = name_parts(name);
        let [schema, table] = parts.as_slice() else {
            return ControlFlow::Continue(());
        };
        if !schema.eq_ignore_ascii_case("information_schema") || args.is_some() {
            return ControlFlow::Continue(());
        }
        let Some((canonical, build)) = emulation_for(table) else {
            return ControlFlow::Break(TranslateError::Unsupported(format!(
                "information_schema.{table} is not emulated by litewire \
                 (supported: tables, columns, statistics, schemata, \
                 key_column_usage, referential_constraints, table_constraints, \
                 check_constraints)"
            )));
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

/// Rewrites comparisons against a schema-name column.
///
/// litewire serves exactly one database per connection, under whatever name
/// the client connected with — a name the stateless translator never sees.
/// So `table_schema = 'shop'` (or `= DATABASE()`, or `= ?` with the bound
/// database name, as Laravel <= 10 sends) means "this database" and becomes
/// true, while a comparison against a system schema (`'mysql'`,
/// `'information_schema'`, ...) becomes false. A bound placeholder is kept
/// in place (`(? IS NULL OR 1)`) so the statement's parameter count does
/// not change.
struct SchemaPredicates;

impl SchemaPredicates {
    /// The truth value a schema comparison against `other` reduces to.
    fn reduce(other: &Expr) -> Option<Expr> {
        let one = || Expr::value(Value::Number("1".into(), false));
        let zero = || Expr::value(Value::Number("0".into(), false));
        match other {
            Expr::Value(v) => match &v.value {
                Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => {
                    Some(if is_system_schema(s) { zero() } else { one() })
                }
                Value::Placeholder(_) => Some(Expr::Nested(Box::new(Expr::BinaryOp {
                    left: Box::new(Expr::IsNull(Box::new(other.clone()))),
                    op: BinaryOperator::Or,
                    right: Box::new(one()),
                }))),
                _ => None,
            },
            // DATABASE() / SCHEMA() and other expressions naming the
            // current schema.
            Expr::Function(_) => Some(one()),
            _ => None,
        }
    }
}

impl VisitorMut for SchemaPredicates {
    type Break = ();

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        let replacement = match expr {
            Expr::BinaryOp {
                left,
                op: BinaryOperator::Eq,
                right,
            } => {
                if is_schema_column(left) {
                    Self::reduce(right)
                } else if is_schema_column(right) {
                    Self::reduce(left)
                } else {
                    None
                }
            }
            Expr::InList {
                expr: col,
                list,
                negated: false,
            } if is_schema_column(col) => {
                let reduced: Option<Vec<Expr>> = list.iter().map(Self::reduce).collect();
                reduced.map(|terms| {
                    let joined = terms
                        .into_iter()
                        .reduce(|a, b| Expr::BinaryOp {
                            left: Box::new(a),
                            op: BinaryOperator::Or,
                            right: Box::new(b),
                        })
                        .unwrap_or_else(|| Expr::value(Value::Number("0".into(), false)));
                    Expr::Nested(Box::new(joined))
                })
            }
            _ => None,
        };
        if let Some(r) = replacement {
            *expr = r;
        }
        ControlFlow::Continue(())
    }
}

/// Cheap pre-check: could `sql` reference `information_schema` at all?
pub(crate) fn mentions_information_schema(sql: &str) -> bool {
    sql.to_ascii_lowercase().contains("information_schema")
}

/// Replace every `information_schema.{tables,columns,statistics,schemata}`
/// reference in `stmt` with a placeholder table and rewrite schema-name
/// predicates (see [`SchemaPredicates`]).
///
/// Returns the `(placeholder, emulation SQL)` pairs [`splice`] needs after
/// the statement is emitted; empty when the statement touches no
/// `information_schema` table.
///
/// # Errors
///
/// [`TranslateError::Unsupported`] for an `information_schema` table that is
/// not emulated — an error, never an empty or unrelated result.
pub(crate) fn substitute_information_schema(
    stmt: &mut Statement,
) -> Result<Vec<(String, String)>, TranslateError> {
    let mut sub = Substitute { found: Vec::new() };
    if let ControlFlow::Break(e) = stmt.visit(&mut sub) {
        return Err(e);
    }
    if !sub.found.is_empty() {
        let _ = stmt.visit(&mut SchemaPredicates);
        let _ = stmt.visit(&mut NameAsWritten);
    }
    Ok(sub.found)
}

/// Gives every bare column in a projection an explicit alias spelled as
/// the client wrote it.
///
/// MySQL names a result column after the select-list text, so
/// `SELECT row_format FROM information_schema.tables` yields a column
/// `row_format` and PHP's `$row['row_format']` finds it. SQLite engines
/// name a column taken from a derived table after the derived table's own
/// column (`ROW_FORMAT`), and PHP array keys are case-sensitive.
struct NameAsWritten;

impl NameAsWritten {
    fn alias_projection(body: &mut sqlparser::ast::SetExpr) {
        use sqlparser::ast::{SelectItem, SetExpr};
        match body {
            SetExpr::Select(select) => {
                for item in &mut select.projection {
                    let alias = match item {
                        SelectItem::UnnamedExpr(Expr::Identifier(id)) => id.clone(),
                        SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts)) => {
                            match parts.last() {
                                Some(id) => id.clone(),
                                None => continue,
                            }
                        }
                        _ => continue,
                    };
                    if let SelectItem::UnnamedExpr(expr) = item {
                        *item = SelectItem::ExprWithAlias {
                            expr: expr.clone(),
                            alias: Ident::with_quote('`', alias.value),
                        };
                    }
                }
            }
            SetExpr::SetOperation { left, right, .. } => {
                Self::alias_projection(left);
                Self::alias_projection(right);
            }
            SetExpr::Query(q) => Self::alias_projection(&mut q.body),
            _ => {}
        }
    }
}

impl VisitorMut for NameAsWritten {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut sqlparser::ast::Query) -> ControlFlow<()> {
        Self::alias_projection(&mut query.body);
        ControlFlow::Continue(())
    }
}

/// Splice emulation subqueries over the placeholders in emitted SQL.
pub(crate) fn splice(mut sql: String, found: &[(String, String)]) -> String {
    for (placeholder, emulation) in found {
        sql = sql.replace(placeholder.as_str(), &format!("({emulation})"));
    }
    sql
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sql_str_doubles_quotes() {
        assert_eq!(sql_str("a'b"), "'a''b'");
    }

    #[test]
    fn system_schemas_are_case_insensitive() {
        assert!(is_system_schema("INFORMATION_SCHEMA"));
        assert!(is_system_schema("mysql"));
        assert!(!is_system_schema("sendy"));
    }

    #[test]
    fn one_table_source_is_quoted() {
        let src = Tables::One("o'brien").source();
        assert!(src.contains("'o''brien'"), "{src}");
    }
}
