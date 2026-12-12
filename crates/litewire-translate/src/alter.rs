//! MySQL `ALTER TABLE` column changes SQLite cannot do in place.
//!
//! SQLite's `ALTER TABLE` adds, drops and renames columns but cannot change
//! a column's type, nullability or default. MySQL migrations do that all
//! the time: `MODIFY [COLUMN] c <def>`, `CHANGE [COLUMN] old new <def>`,
//! `ALTER [COLUMN] c {SET DEFAULT x | DROP DEFAULT}`. SQLite's documented
//! answer is to rebuild the table — create the new shape under a temporary
//! name, copy the rows, drop the old table, rename the new one, recreate
//! its indexes and triggers — inside one transaction
//! (<https://www.sqlite.org/lang_altertable.html#otheralter>).
//!
//! The translator cannot do that alone: it needs the table's current
//! definition, which only the database knows. So translation produces a
//! [`ColumnRebuild`] plan ([`crate::TranslateResult::RebuildTable`]), the
//! session reads the table's `CREATE` statement and dependents from
//! `sqlite_master`, and [`ColumnRebuild::statements`] (pure, unit-tested)
//! turns the three into the statements to run.
//!
//! What carries over: rows (copied column by column, so a type change
//! re-applies SQLite affinity — `'12'` becomes `12` in an INTEGER column),
//! the column order, every other column untouched, the table's `PRIMARY
//! KEY` / `UNIQUE` constraints, inline `PRIMARY KEY` on a redefined column
//! (MySQL's `MODIFY id INT AUTO_INCREMENT` does not drop the key, which in
//! SQLite is a column option), and indexes and triggers, renamed columns
//! included. Views that name a renamed column are not rewritten.

use std::ops::ControlFlow;

use sqlparser::ast::{
    ColumnDef, ColumnOption, ColumnOptionDef, Expr, Ident, ObjectName, Statement, VisitMut,
    VisitorMut,
};
use sqlparser::dialect::SQLiteDialect;
use sqlparser::parser::Parser;

use crate::TranslateError;

/// One column change of a [`ColumnRebuild`].
#[derive(Debug, Clone, PartialEq)]
pub enum ColumnChange {
    /// `MODIFY c <def>` (`old == new`) or `CHANGE old new <def>`: the column
    /// gets this definition (already translated for SQLite).
    Redefine {
        /// Current column name.
        old: String,
        /// The definition, including the (possibly new) name.
        def: ColumnDef,
    },
    /// `ALTER c SET DEFAULT <expr>` (`Some`) / `DROP DEFAULT` (`None`).
    Default {
        /// Column name.
        column: String,
        /// The new default.
        value: Option<Expr>,
    },
    /// `ALTER c SET NOT NULL` (`true`) / `DROP NOT NULL` (`false`).
    NotNull {
        /// Column name.
        column: String,
        /// Whether the column becomes `NOT NULL`.
        not_null: bool,
    },
    /// `... FIRST` (`after: None`) / `... AFTER c`: move the column.
    Move {
        /// Column to move (its name after any rename in this rebuild).
        column: String,
        /// The column it goes after; `None` = first.
        after: Option<String>,
    },
}

/// A table rebuild that applies MySQL column changes. See the module docs.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnRebuild {
    /// The table, unquoted.
    pub table: String,
    /// The changes, in statement order.
    pub changes: Vec<ColumnChange>,
}

/// Name of the temporary table a rebuild builds into.
fn temp_name(table: &str) -> String {
    format!("__litewire_rebuild_{table}")
}

fn quote(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn unsupported(msg: impl Into<String>) -> TranslateError {
    TranslateError::Unsupported(msg.into())
}

/// The five affinity-anchor words type fidelity may prepend to a declared type
/// in the stored schema (`TEXT datetime`, `REAL decimal(10,2)`, `BLOB
/// binary(16)`, `INTEGER boolean`). Kept in step with [`crate::types`].
const ANCHOR_WORDS: [&str; 5] = ["INTEGER", "NUMERIC", "REAL", "TEXT", "BLOB"];

/// Column-definition keywords that may follow a type in a stored SQLite
/// `CREATE TABLE`. A *bare* affinity word (a collapsed column's stored type) is
/// always followed by one of these — or a `,` / `)` — whereas an *anchored*
/// type is followed by the declared type word. That is how
/// [`pretokenize_anchor_types`] tells `c TEXT NOT NULL` (bare `TEXT`) from
/// `c TEXT datetime` (anchored), without having to enumerate every type name.
const COLUMN_DEF_KEYWORDS: [&str; 15] = [
    "CONSTRAINT",
    "PRIMARY",
    "NOT",
    "NULL",
    "UNIQUE",
    "CHECK",
    "DEFAULT",
    "COLLATE",
    "REFERENCES",
    "GENERATED",
    "AS",
    "AUTOINCREMENT",
    "DEFERRABLE",
    "ON",
    "HIDDEN",
];

fn is_ident_part(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$'
}

/// Rewrite a stored `CREATE TABLE` so sqlparser 0.57 can parse the two-word
/// anchored types type fidelity stores. sqlparser rejects `c TEXT datetime`
/// (it expects a `,` or `)` after the `TEXT` type and finds `datetime`), which
/// would break every table-rebuilding `ALTER` (`MODIFY`/`CHANGE`/`ALTER
/// COLUMN`/`ADD ... AFTER`) on a table with a datetime/decimal/binary/json
/// column. Each `<ANCHOR> <declared>` is replaced by a single synthetic
/// identifier token (parsed as a `DataType::Custom`); the returned
/// `(placeholder, original)` map lets [`restore_anchor_types`] swap the exact
/// stored text back after the rebuilt table is re-emitted, so the on-disk type
/// — and therefore its SQLite affinity — is byte-for-byte unchanged.
pub(crate) fn pretokenize_anchor_types(sql: &str) -> (String, Vec<(String, String)>) {
    let bytes = sql.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(sql.len());
    let mut map: Vec<(String, String)> = Vec::new();
    let mut i = 0;
    // Whether the previously emitted byte was an identifier part, so a word is
    // only read at its true start (not mid-identifier).
    let mut prev_ident = false;
    while i < bytes.len() {
        if let Some(end) = crate::quoted_span_end(bytes, i) {
            out.extend_from_slice(&bytes[i..end]);
            i = end;
            prev_ident = false;
            continue;
        }
        let b = bytes[i];
        if is_ident_part(b) && !prev_ident {
            let start = i;
            let mut j = i;
            while j < bytes.len() && is_ident_part(bytes[j]) {
                j += 1;
            }
            let word = &sql[start..j];
            if ANCHOR_WORDS.iter().any(|a| a.eq_ignore_ascii_case(word))
                && let Some(end) = anchored_type_end(bytes, j)
            {
                let placeholder = format!("__litewire_anchor_{}_", map.len());
                out.extend_from_slice(placeholder.as_bytes());
                map.push((placeholder, sql[start..end].to_string()));
                i = end;
                prev_ident = false;
                continue;
            }
            out.extend_from_slice(word.as_bytes());
            i = j;
            prev_ident = true;
            continue;
        }
        out.push(b);
        prev_ident = is_ident_part(b);
        i += 1;
    }
    (crate::bytes_to_string(out), map)
}

/// Given `after_anchor` just past an anchor word, the index at the end of the
/// anchored declared type (`TEXT ⟨datetime⟩`, `REAL ⟨decimal(10,2)⟩`), or
/// `None` when the anchor word is a bare collapsed type (followed by a column
/// option keyword or a delimiter).
fn anchored_type_end(bytes: &[u8], after_anchor: usize) -> Option<usize> {
    let mut k = after_anchor;
    // A space must separate the anchor word from the declared type.
    if bytes.get(k).copied()?.is_ascii_whitespace() {
        while k < bytes.len() && bytes[k].is_ascii_whitespace() {
            k += 1;
        }
    } else {
        return None;
    }
    // The declared type starts with an identifier character.
    if !(matches!(bytes.get(k), Some(c) if c.is_ascii_alphabetic() || *c == b'_')) {
        return None;
    }
    let dstart = k;
    while k < bytes.len() && is_ident_part(bytes[k]) {
        k += 1;
    }
    let dword = &bytes[dstart..k];
    if COLUMN_DEF_KEYWORDS
        .iter()
        .any(|kw| dword.eq_ignore_ascii_case(kw.as_bytes()))
    {
        return None;
    }
    // Optional balanced parenthesis group: `decimal(10,2)`, `binary(16)`,
    // `varbinary(max)`.
    if bytes.get(k) == Some(&b'(') {
        k = balanced_paren_end(bytes, k)?;
    }
    Some(k)
}

/// Index just past the `)` that closes the `(` at `open`, quote-aware; `None`
/// if unbalanced.
fn balanced_paren_end(bytes: &[u8], open: usize) -> Option<usize> {
    let mut depth = 0i32;
    let mut i = open;
    while i < bytes.len() {
        if let Some(end) = crate::quoted_span_end(bytes, i) {
            i = end;
            continue;
        }
        match bytes[i] {
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(i + 1);
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

/// Swap each `pretokenize_anchor_types` placeholder back to the stored anchored
/// type text. Placeholders carry a trailing `_` so no placeholder is a prefix
/// of another, making the replacement order-independent.
fn restore_anchor_types(sql: String, map: &[(String, String)]) -> String {
    let mut out = sql;
    for (placeholder, original) in map {
        out = out.replace(placeholder.as_str(), original);
    }
    out
}

/// Is `opt` a key option a MySQL column redefinition does not touch
/// (MySQL keeps indexes and keys separate from the column definition)?
fn is_key_option(opt: &ColumnOption) -> bool {
    matches!(opt, ColumnOption::Unique { .. })
        || matches!(opt, ColumnOption::DialectSpecific(tokens)
            if tokens.iter().any(|t| t.to_string().eq_ignore_ascii_case("AUTOINCREMENT")))
}

/// Renames column identifiers (bare or qualified) in a statement.
struct RenameColumns<'a> {
    renames: &'a [(String, String)],
}

impl VisitorMut for RenameColumns<'_> {
    type Break = ();

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        let rename = |id: &mut Ident| {
            if let Some((_, new)) = self
                .renames
                .iter()
                .find(|(old, _)| old.eq_ignore_ascii_case(&id.value))
            {
                id.value.clone_from(new);
            }
        };
        match expr {
            Expr::Identifier(id) => rename(id),
            Expr::CompoundIdentifier(parts) => {
                if let Some(last) = parts.last_mut() {
                    rename(last);
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

impl ColumnRebuild {
    /// The statements that rebuild the table, given its current `CREATE
    /// TABLE` statement and the `CREATE INDEX` / `CREATE TRIGGER`
    /// statements that depend on it (all as stored in `sqlite_master`).
    ///
    /// The caller runs them in one transaction (or savepoint).
    ///
    /// # Errors
    ///
    /// [`TranslateError`] when the stored definition cannot be parsed, a
    /// named column does not exist, or a renamed column would collide.
    pub fn statements(
        &self,
        table_sql: &str,
        dependents: &[String],
    ) -> Result<Vec<String>, TranslateError> {
        let dialect = SQLiteDialect {};
        // The stored `CREATE TABLE` may carry type-fidelity anchored types
        // (`created TEXT datetime`, `amount REAL decimal(10,2)`), which
        // sqlparser 0.57 cannot parse. Pre-tokenise them to single identifiers
        // for the parse, and restore the exact stored text after re-emission.
        let (parse_sql, anchor_map) = pretokenize_anchor_types(table_sql);
        let mut stmts = Parser::parse_sql(&dialect, &parse_sql).map_err(|e| {
            unsupported(format!(
                "cannot parse the definition of {}: {e}",
                self.table
            ))
        })?;
        let Some(Statement::CreateTable(mut create)) = stmts.pop() else {
            return Err(unsupported(format!("{} is not a table", self.table)));
        };

        // Each column with the source column its rows are copied from.
        let mut cols: Vec<(String, ColumnDef)> = create
            .columns
            .drain(..)
            .map(|c| (c.name.value.clone(), c))
            .collect();
        let mut renames: Vec<(String, String)> = Vec::new();

        for change in &self.changes {
            let target = match change {
                ColumnChange::Redefine { old, .. } => old,
                ColumnChange::Default { column, .. }
                | ColumnChange::NotNull { column, .. }
                | ColumnChange::Move { column, .. } => column,
            };
            if let ColumnChange::Move { after, .. } = change {
                let from = cols
                    .iter()
                    .position(|(_, c)| c.name.value.eq_ignore_ascii_case(target))
                    .ok_or_else(|| {
                        unsupported(format!("Unknown column '{target}' in '{}'", self.table))
                    })?;
                let moved = cols.remove(from);
                let to = match after {
                    None => 0,
                    Some(a) => {
                        cols.iter()
                            .position(|(_, c)| c.name.value.eq_ignore_ascii_case(a))
                            .ok_or_else(|| {
                                unsupported(format!("Unknown column '{a}' in '{}'", self.table))
                            })?
                            + 1
                    }
                };
                cols.insert(to, moved);
                continue;
            }
            let col = cols
                .iter_mut()
                .map(|(_, c)| c)
                .find(|c| c.name.value.eq_ignore_ascii_case(target))
                .ok_or_else(|| {
                    TranslateError::Unsupported(format!(
                        "Unknown column '{target}' in '{}'",
                        self.table
                    ))
                })?;
            match change {
                ColumnChange::Redefine { def, .. } => {
                    let kept: Vec<ColumnOptionDef> = col
                        .options
                        .iter()
                        .filter(|o| is_key_option(&o.option))
                        .cloned()
                        .collect();
                    let mut new_def = def.clone();
                    for k in kept {
                        if !new_def.options.iter().any(|o| o.option == k.option) {
                            new_def.options.push(k);
                        }
                    }
                    if !new_def.name.value.eq_ignore_ascii_case(&col.name.value) {
                        renames.push((col.name.value.clone(), new_def.name.value.clone()));
                    }
                    *col = new_def;
                }
                ColumnChange::Default { value, .. } => {
                    col.options
                        .retain(|o| !matches!(o.option, ColumnOption::Default(_)));
                    if let Some(v) = value {
                        col.options.push(ColumnOptionDef {
                            name: None,
                            option: ColumnOption::Default(v.clone()),
                        });
                    }
                }
                ColumnChange::NotNull { not_null, .. } => {
                    col.options.retain(|o| {
                        !matches!(o.option, ColumnOption::NotNull | ColumnOption::Null)
                    });
                    if *not_null {
                        col.options.push(ColumnOptionDef {
                            name: None,
                            option: ColumnOption::NotNull,
                        });
                    }
                }
                ColumnChange::Move { .. } => {}
            }
        }
        let old_names: Vec<String> = cols.iter().map(|(src, _)| src.clone()).collect();
        create.columns = cols.into_iter().map(|(_, c)| c).collect();

        // No two columns may end up with the same name.
        let new_names: Vec<String> = create
            .columns
            .iter()
            .map(|c| c.name.value.clone())
            .collect();
        for (i, a) in new_names.iter().enumerate() {
            if new_names[i + 1..].iter().any(|b| b.eq_ignore_ascii_case(a)) {
                return Err(unsupported(format!("Duplicate column name '{a}'")));
            }
        }

        // Table-level constraints and dependents follow renamed columns.
        if !renames.is_empty() {
            let mut rename = RenameColumns { renames: &renames };
            for c in &mut create.constraints {
                let _ = c.visit(&mut rename);
                rename_constraint_columns(c, &renames);
            }
        }

        let temp = temp_name(&self.table);
        create.name = ObjectName::from(vec![Ident::with_quote('"', temp.clone())]);
        create.if_not_exists = false;

        let mut out = Vec::with_capacity(4 + dependents.len());
        out.push(restore_anchor_types(create.to_string(), &anchor_map));
        out.push(format!(
            "INSERT INTO {} ({}) SELECT {} FROM {}",
            quote(&temp),
            new_names
                .iter()
                .map(|n| quote(n))
                .collect::<Vec<_>>()
                .join(", "),
            old_names
                .iter()
                .map(|n| quote(n))
                .collect::<Vec<_>>()
                .join(", "),
            quote(&self.table),
        ));
        out.push(format!("DROP TABLE {}", quote(&self.table)));
        out.push(format!(
            "ALTER TABLE {} RENAME TO {}",
            quote(&temp),
            quote(&self.table)
        ));
        for dep in dependents {
            if renames.is_empty() {
                out.push(dep.clone());
                continue;
            }
            let mut parsed = Parser::parse_sql(&dialect, dep)
                .map_err(|e| unsupported(format!("cannot parse dependent `{dep}`: {e}")))?;
            for s in &mut parsed {
                rename_statement_columns(s, &renames);
            }
            out.extend(parsed.iter().map(ToString::to_string));
        }
        Ok(out)
    }
}

fn rename_ident(id: &mut Ident, renames: &[(String, String)]) {
    if let Some((_, new)) = renames
        .iter()
        .find(|(old, _)| old.eq_ignore_ascii_case(&id.value))
    {
        id.value.clone_from(new);
    }
}

/// Rename the plain column lists of a table constraint (`PRIMARY KEY (a)`,
/// `UNIQUE (a, b)`), which hold idents rather than expressions.
fn rename_constraint_columns(
    c: &mut sqlparser::ast::TableConstraint,
    renames: &[(String, String)],
) {
    use sqlparser::ast::TableConstraint;
    match c {
        TableConstraint::Unique { columns, .. }
        | TableConstraint::PrimaryKey { columns, .. }
        | TableConstraint::Index { columns, .. } => {
            for col in columns {
                rename_ident(col, renames);
            }
        }
        TableConstraint::ForeignKey { columns, .. } => {
            for col in columns {
                rename_ident(col, renames);
            }
        }
        _ => {}
    }
}

/// Rename columns in a dependent `CREATE INDEX` / `CREATE TRIGGER`.
fn rename_statement_columns(s: &mut Statement, renames: &[(String, String)]) {
    let _ = s.visit(&mut RenameColumns { renames });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn def(sql: &str) -> ColumnDef {
        let Statement::CreateTable(c) =
            Parser::parse_sql(&SQLiteDialect {}, &format!("CREATE TABLE x ({sql})"))
                .unwrap()
                .remove(0)
        else {
            panic!()
        };
        c.columns[0].clone()
    }

    #[test]
    fn modify_keeps_other_columns_and_inline_primary_key() {
        let plan = ColumnRebuild {
            table: "rules".into(),
            changes: vec![
                ColumnChange::Redefine {
                    old: "endpoint".into(),
                    def: def("endpoint TEXT NOT NULL DEFAULT ''"),
                },
                ColumnChange::Redefine {
                    old: "id".into(),
                    def: def("id INTEGER NOT NULL"),
                },
            ],
        };
        let out = plan
            .statements(
                "CREATE TABLE rules (id INTEGER PRIMARY KEY AUTOINCREMENT, endpoint TEXT, n INTEGER)",
                &["CREATE INDEX \"rules__e\" ON rules (endpoint)".into()],
            )
            .unwrap();
        assert_eq!(
            out[0],
            "CREATE TABLE \"__litewire_rebuild_rules\" (id INTEGER NOT NULL PRIMARY KEY AUTOINCREMENT, endpoint TEXT NOT NULL DEFAULT '', n INTEGER)"
        );
        assert_eq!(
            out[1],
            "INSERT INTO \"__litewire_rebuild_rules\" (\"id\", \"endpoint\", \"n\") SELECT \"id\", \"endpoint\", \"n\" FROM \"rules\""
        );
        assert_eq!(out[2], "DROP TABLE \"rules\"");
        assert_eq!(
            out[3],
            "ALTER TABLE \"__litewire_rebuild_rules\" RENAME TO \"rules\""
        );
        assert_eq!(out[4], "CREATE INDEX \"rules__e\" ON rules (endpoint)");
    }

    #[test]
    fn change_renames_in_constraints_and_indexes() {
        let plan = ColumnRebuild {
            table: "seg_cons".into(),
            changes: vec![ColumnChange::Redefine {
                old: "grouping".into(),
                def: def("group_id INTEGER"),
            }],
        };
        let out = plan
            .statements(
                "CREATE TABLE seg_cons (id INTEGER, \"grouping\" INTEGER, UNIQUE (id, \"grouping\"))",
                &["CREATE INDEX \"seg_cons__g\" ON seg_cons (\"grouping\")".into()],
            )
            .unwrap();
        assert!(out[0].contains("group_id INTEGER"), "{}", out[0]);
        assert!(out[0].contains("UNIQUE (id, \"group_id\")"), "{}", out[0]);
        assert!(
            out[1].contains("(\"id\", \"group_id\") SELECT \"id\", \"grouping\""),
            "{}",
            out[1]
        );
        assert!(
            out[4].contains("group_id") && !out[4].contains("grouping"),
            "{}",
            out[4]
        );
    }

    #[test]
    fn set_and_drop_default() {
        let plan = ColumnRebuild {
            table: "c".into(),
            changes: vec![
                ColumnChange::Default {
                    column: "a".into(),
                    value: Some(Expr::value(sqlparser::ast::Value::Number(
                        "1".into(),
                        false,
                    ))),
                },
                ColumnChange::Default {
                    column: "b".into(),
                    value: None,
                },
            ],
        };
        let out = plan
            .statements(
                "CREATE TABLE c (a INTEGER DEFAULT 0, b TEXT DEFAULT 'x')",
                &[],
            )
            .unwrap();
        assert_eq!(
            out[0],
            "CREATE TABLE \"__litewire_rebuild_c\" (a INTEGER DEFAULT 1, b TEXT)"
        );
    }

    #[test]
    fn move_reorders_and_copies_by_source_column() {
        let plan = ColumnRebuild {
            table: "apps".into(),
            changes: vec![
                ColumnChange::Move {
                    column: "z".into(),
                    after: Some("a".into()),
                },
                ColumnChange::Move {
                    column: "b".into(),
                    after: None,
                },
            ],
        };
        let out = plan
            .statements(
                "CREATE TABLE apps (id INTEGER PRIMARY KEY, a TEXT, b TEXT, z INTEGER)",
                &[],
            )
            .unwrap();
        assert_eq!(
            out[0],
            "CREATE TABLE \"__litewire_rebuild_apps\" (b TEXT, id INTEGER PRIMARY KEY, a TEXT, z INTEGER)"
        );
        assert_eq!(
            out[1],
            "INSERT INTO \"__litewire_rebuild_apps\" (\"b\", \"id\", \"a\", \"z\") SELECT \"b\", \"id\", \"a\", \"z\" FROM \"apps\""
        );
    }

    /// Regression (review #1): a stored `CREATE TABLE` carrying type-fidelity
    /// anchored types (`TEXT datetime`, `REAL decimal(10,2)`, `BLOB
    /// binary(16)`) must re-parse in the rebuild path, and every untouched
    /// column's stored text — hence its SQLite affinity — must come back
    /// byte-for-byte after the rebuild.
    #[test]
    fn rebuild_reparses_and_round_trips_anchored_types() {
        let stored = "CREATE TABLE t (id INTEGER PRIMARY KEY, created TEXT datetime, \
                      amount REAL decimal(10,2), raw BLOB binary(16))";
        // SET DEFAULT on an anchored column (no type change): the reparse must
        // succeed and the anchored types must survive on every column.
        let plan = ColumnRebuild {
            table: "t".into(),
            changes: vec![ColumnChange::Default {
                column: "amount".into(),
                value: Some(Expr::value(sqlparser::ast::Value::Number(
                    "0".into(),
                    false,
                ))),
            }],
        };
        let out = plan.statements(stored, &[]).unwrap();
        assert!(out[0].contains("created TEXT datetime"), "{}", out[0]);
        assert!(out[0].contains("raw BLOB binary(16)"), "{}", out[0]);
        assert!(
            out[0].contains("amount REAL decimal(10,2) DEFAULT 0"),
            "{}",
            out[0]
        );
        // Bare collapsed types (anchor word followed by a column option) are
        // not mistaken for anchored types.
        assert!(out[0].contains("id INTEGER PRIMARY KEY"), "{}", out[0]);
    }

    /// Redefining an anchored column to another anchored type (MySQL `MODIFY
    /// created datetime NOT NULL`, whose translated def is a `raw_type`
    /// carrying the stored two-word text) keeps the stored anchored text.
    #[test]
    fn rebuild_redefine_keeps_new_anchored_type() {
        let anchored_def = |name: &str, stored: &str, not_null: bool| ColumnDef {
            name: Ident::new(name),
            data_type: crate::types::raw_type(stored),
            options: if not_null {
                vec![ColumnOptionDef {
                    name: None,
                    option: ColumnOption::NotNull,
                }]
            } else {
                vec![]
            },
        };
        let plan = ColumnRebuild {
            table: "t".into(),
            changes: vec![ColumnChange::Redefine {
                old: "created".into(),
                def: anchored_def("created", "TEXT datetime", true),
            }],
        };
        let out = plan
            .statements(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, created TEXT datetime)",
                &[],
            )
            .unwrap();
        assert!(
            out[0].contains("created TEXT datetime NOT NULL"),
            "{}",
            out[0]
        );
    }

    #[test]
    fn unknown_column_errors() {
        let plan = ColumnRebuild {
            table: "c".into(),
            changes: vec![ColumnChange::Default {
                column: "zz".into(),
                value: None,
            }],
        };
        assert!(plan.statements("CREATE TABLE c (a INTEGER)", &[]).is_err());
    }
}
