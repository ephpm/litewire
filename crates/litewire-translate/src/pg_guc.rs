//! PostgreSQL run-time parameters (GUCs): `SET`, `RESET`, `SHOW`.
//!
//! A stock PostgreSQL driver configures the session with a handful of `SET`
//! statements the moment it connects (`SET extra_float_digits = 3`,
//! `SET application_name = ...`, `SET client_min_messages TO warning`,
//! `SET TIME ZONE 'UTC'`, ...) and may read settings back with `SHOW`
//! (`SHOW standard_conforming_strings`, `SHOW TRANSACTION ISOLATION LEVEL`,
//! `SHOW server_version`). SQLite has no such parameters, so:
//!
//! * `SET <guc> [TO|=] <value>` is a no-op as far as the backend is concerned.
//!   The statement is classified here ([`parse`]) so a stateful caller (the
//!   PostgreSQL wire handler, via `litewire_session::Session::set_guc`) can
//!   record the value; the stateless translator answers it as
//!   [`crate::TranslateResult::Noop`].
//! * `SHOW <guc>` becomes a one-row `SELECT '<value>' AS "<guc>"`, built by
//!   [`show_sql`] from the caller's recorded value or, absent that, the
//!   built-in default in [`GUCS`] (kept consistent with the `ParameterStatus`
//!   messages the wire frontend sends at startup).
//!
//! An unrecognised name in `SET` is accepted (PostgreSQL allows any dotted
//! custom setting, and refusing an unknown driver setting would only break the
//! connection). An unrecognised name in `SHOW` is *not* claimed here: it falls
//! through to the MySQL-grammar `SHOW` emulation, so `SHOW TABLES` on a
//! PostgreSQL connection keeps working.

use crate::catalog::sql_str;

/// The `server_version` PostgreSQL clients see, in `ParameterStatus` and
/// `SHOW server_version`.
pub const PG_SERVER_VERSION: &str = "15.0 (litewire)";

/// What `SELECT version()` returns on a PostgreSQL connection. Clients regex it
/// (`SQLAlchemy`: `PostgreSQL (\d+)\.(\d+)`), so it must lead with
/// `PostgreSQL <major>.<minor>`.
pub const PG_VERSION_STRING: &str = "PostgreSQL 15.0 (litewire)";

/// A built-in parameter: canonical spelling and default value.
#[derive(Debug, Clone, Copy)]
pub struct Guc {
    /// Canonical name as `SHOW` reports it (`TimeZone`, `DateStyle`).
    pub name: &'static str,
    /// Value reported until the session sets another.
    pub default: &'static str,
}

/// Built-in parameters. Looked up case-insensitively.
pub const GUCS: &[Guc] = &[
    Guc {
        name: "server_version",
        default: PG_SERVER_VERSION,
    },
    Guc {
        name: "server_version_num",
        default: "150000",
    },
    Guc {
        name: "server_encoding",
        default: "UTF8",
    },
    Guc {
        name: "client_encoding",
        default: "UTF8",
    },
    Guc {
        name: "standard_conforming_strings",
        default: "on",
    },
    Guc {
        name: "DateStyle",
        default: "ISO, MDY",
    },
    Guc {
        name: "IntervalStyle",
        default: "postgres",
    },
    Guc {
        name: "TimeZone",
        default: "UTC",
    },
    Guc {
        name: "integer_datetimes",
        default: "on",
    },
    Guc {
        name: "application_name",
        default: "",
    },
    Guc {
        name: "extra_float_digits",
        default: "1",
    },
    Guc {
        name: "client_min_messages",
        default: "notice",
    },
    Guc {
        name: "search_path",
        default: "\"$user\", public",
    },
    Guc {
        name: "statement_timeout",
        default: "0",
    },
    Guc {
        name: "lock_timeout",
        default: "0",
    },
    Guc {
        name: "idle_in_transaction_session_timeout",
        default: "0",
    },
    Guc {
        name: "transaction_isolation",
        default: "serializable",
    },
    Guc {
        name: "default_transaction_isolation",
        default: "serializable",
    },
    Guc {
        name: "transaction_read_only",
        default: "off",
    },
    Guc {
        name: "default_transaction_read_only",
        default: "off",
    },
    Guc {
        name: "max_identifier_length",
        default: "63",
    },
    Guc {
        name: "is_superuser",
        default: "on",
    },
    Guc {
        name: "session_authorization",
        default: "litewire",
    },
    Guc {
        name: "synchronous_commit",
        default: "on",
    },
    Guc {
        name: "bytea_output",
        default: "hex",
    },
    Guc {
        name: "row_security",
        default: "on",
    },
    Guc {
        name: "lc_collate",
        default: "C",
    },
    Guc {
        name: "lc_ctype",
        default: "C",
    },
    Guc {
        name: "lc_messages",
        default: "C",
    },
    Guc {
        name: "default_with_oids",
        default: "off",
    },
];

/// The built-in parameter named `name` (case-insensitive), if any.
#[must_use]
pub fn lookup(name: &str) -> Option<&'static Guc> {
    GUCS.iter().find(|g| g.name.eq_ignore_ascii_case(name))
}

/// A classified parameter statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GucStatement {
    /// `SET <name> TO <value>` / `SET TIME ZONE <value>` /
    /// `SET <name> TO DEFAULT` / `RESET <name>`.
    Set {
        /// Lower-cased parameter name.
        name: String,
        /// New value (quotes removed, a list joined with `, `), or `None` to
        /// return to the default (`DEFAULT` / `RESET`).
        value: Option<String>,
    },
    /// `RESET ALL` / `DISCARD ALL`.
    ResetAll,
    /// `SHOW <name>` for a built-in parameter. `name` is lower-cased.
    Show {
        /// Lower-cased parameter name.
        name: String,
    },
    /// A statement that changes only transaction/session characteristics
    /// litewire does not model (`SET TRANSACTION ...`, `SET ROLE`,
    /// `SET SESSION CHARACTERISTICS ...`, `SET LOCAL ...`, `DEALLOCATE`):
    /// accepted, nothing recorded.
    Ignored,
}

/// Does `c` belong in a parameter name (`extra_float_digits`, `my.setting`)?
fn is_name_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_' || c == '.'
}

/// Split `sql` into its top-level statements (on `;` outside quotes). Empty
/// statements are dropped; every part is trimmed.
#[must_use]
pub fn split_statements(sql: &str) -> Vec<&str> {
    let bytes = sql.as_bytes();
    let mut parts = Vec::new();
    let mut start = 0;
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            q @ (b'\'' | b'"') => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == q {
                        if bytes.get(i + 1) == Some(&q) {
                            i += 2;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b';' => {
                parts.push(&sql[start..i]);
                start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }
    parts.push(&sql[start..]);
    parts
        .into_iter()
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .collect()
}

/// Is `s` a statement this module handles (so a multi-statement batch
/// containing one must be split and handled statement by statement)?
#[must_use]
pub fn is_guc_statement(s: &str) -> bool {
    parse(s).is_some()
}

/// Split `sql` into statements when it holds more than one and at least one of
/// them is a parameter statement. `None` otherwise, leaving the ordinary
/// whole-string path untouched.
#[must_use]
pub fn split_mixed_batch(sql: &str) -> Option<Vec<&str>> {
    let first = sql.trim_start().as_bytes().first()?;
    // Cheap reject: nothing here starts with a digit, paren, or quote.
    if !first.is_ascii_alphabetic() {
        return None;
    }
    let parts = split_statements(sql);
    if parts.len() > 1 && parts.iter().any(|p| is_guc_statement(p)) {
        Some(parts)
    } else {
        None
    }
}

/// Words of `s`, split on whitespace outside quotes (quotes stay attached).
fn words(s: &str) -> Vec<&str> {
    let bytes = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let start = i;
        while i < bytes.len() && !bytes[i].is_ascii_whitespace() {
            if bytes[i] == b'\'' || bytes[i] == b'"' {
                let q = bytes[i];
                i += 1;
                while i < bytes.len() && bytes[i] != q {
                    i += 1;
                }
            }
            i += 1;
        }
        out.push(&s[start..i.min(bytes.len())]);
    }
    out
}

/// Remove one level of quoting from a parameter value item.
fn unquote(item: &str) -> String {
    let item = item.trim();
    if item.len() >= 2 && item.starts_with('\'') && item.ends_with('\'') {
        return item[1..item.len() - 1].replace("''", "'");
    }
    item.to_string()
}

/// Split a value list on top-level commas.
fn split_list(s: &str) -> Vec<&str> {
    let bytes = s.as_bytes();
    let mut out = Vec::new();
    let mut start = 0;
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            q @ (b'\'' | b'"') => {
                i += 1;
                while i < bytes.len() && bytes[i] != q {
                    i += 1;
                }
            }
            b',' => {
                out.push(&s[start..i]);
                start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }
    out.push(&s[start..]);
    out
}

/// A parameter value: items unquoted (double-quoted items keep their quotes, as
/// `SHOW search_path` prints `"$user"`), joined with `, `. `DEFAULT` -> `None`.
fn parse_value(raw: &str) -> Option<String> {
    let raw = raw.trim();
    if raw.eq_ignore_ascii_case("default") || raw.eq_ignore_ascii_case("local") {
        return None;
    }
    let items: Vec<String> = split_list(raw).into_iter().map(unquote).collect();
    Some(items.join(", "))
}

/// Classify one statement (no trailing `;`) as a parameter statement, or
/// `None` if it is anything else.
#[must_use]
pub fn parse(sql: &str) -> Option<GucStatement> {
    let sql = sql.trim().trim_end_matches(';').trim();
    // A second statement hiding behind a `;` is not a lone parameter statement.
    if split_statements(sql).len() != 1 {
        return None;
    }
    let w = words(sql);
    let first = w.first()?.to_ascii_uppercase();
    match first.as_str() {
        "SET" => parse_set(sql, &w),
        "RESET" => {
            let name = w.get(1)?;
            let rest: Vec<String> = w[1..].iter().map(|s| s.to_ascii_uppercase()).collect();
            let rest: Vec<&str> = rest.iter().map(String::as_str).collect();
            match rest.as_slice() {
                ["TIME", "ZONE"] => {
                    return Some(GucStatement::Set {
                        name: "timezone".into(),
                        value: None,
                    });
                }
                ["TRANSACTION", "ISOLATION", "LEVEL"] => {
                    return Some(GucStatement::Set {
                        name: "transaction_isolation".into(),
                        value: None,
                    });
                }
                ["ROLE"] | ["SESSION", "AUTHORIZATION"] => return Some(GucStatement::Ignored),
                _ => {}
            }
            if w.len() != 2 {
                return None;
            }
            if name.eq_ignore_ascii_case("ALL") {
                Some(GucStatement::ResetAll)
            } else if name.chars().all(is_name_char) {
                Some(GucStatement::Set {
                    name: name.to_ascii_lowercase(),
                    value: None,
                })
            } else {
                None
            }
        }
        // Only `DISCARD ALL` resets parameters; `DISCARD TEMP|PLANS|SEQUENCES`
        // touch nothing this layer tracks.
        "DISCARD" if w.len() == 2 && w[1].eq_ignore_ascii_case("ALL") => {
            Some(GucStatement::ResetAll)
        }
        "DISCARD" => Some(GucStatement::Ignored),
        "DEALLOCATE" => Some(GucStatement::Ignored),
        "SHOW" => parse_show(&w),
        _ => None,
    }
}

fn parse_set(sql: &str, w: &[&str]) -> Option<GucStatement> {
    let mut idx = 1;
    let mut local = false;
    if let Some(m) = w.get(idx) {
        if m.eq_ignore_ascii_case("SESSION") {
            idx += 1;
        } else if m.eq_ignore_ascii_case("LOCAL") {
            local = true;
            idx += 1;
        }
    }
    let head = w.get(idx)?.to_ascii_uppercase();
    match head.as_str() {
        "TIME"
            if w.get(idx + 1)
                .is_some_and(|z| z.eq_ignore_ascii_case("ZONE")) =>
        {
            let rest = rest_after_words(sql, idx + 2);
            if local {
                return Some(GucStatement::Ignored);
            }
            Some(GucStatement::Set {
                name: "timezone".into(),
                value: parse_value(rest),
            })
        }
        // Transaction/role/authorization forms: accepted, not modelled.
        "TRANSACTION" | "CHARACTERISTICS" | "AUTHORIZATION" | "ROLE" | "CONSTRAINTS" => {
            Some(GucStatement::Ignored)
        }
        // `SET [SESSION] SCHEMA 'x'` is `SET search_path TO 'x'`.
        "SCHEMA" => {
            let rest = rest_after_words(sql, idx + 1);
            if local {
                return Some(GucStatement::Ignored);
            }
            Some(GucStatement::Set {
                name: "search_path".into(),
                value: parse_value(rest),
            })
        }
        _ => {
            // The name is the leading run of name characters, so
            // `SET x=3` (no spaces) splits as `x` / `=3`.
            let word = w.get(idx)?;
            let name_len = word.find(|c: char| !is_name_char(c)).unwrap_or(word.len());
            let name = &word[..name_len];
            if name.is_empty() || name.starts_with(|c: char| c.is_ascii_digit()) {
                return None;
            }
            let word_off = word.as_ptr() as usize - sql.as_ptr() as usize;
            // `<name> TO <value>` or `<name> = <value>` (or `<name>=<value>`).
            let after_name = &sql[word_off + name_len..];
            let after_name = after_name.trim_start();
            // (`SET x` alone, or MySQL-shaped `SET x := ...`, is not ours.)
            let value_text = match strip_word_prefix(after_name, "TO") {
                Some(v) => v,
                None => after_name.strip_prefix('=')?,
            };
            if value_text.trim().is_empty() {
                return None;
            }
            if local {
                return Some(GucStatement::Ignored);
            }
            Some(GucStatement::Set {
                name: name.to_ascii_lowercase(),
                value: parse_value(value_text),
            })
        }
    }
}

/// `s` after a leading word `kw` (case-insensitive, on a word boundary).
fn strip_word_prefix<'a>(s: &'a str, kw: &str) -> Option<&'a str> {
    let s = s.trim_start();
    if s.len() >= kw.len()
        && s.is_char_boundary(kw.len())
        && s[..kw.len()].eq_ignore_ascii_case(kw)
        && s[kw.len()..]
            .chars()
            .next()
            .is_none_or(|c| !is_name_char(c))
    {
        Some(&s[kw.len()..])
    } else {
        None
    }
}

/// The text of `sql` after its first `n` whitespace-separated words.
fn rest_after_words(sql: &str, n: usize) -> &str {
    let w = words(sql);
    match w.get(n) {
        Some(next) => {
            // `next` is a subslice of `sql`: recover its offset.
            let off = next.as_ptr() as usize - sql.as_ptr() as usize;
            &sql[off..]
        }
        None => "",
    }
}

fn parse_show(w: &[&str]) -> Option<GucStatement> {
    let upper: Vec<String> = w.iter().map(|s| s.to_ascii_uppercase()).collect();
    let name = match upper
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["SHOW", "TIME", "ZONE"] => "timezone".to_string(),
        ["SHOW", "TRANSACTION", "ISOLATION", "LEVEL"] => "transaction_isolation".to_string(),
        ["SHOW", "SESSION", "AUTHORIZATION"] => "session_authorization".to_string(),
        ["SHOW", n] => n.to_ascii_lowercase(),
        ["SHOW", "SESSION", n] => n.to_ascii_lowercase(),
        _ => return None,
    };
    // Only built-ins: anything else is left to the MySQL-grammar SHOW emulation.
    lookup(&name)?;
    Some(GucStatement::Show { name })
}

/// The `SELECT` answering `SHOW <name>` with `value` (a recorded value, else
/// the built-in default). The column carries the canonical parameter name, as
/// PostgreSQL's does.
///
/// `None` if `name` is not a built-in parameter.
#[must_use]
pub fn show_sql(name: &str, recorded: Option<&str>) -> Option<String> {
    let guc = lookup(name)?;
    let value = recorded.unwrap_or(guc.default);
    Some(format!(
        "SELECT {} AS \"{}\"",
        sql_str(value),
        guc.name.replace('"', "\"\"")
    ))
}

/// A `CASE` expression over a lower-cased parameter name giving each built-in
/// parameter's default (the SQL body of `current_setting(name)`).
#[must_use]
pub fn current_setting_case(name_expr: &str) -> String {
    let mut s = format!("CASE lower({name_expr})");
    for g in GUCS {
        s.push_str(&format!(
            " WHEN {} THEN {}",
            sql_str(&g.name.to_ascii_lowercase()),
            sql_str(g.default)
        ));
    }
    s.push_str(" ELSE NULL END");
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(name: &str, value: Option<&str>) -> Option<GucStatement> {
        Some(GucStatement::Set {
            name: name.into(),
            value: value.map(String::from),
        })
    }

    #[test]
    fn set_forms() {
        assert_eq!(
            parse("SET extra_float_digits = 3"),
            set("extra_float_digits", Some("3"))
        );
        assert_eq!(
            parse("set application_name to 'My App'"),
            set("application_name", Some("My App"))
        );
        assert_eq!(
            parse("SET client_min_messages TO warning;"),
            set("client_min_messages", Some("warning"))
        );
        assert_eq!(
            parse("SET standard_conforming_strings=on"),
            set("standard_conforming_strings", Some("on"))
        );
        assert_eq!(
            parse("SET SESSION intervalstyle = 'iso_8601'"),
            set("intervalstyle", Some("iso_8601"))
        );
        assert_eq!(parse("SET TIME ZONE 'UTC'"), set("timezone", Some("UTC")));
        assert_eq!(parse("SET timezone TO DEFAULT"), set("timezone", None));
        assert_eq!(
            parse("SET search_path TO \"$user\", public"),
            set("search_path", Some("\"$user\", public"))
        );
        assert_eq!(
            parse("SET search_path = 'a', 'b'"),
            set("search_path", Some("a, b"))
        );
        assert_eq!(
            parse("SET statement_timeout = 0"),
            set("statement_timeout", Some("0"))
        );
        assert_eq!(
            parse("SET client_encoding TO 'UTF8'"),
            set("client_encoding", Some("UTF8"))
        );
        assert_eq!(
            parse("RESET statement_timeout"),
            set("statement_timeout", None)
        );
        assert_eq!(parse("RESET TIME ZONE"), set("timezone", None));
        assert_eq!(parse("RESET ROLE"), Some(GucStatement::Ignored));
        assert_eq!(parse("RESET ALL"), Some(GucStatement::ResetAll));
        assert_eq!(parse("DISCARD ALL"), Some(GucStatement::ResetAll));
        assert_eq!(parse("DISCARD TEMP"), Some(GucStatement::Ignored));
        assert_eq!(parse("DISCARD PLANS"), Some(GucStatement::Ignored));
        // Custom dotted settings are accepted.
        assert_eq!(
            parse("SET myapp.user_id = '7'"),
            set("myapp.user_id", Some("7"))
        );
    }

    #[test]
    fn set_local_and_transaction_are_ignored() {
        assert_eq!(
            parse("SET LOCAL statement_timeout = 5"),
            Some(GucStatement::Ignored)
        );
        assert_eq!(
            parse("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"),
            Some(GucStatement::Ignored)
        );
        assert_eq!(parse("SET ROLE admin"), Some(GucStatement::Ignored));
        assert_eq!(
            parse("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY"),
            Some(GucStatement::Ignored)
        );
    }

    #[test]
    fn mysql_shaped_sets_are_not_claimed() {
        assert_eq!(parse("SET @x = 1"), None);
        assert_eq!(parse("SET NAMES utf8"), None);
        assert_eq!(parse("SET x"), None);
        assert_eq!(parse("SET a = 1; SELECT 1"), None);
    }

    #[test]
    fn show_forms() {
        let show = |n: &str| Some(GucStatement::Show { name: n.into() });
        assert_eq!(
            parse("SHOW standard_conforming_strings"),
            show("standard_conforming_strings")
        );
        assert_eq!(parse("SHOW server_version"), show("server_version"));
        assert_eq!(
            parse("SHOW TRANSACTION ISOLATION LEVEL"),
            show("transaction_isolation")
        );
        assert_eq!(parse("show time zone"), show("timezone"));
        assert_eq!(parse("SHOW TimeZone;"), show("timezone"));
        assert_eq!(parse("SHOW search_path"), show("search_path"));
        // Not a built-in parameter: left to the MySQL-grammar SHOW.
        assert_eq!(parse("SHOW TABLES"), None);
        assert_eq!(parse("SHOW DATABASES"), None);
    }

    #[test]
    fn show_sql_uses_recorded_value_then_default() {
        assert_eq!(
            show_sql("timezone", None).unwrap(),
            "SELECT 'UTC' AS \"TimeZone\""
        );
        assert_eq!(
            show_sql("TIMEZONE", Some("Europe/Paris")).unwrap(),
            "SELECT 'Europe/Paris' AS \"TimeZone\""
        );
        assert_eq!(
            show_sql("server_version", None).unwrap(),
            "SELECT '15.0 (litewire)' AS \"server_version\""
        );
        assert!(show_sql("nope", None).is_none());
        // Quotes in a recorded value cannot break out of the literal.
        assert_eq!(
            show_sql("application_name", Some("a'b")).unwrap(),
            "SELECT 'a''b' AS \"application_name\""
        );
    }

    #[test]
    fn split_is_quote_aware() {
        assert_eq!(
            split_statements("SET a = 'x;y'; SELECT 1;"),
            vec!["SET a = 'x;y'", "SELECT 1"]
        );
        assert!(split_mixed_batch("SELECT 1; SELECT 2").is_none());
        assert_eq!(
            split_mixed_batch("SET a = 1; SELECT 2").unwrap(),
            vec!["SET a = 1", "SELECT 2"]
        );
    }

    #[test]
    fn current_setting_case_covers_builtins() {
        let c = current_setting_case("'x'");
        assert!(
            c.contains("WHEN 'server_version' THEN '15.0 (litewire)'"),
            "{c}"
        );
        assert!(c.contains("WHEN 'timezone' THEN 'UTC'"), "{c}");
    }
}
