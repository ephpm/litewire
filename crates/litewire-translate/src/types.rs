//! Type-fidelity core: the canonical type model, SQLite affinity rules,
//! declared-type anchoring, and the reflection resolver shared by every wire.
//!
//! litewire historically collapsed every declared column type to one of
//! SQLite's four storage affinities at CREATE time, so `id char(36)` was
//! stored as `TEXT` and reflected back as `longtext`. This module is the
//! shared foundation for preserving the declared type instead (design
//! "litewire type fidelity", §5/§6).
//!
//! It has three jobs, each a small, independently testable primitive:
//!
//! * **Affinity** ([`Affinity`]) — SQLite's documented rule for turning a
//!   declared type string into a storage affinity (a case-insensitive
//!   substring scan, in a fixed order).
//! * **Anchoring** ([`anchored`] / [`strip_anchor`]) — storing the declared
//!   text verbatim keeps the length/precision/`unsigned` for free, but a
//!   verbatim `datetime` or `binary(16)` would resolve to a *different*
//!   affinity than litewire assigns today (NUMERIC instead of TEXT/BLOB) and
//!   start coercing values. [`anchored`] prepends an affinity anchor word
//!   (`TEXT`/`BLOB`/`REAL`/…) only when needed to keep the storage affinity
//!   exactly as it is today; [`strip_anchor`] removes it again on reflection.
//!   The invariant is **storage affinity is unchanged for every type**.
//! * **Resolution** ([`resolve`]) — given a column, work out its real type by
//!   the lookup order of §6.3: the `_litewire_columns` overlay row first, then
//!   the declared text from `PRAGMA table_info` (anchor stripped), then
//!   today's affinity fallback. The result is a dialect-neutral
//!   [`CanonicalType`] each wire frontend renders in its own dialect.
//!
//! The capture policy ([`TypeFidelity`]) lets a site fall back to the old
//! affinity collapse for newly created DDL; the default is [`Faithful`].
//!
//! [`Faithful`]: TypeFidelity::Faithful

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use sqlparser::ast::{DataType, Ident, ObjectName};

// ── SQLite storage affinity ─────────────────────────────────────────────────

/// A SQLite column storage affinity.
///
/// SQLite has exactly five, and the declared type name maps to one by a
/// case-insensitive substring scan applied in the order of the variants'
/// documentation (see [`Affinity::of`]). The affinity governs how values are
/// stored and compared; this feature must never change it (see [`anchored`]).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Affinity {
    /// Declared type contains `INT`.
    Integer,
    /// Declared type contains `CHAR`, `CLOB` or `TEXT`.
    Text,
    /// Declared type contains `BLOB`, or is empty.
    Blob,
    /// Declared type contains `REAL`, `FLOA` or `DOUB`.
    Real,
    /// Anything else.
    Numeric,
}

impl Affinity {
    /// SQLite's rule for the affinity of a declared type string
    /// (<https://www.sqlite.org/datatype3.html#determination_of_column_affinity>),
    /// a case-insensitive substring scan applied in this exact order:
    /// `INT` → Integer; `CHAR`/`CLOB`/`TEXT` → Text; `BLOB` or empty → Blob;
    /// `REAL`/`FLOA`/`DOUB` → Real; otherwise Numeric.
    #[must_use]
    pub fn of(declared: &str) -> Self {
        let u = declared.to_ascii_uppercase();
        if u.contains("INT") {
            Self::Integer
        } else if u.contains("CHAR") || u.contains("CLOB") || u.contains("TEXT") {
            Self::Text
        } else if u.contains("BLOB") || u.trim().is_empty() {
            Self::Blob
        } else if u.contains("REAL") || u.contains("FLOA") || u.contains("DOUB") {
            Self::Real
        } else {
            Self::Numeric
        }
    }

    /// The affinity SQLite would assign to a rewritten [`DataType`] (as it is
    /// emitted into the stored schema).
    #[must_use]
    pub fn of_data_type(dt: &DataType) -> Self {
        Self::of(&dt.to_string())
    }

    /// A single bare word that forces this affinity under [`Affinity::of`].
    /// Used as the anchor prepended by [`anchored`].
    #[must_use]
    pub fn anchor_word(self) -> &'static str {
        match self {
            Self::Integer => "INTEGER",
            Self::Text => "TEXT",
            Self::Blob => "BLOB",
            Self::Real => "REAL",
            Self::Numeric => "NUMERIC",
        }
    }

    /// Is `s` exactly one of the five bare affinity keywords (any case,
    /// ignoring surrounding space)? Such a value carries no declared-type
    /// information and sends [`resolve`] to its affinity fallback.
    #[must_use]
    pub fn is_bare_word(s: &str) -> bool {
        matches!(
            s.trim().to_ascii_uppercase().as_str(),
            "INTEGER" | "REAL" | "TEXT" | "NUMERIC" | "BLOB"
        )
    }
}

// ── Anchors ─────────────────────────────────────────────────────────────────

/// The five affinity anchor words [`anchored`] may prepend, longest first so
/// [`strip_anchor`] matches `INTEGER`/`NUMERIC` before the shorter words.
const ANCHOR_WORDS: [&str; 5] = ["INTEGER", "NUMERIC", "REAL", "TEXT", "BLOB"];

/// The text to store in `sqlite_master` for a faithful declared type.
///
/// Returns `declared` verbatim when it already resolves to `today` under
/// SQLite's affinity rules; otherwise prepends `today`'s anchor word so the
/// stored type keeps exactly the affinity litewire assigns it today. For
/// example `binary(16)` (verbatim affinity Numeric, today Blob) is stored as
/// `BLOB binary(16)`, and `datetime` (Numeric → Text) as `TEXT datetime`,
/// while `char(36)` and `varchar(255)` (already Text) are stored verbatim.
#[must_use]
pub fn anchored(declared: &str, today: Affinity) -> String {
    if Affinity::of(declared) == today {
        return declared.to_string();
    }
    // Prepending the anchor word usually forces `today`, but not always: the
    // affinity scan is order-sensitive and substring-based, so a declared type
    // containing an earlier-priority token defeats the anchor (e.g. PG
    // `interval` → `TEXT interval`, where the `INT` in `interval` wins and
    // `Affinity::of` returns Integer, not Text). The invariant — storage
    // affinity is unchanged — outranks preserving the declared text, so when
    // the anchored form would drift, store the bare anchor word alone (which
    // always resolves to `today`) and drop the declared text; reflection then
    // falls back to today's representative type for that affinity.
    let candidate = format!("{} {declared}", today.anchor_word());
    if Affinity::of(&candidate) == today {
        candidate
    } else {
        tracing::warn!(
            declared,
            anchor = today.anchor_word(),
            "anchored type would change storage affinity; storing the bare \
             anchor word and dropping the declared type to preserve affinity"
        );
        today.anchor_word().to_string()
    }
}

/// Strip a leading affinity-anchor word (and the single space after it) from a
/// stored declared type, returning the remainder. Input with no anchor — or an
/// anchor word with nothing after it (a *bare* affinity word, which carries no
/// type) — is returned trimmed but otherwise unchanged.
#[must_use]
pub fn strip_anchor(stored: &str) -> &str {
    let s = stored.trim();
    for a in ANCHOR_WORDS {
        if s.len() > a.len()
            && s.is_char_boundary(a.len())
            && s[..a.len()].eq_ignore_ascii_case(a)
            && s.as_bytes()[a.len()] == b' '
        {
            let rest = s[a.len() + 1..].trim_start();
            if !rest.is_empty() {
                return rest;
            }
        }
    }
    s
}

/// Wrap raw type text as a [`DataType`] that emits it verbatim.
///
/// The capture sites build the exact SQLite type string themselves (declared
/// text plus any anchor), which no structured [`DataType`] variant can carry
/// — an anchored `TEXT datetime` is two words, and sqlparser would re-case and
/// re-order a real variant. [`DataType::Custom`] with a single unquoted
/// identifier and no modifiers renders its text verbatim.
#[must_use]
pub fn raw_type(text: &str) -> DataType {
    DataType::Custom(ObjectName::from(vec![Ident::new(text)]), vec![])
}

// ── Capture policy (config knob, design §8/§10) ─────────────────────────────

/// Per-site capture policy for newly created DDL: whether to preserve the
/// declared type ([`Faithful`]) or keep collapsing it to its affinity
/// ([`Affinity`]). Reflection of existing columns is unaffected; this only
/// changes what new `CREATE`/`ALTER` statements store.
///
/// [`Faithful`]: TypeFidelity::Faithful
/// [`Affinity`]: TypeFidelity::Affinity
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub enum TypeFidelity {
    /// Preserve the declared type (the default).
    #[default]
    Faithful,
    /// Collapse to the SQLite affinity, as litewire did before this feature.
    Affinity,
}

/// Process-wide capture policy. `0` = [`TypeFidelity::Faithful`] (default),
/// `1` = [`TypeFidelity::Affinity`].
///
/// This is the documented hook for per-engine/per-site configuration: the
/// embedder sets it once at startup via [`set_type_fidelity`]. Plumbing a
/// per-connection value through every translator entry point is a larger
/// change deferred to the wire PRs; a process-wide default is enough to make
/// the behaviour reversible.
static POLICY: AtomicU8 = AtomicU8::new(0);

/// Set the process-wide capture policy. See [`POLICY`].
pub fn set_type_fidelity(policy: TypeFidelity) {
    POLICY.store(policy as u8, Ordering::Relaxed);
}

/// The process-wide capture policy. Defaults to [`TypeFidelity::Faithful`].
#[must_use]
pub fn type_fidelity() -> TypeFidelity {
    match POLICY.load(Ordering::Relaxed) {
        1 => TypeFidelity::Affinity,
        _ => TypeFidelity::Faithful,
    }
}

/// Is faithful capture currently enabled?
#[must_use]
pub fn faithful_capture() -> bool {
    type_fidelity() == TypeFidelity::Faithful
}

// ── Canonical type model (design §6.4) ──────────────────────────────────────

/// Relative size of a `TEXT` / `BLOB` family type.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum BlobTextSize {
    /// `tinytext` / `tinyblob`.
    Tiny,
    /// `text` / `blob`.
    Regular,
    /// `mediumtext` / `mediumblob`.
    Medium,
    /// `longtext` / `longblob`.
    Long,
}

/// How a `uuid` is physically stored.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum UuidStorage {
    /// 36-character canonical text form.
    Text36,
    /// 16 raw bytes.
    Bin16,
}

/// A dialect-neutral column type, parsed from the resolved declared text. Each
/// wire frontend renders this into its own dialect (MySQL `char(36)`,
/// PostgreSQL `character(36)`, …); that rendering is the wire PRs' job, not
/// this one's. [`CanonicalType::Opaque`] carries text the parser did not
/// recognise, rendered as-is.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum CanonicalType {
    /// Boolean (MySQL's `tinyint(1)` idiom, or a native `bool`/`boolean`).
    Bool,
    /// Integer of `bytes` width (1/2/3/4/8), optionally `unsigned`, with an
    /// optional MySQL display width.
    Int {
        /// Storage width in bytes.
        bytes: u8,
        /// Whether the type is `unsigned`.
        unsigned: bool,
        /// MySQL display width (`int(11)` → `11`), if any.
        display_width: Option<u32>,
    },
    /// Fixed-point `decimal`/`numeric` with optional precision and scale.
    Decimal {
        /// Total number of digits.
        precision: Option<u32>,
        /// Digits after the decimal point.
        scale: Option<u32>,
    },
    /// 4-byte floating point (`float`/`real`).
    Float32,
    /// 8-byte floating point (`double`).
    Float64,
    /// Fixed-length string (`char(n)`).
    Char {
        /// Length in characters.
        len: Option<u32>,
    },
    /// Variable-length string (`varchar(n)`).
    Varchar {
        /// Maximum length in characters.
        len: Option<u32>,
    },
    /// Unbounded text of the given relative size.
    Text {
        /// Relative size (`tiny`/regular/`medium`/`long`).
        size: BlobTextSize,
    },
    /// Fixed-length binary (`binary(n)`).
    Binary {
        /// Length in bytes.
        len: Option<u32>,
    },
    /// Variable-length binary (`varbinary(n)`).
    Varbinary {
        /// Maximum length in bytes.
        len: Option<u32>,
    },
    /// Unbounded binary of the given relative size.
    Blob {
        /// Relative size.
        size: BlobTextSize,
    },
    /// `date`.
    Date,
    /// `time(p)`.
    Time {
        /// Fractional-seconds precision.
        precision: Option<u32>,
    },
    /// `datetime(p)`.
    DateTime {
        /// Fractional-seconds precision.
        precision: Option<u32>,
    },
    /// `timestamp(p)`, optionally with a time zone.
    Timestamp {
        /// Fractional-seconds precision.
        precision: Option<u32>,
        /// Whether a time zone is carried.
        tz: bool,
    },
    /// `json` / `jsonb`.
    Json,
    /// A native `uuid` / `uniqueidentifier`.
    Uuid {
        /// Physical storage form.
        storage: UuidStorage,
    },
    /// `bit(n)`.
    Bit {
        /// Number of bits.
        len: Option<u32>,
    },
    /// `enum(...)`; value list from the overlay (empty if unknown).
    Enum {
        /// Permitted values.
        values: Vec<String>,
    },
    /// `set(...)`; value list from the overlay (empty if unknown).
    Set {
        /// Permitted values.
        values: Vec<String>,
    },
    /// Type text the parser did not recognise, rendered verbatim.
    Opaque {
        /// The original declared text.
        raw: String,
    },
}

/// Parse a declared type string (anchor stripped if present) into a
/// [`CanonicalType`]. Recognises MySQL, PostgreSQL, T-SQL and SQLite type
/// vocabulary by base name; unknown names become [`CanonicalType::Opaque`].
#[must_use]
pub fn parse_declared(text: &str) -> CanonicalType {
    let stripped = strip_anchor(text);
    let lower = stripped.trim().to_ascii_lowercase();
    if lower.is_empty() {
        return CanonicalType::Opaque { raw: String::new() };
    }
    let unsigned = lower.contains("unsigned");
    let args = parse_numeric_args(&lower);
    let n = args.first().copied();
    // Base name: the text before the first `(`. Multi-word SQL type heads must
    // match in full before falling back to the first word — PostgreSQL's
    // `character varying(255)` is a `varchar`, not a `character`, and `char
    // varying` / `double precision` are likewise two-word names whose first
    // word alone (`char` → Char, `double` → the `double` arm) is wrong.
    let head = lower.split('(').next().unwrap_or(&lower).trim();
    let head_words = head.split_whitespace().collect::<Vec<_>>().join(" ");
    let base = match head_words.as_str() {
        "character varying" | "char varying" => "varchar",
        "double precision" => "double",
        _ => head.split_whitespace().next().unwrap_or(""),
    };

    // SQL-standard two-word spellings carry the type in the second word:
    // `character varying(n)` / `char varying(n)` are varchar, not char. The
    // single-word `match` below sees only the leading `character`/`char` and
    // would misclassify them as `char(n)`; catch them first. (This is the
    // form `faithful_pg` stores a PostgreSQL varchar as.)
    if head.split_whitespace().any(|w| w == "varying") {
        return CanonicalType::Varchar { len: n };
    }

    match base {
        "tinyint" if n == Some(1) => CanonicalType::Bool,
        "bool" | "boolean" => CanonicalType::Bool,
        "bit" => CanonicalType::Bit { len: n },
        "tinyint" => CanonicalType::Int {
            bytes: 1,
            unsigned,
            display_width: n,
        },
        "smallint" | "int2" => CanonicalType::Int {
            bytes: 2,
            unsigned,
            display_width: n,
        },
        "mediumint" => CanonicalType::Int {
            bytes: 3,
            unsigned,
            display_width: n,
        },
        "int" | "integer" | "int4" => CanonicalType::Int {
            bytes: 4,
            unsigned,
            display_width: n,
        },
        "bigint" | "int8" => CanonicalType::Int {
            bytes: 8,
            unsigned,
            display_width: n,
        },
        "decimal" | "numeric" | "dec" | "fixed" => CanonicalType::Decimal {
            precision: n,
            scale: args.get(1).copied(),
        },
        "float" | "real" => CanonicalType::Float32,
        "double" => CanonicalType::Float64,
        "char" | "character" | "nchar" | "bpchar" => CanonicalType::Char { len: n },
        "varchar" | "varchar2" | "nvarchar" => CanonicalType::Varchar { len: n },
        "tinytext" => CanonicalType::Text {
            size: BlobTextSize::Tiny,
        },
        "text" => CanonicalType::Text {
            size: BlobTextSize::Regular,
        },
        "mediumtext" => CanonicalType::Text {
            size: BlobTextSize::Medium,
        },
        "longtext" | "clob" => CanonicalType::Text {
            size: BlobTextSize::Long,
        },
        "binary" => CanonicalType::Binary { len: n },
        "varbinary" => CanonicalType::Varbinary { len: n },
        "tinyblob" => CanonicalType::Blob {
            size: BlobTextSize::Tiny,
        },
        "blob" | "bytea" | "image" => CanonicalType::Blob {
            size: BlobTextSize::Regular,
        },
        "mediumblob" => CanonicalType::Blob {
            size: BlobTextSize::Medium,
        },
        "longblob" => CanonicalType::Blob {
            size: BlobTextSize::Long,
        },
        "date" => CanonicalType::Date,
        "time" => CanonicalType::Time { precision: n },
        "datetime" | "datetime2" | "smalldatetime" => CanonicalType::DateTime { precision: n },
        "timestamp" | "timestamptz" => CanonicalType::Timestamp {
            precision: n,
            tz: base == "timestamptz" || lower.contains("with time zone"),
        },
        "json" | "jsonb" => CanonicalType::Json,
        "uuid" => CanonicalType::Uuid {
            storage: UuidStorage::Text36,
        },
        "uniqueidentifier" => CanonicalType::Uuid {
            storage: UuidStorage::Bin16,
        },
        "enum" => CanonicalType::Enum {
            values: parse_value_list(stripped),
        },
        "set" => CanonicalType::Set {
            values: parse_value_list(stripped),
        },
        _ => CanonicalType::Opaque {
            raw: stripped.to_string(),
        },
    }
}

/// The non-negative integers inside the first `( .. )` of `lower`
/// (`decimal(10,2)` → `[10, 2]`, `char(36)` → `[36]`). Non-numeric contents
/// (an `enum('a','b')` list) yield an empty vector.
fn parse_numeric_args(lower: &str) -> Vec<u32> {
    let Some(open) = lower.find('(') else {
        return Vec::new();
    };
    let Some(close) = lower[open..].find(')') else {
        return Vec::new();
    };
    lower[open + 1..open + close]
        .split(',')
        .filter_map(|p| p.trim().parse::<u32>().ok())
        .collect()
}

/// The quoted value list inside `enum(...)` / `set(...)`, unescaped.
fn parse_value_list(text: &str) -> Vec<String> {
    let Some(open) = text.find('(') else {
        return Vec::new();
    };
    let Some(close) = text.rfind(')') else {
        return Vec::new();
    };
    if close <= open {
        return Vec::new();
    }
    let inner = &text[open + 1..close];
    let mut out = Vec::new();
    let mut chars = inner.chars().peekable();
    while let Some(&c) = chars.peek() {
        if c == '\'' {
            chars.next();
            let mut val = String::new();
            while let Some(ch) = chars.next() {
                if ch == '\'' {
                    if chars.peek() == Some(&'\'') {
                        chars.next();
                        val.push('\'');
                    } else {
                        break;
                    }
                } else {
                    val.push(ch);
                }
            }
            out.push(val);
        } else {
            chars.next();
        }
    }
    out
}

// ── Resolver (design §6.3) ──────────────────────────────────────────────────

/// A column's resolved type: the faithful declared text (anchor stripped) and
/// its parsed canonical model.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedColumn {
    /// Declared type with any affinity anchor removed, e.g. `char(36)`.
    pub declared: String,
    /// Parsed dialect-neutral model.
    pub canonical: CanonicalType,
}

/// Resolve a column's real type by the design's lookup order:
///
/// 1. an `_litewire_columns` overlay row (`overlay_declared`), if present;
/// 2. else the declared text from `PRAGMA table_info` (`pragma_type`), if it
///    is anything other than a bare affinity word;
/// 3. else today's affinity fallback (`bigint`/`double`/`longtext`/`longblob`),
///    which is exactly how pre-existing collapsed columns still reflect.
#[must_use]
pub fn resolve(overlay_declared: Option<&str>, pragma_type: &str) -> ResolvedColumn {
    if let Some(d) = overlay_declared {
        let d = d.trim();
        if !d.is_empty() {
            return ResolvedColumn {
                declared: strip_anchor(d).to_string(),
                canonical: parse_declared(d),
            };
        }
    }
    let p = pragma_type.trim();
    if !p.is_empty() && !Affinity::is_bare_word(p) {
        return ResolvedColumn {
            declared: strip_anchor(p).to_string(),
            canonical: parse_declared(p),
        };
    }
    // An empty stored type has Blob affinity under SQLite's rule, but the
    // MySQL catalog's fallback (`catalog::FALLBACK_TYPE`) reports it as
    // `longtext` (so a client applies no length cap); agree with it here
    // rather than returning `longblob`.
    if p.is_empty() {
        return affinity_fallback(Affinity::Text);
    }
    affinity_fallback(Affinity::of(pragma_type))
}

/// Today's behaviour: a bare storage affinity reflects as one representative
/// MySQL type with no width — `bigint` / `double` / `longtext` / `longblob`.
fn affinity_fallback(aff: Affinity) -> ResolvedColumn {
    let (declared, canonical) = match aff {
        Affinity::Integer => (
            "bigint",
            CanonicalType::Int {
                bytes: 8,
                unsigned: false,
                display_width: None,
            },
        ),
        Affinity::Real | Affinity::Numeric => ("double", CanonicalType::Float64),
        Affinity::Text => (
            "longtext",
            CanonicalType::Text {
                size: BlobTextSize::Long,
            },
        ),
        Affinity::Blob => (
            "longblob",
            CanonicalType::Blob {
                size: BlobTextSize::Long,
            },
        ),
    };
    ResolvedColumn {
        declared: declared.to_string(),
        canonical,
    }
}

// ── Per-table reflection cache (design §6.3: cache on PRAGMA schema_version) ──

/// A table's resolved columns, in ordinal order.
pub type TableReflection = Vec<(String, ResolvedColumn)>;

/// A per-connection cache of resolved table reflections, keyed on
/// `PRAGMA schema_version`. Any DDL bumps `schema_version`, which invalidates
/// the whole cache; ORMs cache their own reflection above this layer, so the
/// hot path stays one pragma per table per schema change.
///
/// The cache is a reusable primitive for the wire frontends (which run a
/// per-connection `schema_version` check); the MySQL catalog serving path in
/// this PR resolves inside SQLite and does not need it yet.
#[derive(Default)]
pub struct SchemaCache {
    version: i64,
    tables: HashMap<String, Arc<TableReflection>>,
}

impl SchemaCache {
    /// A fresh, empty cache.
    #[must_use]
    pub fn new() -> Self {
        Self {
            version: 0,
            tables: HashMap::new(),
        }
    }

    /// The cached reflection for `table` if it was stored at the current
    /// `version`; `None` if absent or if `version` has changed (which clears
    /// every entry).
    pub fn get(&mut self, version: i64, table: &str) -> Option<Arc<TableReflection>> {
        if version != self.version {
            self.tables.clear();
            self.version = version;
            return None;
        }
        self.tables.get(table).cloned()
    }

    /// Store `reflection` for `table` at `version`, clearing stale entries
    /// first if `version` has moved on. Returns the shared handle.
    pub fn put(
        &mut self,
        version: i64,
        table: &str,
        reflection: TableReflection,
    ) -> Arc<TableReflection> {
        if version != self.version {
            self.tables.clear();
            self.version = version;
        }
        let shared = Arc::new(reflection);
        self.tables.insert(table.to_string(), Arc::clone(&shared));
        shared
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn affinity_follows_sqlite_rules() {
        assert_eq!(Affinity::of("char(36)"), Affinity::Text);
        assert_eq!(Affinity::of("varchar(255)"), Affinity::Text);
        assert_eq!(Affinity::of("bigint(20) unsigned"), Affinity::Integer);
        assert_eq!(Affinity::of("tinyint(1)"), Affinity::Integer);
        assert_eq!(Affinity::of("binary(16)"), Affinity::Numeric);
        assert_eq!(Affinity::of("datetime"), Affinity::Numeric);
        assert_eq!(Affinity::of("json"), Affinity::Numeric);
        assert_eq!(Affinity::of("decimal(10,2)"), Affinity::Numeric);
        assert_eq!(Affinity::of("double"), Affinity::Real);
        assert_eq!(Affinity::of("float"), Affinity::Real);
        assert_eq!(Affinity::of("blob"), Affinity::Blob);
        assert_eq!(Affinity::of(""), Affinity::Blob);
        // The anchored forms resolve to the intended affinity.
        assert_eq!(Affinity::of("TEXT datetime"), Affinity::Text);
        assert_eq!(Affinity::of("BLOB binary(16)"), Affinity::Blob);
        assert_eq!(Affinity::of("REAL decimal(10,2)"), Affinity::Real);
    }

    #[test]
    fn anchored_only_prepends_when_affinity_would_change() {
        // Already the target affinity: stored verbatim.
        assert_eq!(anchored("char(36)", Affinity::Text), "char(36)");
        assert_eq!(anchored("varchar(255)", Affinity::Text), "varchar(255)");
        // Affinity would drift: anchor prepended.
        assert_eq!(anchored("binary(16)", Affinity::Blob), "BLOB binary(16)");
        assert_eq!(anchored("datetime", Affinity::Text), "TEXT datetime");
        assert_eq!(anchored("json", Affinity::Text), "TEXT json");
        assert_eq!(
            anchored("decimal(10,2)", Affinity::Real),
            "REAL decimal(10,2)"
        );
    }

    #[test]
    fn strip_anchor_removes_only_a_leading_anchor() {
        assert_eq!(strip_anchor("TEXT datetime"), "datetime");
        assert_eq!(strip_anchor("BLOB binary(16)"), "binary(16)");
        assert_eq!(strip_anchor("REAL decimal(10,2)"), "decimal(10,2)");
        // No anchor: unchanged.
        assert_eq!(strip_anchor("char(36)"), "char(36)");
        assert_eq!(strip_anchor("varchar(255)"), "varchar(255)");
        // A bare affinity word has no trailing type: left as-is.
        assert_eq!(strip_anchor("TEXT"), "TEXT");
        assert_eq!(strip_anchor("INTEGER"), "INTEGER");
        // Case-insensitive anchor, preserved remainder case.
        assert_eq!(strip_anchor("text DateTime"), "DateTime");
    }

    #[test]
    fn affinity_invariance_holds_round_trip() {
        // For a representative faithful type, the stored (anchored) form keeps
        // the intended affinity, and stripping recovers the declared text.
        for (declared, today) in [
            ("char(36)", Affinity::Text),
            ("varchar(255)", Affinity::Text),
            ("binary(16)", Affinity::Blob),
            ("varbinary(32)", Affinity::Blob),
            ("decimal(10,2)", Affinity::Real),
            ("datetime", Affinity::Text),
            ("json", Affinity::Text),
            ("tinyint(1)", Affinity::Integer),
        ] {
            let stored = anchored(declared, today);
            assert_eq!(
                Affinity::of(&stored),
                today,
                "affinity drift for {declared}"
            );
            assert_eq!(
                strip_anchor(&stored),
                declared,
                "strip failed for {declared}"
            );
        }
    }

    #[test]
    fn parse_declared_covers_the_core_types() {
        assert_eq!(
            parse_declared("char(36)"),
            CanonicalType::Char { len: Some(36) }
        );
        assert_eq!(
            parse_declared("varchar(255)"),
            CanonicalType::Varchar { len: Some(255) }
        );
        // SQL-standard two-word spelling (the form `faithful_pg` stores a
        // PostgreSQL varchar as) must resolve to varchar, not char.
        assert_eq!(
            parse_declared("character varying(255)"),
            CanonicalType::Varchar { len: Some(255) }
        );
        assert_eq!(
            parse_declared("character varying"),
            CanonicalType::Varchar { len: None }
        );
        assert_eq!(
            parse_declared("decimal(10,2)"),
            CanonicalType::Decimal {
                precision: Some(10),
                scale: Some(2)
            }
        );
        assert_eq!(
            parse_declared("binary(16)"),
            CanonicalType::Binary { len: Some(16) }
        );
        assert_eq!(
            parse_declared("datetime"),
            CanonicalType::DateTime { precision: None }
        );
        assert_eq!(parse_declared("json"), CanonicalType::Json);
        assert_eq!(parse_declared("tinyint(1)"), CanonicalType::Bool);
        assert_eq!(
            parse_declared("bigint unsigned"),
            CanonicalType::Int {
                bytes: 8,
                unsigned: true,
                display_width: None
            }
        );
        assert_eq!(
            parse_declared("uuid"),
            CanonicalType::Uuid {
                storage: UuidStorage::Text36
            }
        );
        assert_eq!(
            parse_declared("enum('a','b','c')"),
            CanonicalType::Enum {
                values: vec!["a".into(), "b".into(), "c".into()]
            }
        );
        // Anchor stripped before parsing.
        assert_eq!(
            parse_declared("TEXT datetime"),
            CanonicalType::DateTime { precision: None }
        );
        // Unknown type is opaque.
        assert!(matches!(
            parse_declared("geometry"),
            CanonicalType::Opaque { .. }
        ));
    }

    #[test]
    fn resolve_overlay_wins() {
        // Overlay row beats the pragma type (how enum/set are served).
        let r = resolve(Some("enum('x','y')"), "TEXT enum");
        assert_eq!(r.declared, "enum('x','y')");
        assert_eq!(
            r.canonical,
            CanonicalType::Enum {
                values: vec!["x".into(), "y".into()]
            }
        );
    }

    #[test]
    fn resolve_declared_text_path() {
        // No overlay: the (anchor-stripped) declared text wins.
        let r = resolve(None, "char(36)");
        assert_eq!(r.declared, "char(36)");
        assert_eq!(r.canonical, CanonicalType::Char { len: Some(36) });

        let r = resolve(None, "TEXT datetime");
        assert_eq!(r.declared, "datetime");
        assert_eq!(r.canonical, CanonicalType::DateTime { precision: None });
    }

    #[test]
    fn resolve_affinity_fallback_path() {
        // Bare affinity words (pre-existing collapsed columns) fall back to
        // today's behaviour.
        assert_eq!(resolve(None, "INTEGER").declared, "bigint");
        assert_eq!(resolve(None, "TEXT").declared, "longtext");
        assert_eq!(resolve(None, "BLOB").declared, "longblob");
        assert_eq!(resolve(None, "REAL").declared, "double");
        // An empty type agrees with the MySQL catalog fallback: longtext.
        assert_eq!(resolve(None, "").declared, "longtext");
    }

    #[test]
    fn anchored_preserves_affinity_even_when_the_anchor_would_drift() {
        // PG `interval` collapses to Text, but `TEXT interval` scans to Integer
        // (the `INT` substring wins). The invariant — affinity unchanged —
        // takes priority, so the bare anchor word is stored instead.
        let stored = anchored("interval", Affinity::Text);
        assert_eq!(stored, "TEXT");
        assert_eq!(Affinity::of(&stored), Affinity::Text);
        // A type whose anchored form keeps the affinity is still preserved.
        assert_eq!(anchored("datetime", Affinity::Text), "TEXT datetime");
    }

    #[test]
    fn parse_declared_handles_multi_word_pg_type_heads() {
        assert_eq!(
            parse_declared("character varying(255)"),
            CanonicalType::Varchar { len: Some(255) }
        );
        assert_eq!(
            parse_declared("char varying(100)"),
            CanonicalType::Varchar { len: Some(100) }
        );
        assert_eq!(parse_declared("double precision"), CanonicalType::Float64);
        // Single-word `character` is still a fixed-length char.
        assert_eq!(
            parse_declared("character(10)"),
            CanonicalType::Char { len: Some(10) }
        );
    }

    #[test]
    fn schema_cache_invalidates_on_version_change() {
        let mut cache = SchemaCache::new();
        let reflection: TableReflection = vec![(
            "id".into(),
            ResolvedColumn {
                declared: "char(36)".into(),
                canonical: CanonicalType::Char { len: Some(36) },
            },
        )];
        cache.put(5, "posts", reflection.clone());
        assert!(cache.get(5, "posts").is_some(), "hit at same version");
        // A new schema_version clears the cache.
        assert!(cache.get(6, "posts").is_none(), "miss after version bump");
        // And the old version's entry is gone even if we ask for v5 again.
        assert!(cache.get(5, "posts").is_none(), "stale entry cleared");
    }

    /// Drift guard (review #3): for every declared type the faithful
    /// translators (`faithful_mysql` / `faithful_pg` / `faithful_tds`) emit,
    /// the stored (anchored) form must (a) keep the collapsed affinity, (b)
    /// strip back to the exact declared text, and (c) parse in the ALTER
    /// rebuild path (via the anchored-type pre-tokenise — also a guard for
    /// review #1). The table is the union of those translators' preserved
    /// outputs with the affinity each one collapses to.
    #[test]
    fn faithful_types_anchor_without_drift() {
        use sqlparser::dialect::SQLiteDialect;
        use sqlparser::parser::Parser;

        // (declared text emitted by a faithful translator, collapsed affinity)
        let cases: &[(&str, Affinity)] = &[
            // MySQL (faithful_mysql)
            ("char", Affinity::Text),
            ("char(36)", Affinity::Text),
            ("varchar(255)", Affinity::Text),
            ("binary", Affinity::Blob),
            ("binary(16)", Affinity::Blob),
            ("varbinary", Affinity::Blob),
            ("varbinary(32)", Affinity::Blob),
            ("decimal(10,2)", Affinity::Real),
            ("datetime", Affinity::Text),
            ("datetime(6)", Affinity::Text),
            ("timestamp", Affinity::Text),
            ("timestamp(6)", Affinity::Text),
            ("time", Affinity::Text),
            ("time(6)", Affinity::Text),
            ("date", Affinity::Text),
            ("json", Affinity::Text),
            // PostgreSQL (faithful_pg)
            ("character", Affinity::Text),
            ("character(10)", Affinity::Text),
            ("character varying(255)", Affinity::Text),
            ("uuid", Affinity::Text),
            ("numeric(10,2)", Affinity::Real),
            ("bytea", Affinity::Blob),
            ("boolean", Affinity::Integer),
            ("jsonb", Affinity::Text),
            // T-SQL (faithful_tds)
            ("nvarchar(100)", Affinity::Text),
            ("varbinary(max)", Affinity::Blob),
            ("bit", Affinity::Integer),
            ("uniqueidentifier", Affinity::Text),
            ("money", Affinity::Real),
            ("image", Affinity::Blob),
        ];

        for (declared, aff) in cases {
            let stored = anchored(declared, *aff);
            // (a) storage affinity is unchanged.
            assert_eq!(
                Affinity::of(&stored),
                *aff,
                "affinity drift: {declared} -> {stored}"
            );
            // (b) stripping the anchor recovers the exact declared text.
            assert_eq!(
                strip_anchor(&stored),
                *declared,
                "strip did not round-trip: {declared} -> {stored}"
            );
            // (c) the stored form parses in the rebuild path (pre-tokenised).
            let (pre, _) =
                crate::alter::pretokenize_anchor_types(&format!("CREATE TABLE t (c {stored})"));
            assert!(
                Parser::parse_sql(&SQLiteDialect {}, &pre).is_ok(),
                "rebuild re-parse failed: {declared} -> stored {stored} -> pretokenised {pre}"
            );
        }
    }

    #[test]
    fn type_fidelity_defaults_to_faithful() {
        // Read-only: the default policy is faithful. The *effect* of toggling
        // the global is exercised in the `type_fidelity_config` integration
        // test, which owns its own process so it cannot race the capture unit
        // tests in this binary (which all assume the faithful default).
        assert_eq!(type_fidelity(), TypeFidelity::Faithful);
        assert!(faithful_capture());
    }
}
