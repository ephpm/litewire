//! Canonical-type-driven PostgreSQL type reflection.
//!
//! litewire historically collapsed every SQLite declared type to one of four
//! families and reported `Type::TEXT` (OID 25) for everything that was not an
//! integer, real, blob or bool, with the type modifier always `-1`. This
//! module replaces that with faithful reflection: it resolves a column's
//! declared type through the shared type-fidelity resolver
//! ([`litewire_translate::types::resolve`]) into a dialect-neutral
//! [`CanonicalType`], then renders that into the PostgreSQL type OID and type
//! modifier (`atttypmod`) a real server would report.
//!
//! # Conservative vs. semantic inference
//!
//! The default is **conservative** ([`InferMode::Conservative`]), following the
//! design's `wire_type_inference` recommendation: a value SQLite physically
//! stores as text is surfaced under a text-shaped OID. In particular a `uuid`
//! column reflects as `character(36)` (OID 1042, `bpchar`) rather than the
//! native `uuid` OID (2950), because the stored value is 36 characters of text
//! and claiming the native type would make a binary-reading client expect 16
//! raw bytes. [`InferMode::Semantic`] opts into the native OID where the
//! declared type names it.
//!
//! # Type modifier
//!
//! The `atttypmod` encoding this module computes is the one PostgreSQL uses in
//! `pg_attribute.atttypmod`, `information_schema` and `format_type()`:
//!
//! * `varchar(n)` / `char(n)` → `n + 4` (the 4-byte `VARHDRSZ` header);
//! * `numeric(p,s)` → `((p << 16) | s) + 4`;
//! * `time(p)` / `timestamp(p)` → `p` (fractional-seconds precision);
//! * `bit(n)` → `n`;
//! * everything else → `-1` (no modifier).
//!
//! It is **not** carried on the wire `RowDescription`: pgwire 0.28 hardcodes
//! the type-size and type-modifier fields of every `FieldDescription` to `0`
//! (see `pgwire::api::results`, `impl From<&FieldInfo> for FieldDescription`),
//! and `tokio-postgres` does not expose a `RowDescription` column's modifier to
//! its caller either. Faithful `atttypmod` therefore reaches clients through
//! the `pg_catalog` / `information_schema` reflection path, which this value
//! feeds, not through `RowDescription`. The OID *is* carried on the wire.

use litewire_translate::types::{CanonicalType, ResolvedColumn, resolve};
use pgwire::api::Type;

/// How aggressively to map a canonical type onto a native PostgreSQL OID.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum InferMode {
    /// Surface text-stored values under a text-shaped OID (`uuid` →
    /// `character(36)`). The design's recommended default.
    #[default]
    Conservative,
    /// Use the native OID the declared type names (`uuid` → `uuid`).
    Semantic,
}

impl InferMode {
    /// `Semantic` when `semantic` is true, else `Conservative`.
    #[must_use]
    pub fn from_semantic(semantic: bool) -> Self {
        if semantic {
            Self::Semantic
        } else {
            Self::Conservative
        }
    }
}

/// A column's faithful PostgreSQL wire type: the type OID and the `atttypmod`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PgColumnType {
    /// The PostgreSQL type OID, as a `pgwire`/`postgres-types` [`Type`].
    pub pg_type: Type,
    /// The `atttypmod` value (see module docs). `-1` when there is none.
    pub typmod: i32,
}

/// Resolve a SQLite declared type (as reported by the backend's `decltype`,
/// which under type fidelity is the stored, anchor-carrying declared type)
/// into the PostgreSQL type OID and `atttypmod` to reflect.
///
/// `decltype` of `None` (an expression column with no declared type) has no
/// faithful answer here; the caller infers from the first row's value instead.
#[must_use]
pub fn pg_type_for_decltype(decltype: Option<&str>, mode: InferMode) -> Option<PgColumnType> {
    let decltype = decltype?;
    let resolved = resolve(None, decltype);
    Some(pg_type_for_resolved(&resolved, mode))
}

/// Map an already-resolved column type onto its PostgreSQL OID and `atttypmod`.
#[must_use]
pub fn pg_type_for_resolved(resolved: &ResolvedColumn, mode: InferMode) -> PgColumnType {
    let (pg_type, typmod) = match &resolved.canonical {
        CanonicalType::Bool => (Type::BOOL, -1),
        CanonicalType::Int { bytes, .. } => {
            let t = match bytes {
                1 | 2 => Type::INT2,
                3 | 4 => Type::INT4,
                _ => Type::INT8,
            };
            (t, -1)
        }
        CanonicalType::Decimal { precision, scale } => {
            (Type::NUMERIC, numeric_typmod(*precision, *scale))
        }
        CanonicalType::Float32 => (Type::FLOAT4, -1),
        CanonicalType::Float64 => (Type::FLOAT8, -1),
        CanonicalType::Char { len } => (Type::BPCHAR, len_typmod(*len)),
        CanonicalType::Varchar { len } => (Type::VARCHAR, len_typmod(*len)),
        CanonicalType::Text { .. } => (Type::TEXT, -1),
        CanonicalType::Binary { .. } | CanonicalType::Varbinary { .. } | CanonicalType::Blob { .. } => {
            (Type::BYTEA, -1)
        }
        CanonicalType::Date => (Type::DATE, -1),
        CanonicalType::Time { precision } => (Type::TIME, prec_typmod(*precision)),
        CanonicalType::DateTime { precision } => (Type::TIMESTAMP, prec_typmod(*precision)),
        CanonicalType::Timestamp { precision, tz } => (
            if *tz { Type::TIMESTAMPTZ } else { Type::TIMESTAMP },
            prec_typmod(*precision),
        ),
        CanonicalType::Json => {
            if resolved.declared.eq_ignore_ascii_case("jsonb") {
                (Type::JSONB, -1)
            } else {
                (Type::JSON, -1)
            }
        }
        CanonicalType::Uuid { .. } => match mode {
            InferMode::Semantic => (Type::UUID, -1),
            InferMode::Conservative => (Type::BPCHAR, len_typmod(Some(36))),
        },
        CanonicalType::Bit { len } => (Type::BIT, len.map_or(-1, i64_to_i32)),
        // enum/set have no PostgreSQL built-in OID; text is the honest answer.
        CanonicalType::Enum { .. } | CanonicalType::Set { .. } => (Type::TEXT, -1),
        CanonicalType::Opaque { .. } => (Type::TEXT, -1),
    };
    PgColumnType { pg_type, typmod }
}

/// `atttypmod` for a length-carrying string type (`n + 4`), or `-1`.
fn len_typmod(len: Option<u32>) -> i32 {
    len.map_or(-1, |l| i64_to_i32(l) + 4)
}

/// `atttypmod` for `numeric(p[,s])`: `((p << 16) | s) + 4`, or `-1` when the
/// precision is unspecified.
fn numeric_typmod(precision: Option<u32>, scale: Option<u32>) -> i32 {
    match precision {
        Some(p) => ((i64_to_i32(p) << 16) | (i64_to_i32(scale.unwrap_or(0)) & 0xffff)) + 4,
        None => -1,
    }
}

/// `atttypmod` for a fractional-seconds precision (`time`/`timestamp`), or `-1`.
fn prec_typmod(precision: Option<u32>) -> i32 {
    precision.map_or(-1, i64_to_i32)
}

/// Saturating `u32` → `i32` (lengths/precisions never legitimately exceed
/// `i32::MAX`; a pathological declared length is clamped rather than wrapped).
fn i64_to_i32(v: u32) -> i32 {
    i32::try_from(v).unwrap_or(i32::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pg(decltype: &str) -> PgColumnType {
        pg_type_for_decltype(Some(decltype), InferMode::Conservative).unwrap()
    }

    fn pg_sem(decltype: &str) -> PgColumnType {
        pg_type_for_decltype(Some(decltype), InferMode::Semantic).unwrap()
    }

    #[test]
    fn none_has_no_faithful_type() {
        assert!(pg_type_for_decltype(None, InferMode::Conservative).is_none());
    }

    #[test]
    fn integer_widths_map_by_bytes() {
        assert_eq!(pg("tinyint").pg_type, Type::INT2);
        assert_eq!(pg("smallint").pg_type, Type::INT2);
        assert_eq!(pg("mediumint").pg_type, Type::INT4);
        assert_eq!(pg("int").pg_type, Type::INT4);
        assert_eq!(pg("bigint").pg_type, Type::INT8);
    }

    /// A *bare* `INTEGER` is one of the resolver's affinity keywords: it
    /// carries no declared width, so [`resolve`] routes it to the `bigint`
    /// fallback and it reflects as int8 — not int4. This is the documented
    /// "integer width is not preserved through the SQLite affinity collapse"
    /// limitation, and it is exactly how a plain `integer` column (which
    /// collapses to a bare `INTEGER` affinity) reflects on the wire.
    #[test]
    fn bare_integer_affinity_falls_back_to_int8() {
        assert_eq!(pg("integer").pg_type, Type::INT8);
    }

    #[test]
    fn tinyint1_is_bool() {
        assert_eq!(pg("tinyint(1)").pg_type, Type::BOOL);
        assert_eq!(pg("boolean").pg_type, Type::BOOL);
    }

    #[test]
    fn char_and_varchar_carry_length_typmod() {
        let c = pg("char(36)");
        assert_eq!(c.pg_type, Type::BPCHAR);
        assert_eq!(c.typmod, 40); // 36 + 4
        let v = pg("varchar(255)");
        assert_eq!(v.pg_type, Type::VARCHAR);
        assert_eq!(v.typmod, 259); // 255 + 4
    }

    #[test]
    fn unqualified_char_has_no_typmod() {
        assert_eq!(pg("varchar").typmod, -1);
        assert_eq!(pg("char").typmod, -1);
    }

    #[test]
    fn numeric_typmod_packs_precision_and_scale() {
        let n = pg("numeric(10,2)");
        assert_eq!(n.pg_type, Type::NUMERIC);
        // ((10 << 16) | 2) + 4 = 655366
        assert_eq!(n.typmod, ((10 << 16) | 2) + 4);
        // Bare numeric: no modifier.
        assert_eq!(pg("numeric").typmod, -1);
    }

    #[test]
    fn text_and_blob_families() {
        assert_eq!(pg("text").pg_type, Type::TEXT);
        assert_eq!(pg("longtext").pg_type, Type::TEXT);
        assert_eq!(pg("bytea").pg_type, Type::BYTEA);
        assert_eq!(pg("blob").pg_type, Type::BYTEA);
        assert_eq!(pg("binary(16)").pg_type, Type::BYTEA);
    }

    #[test]
    fn temporal_types() {
        assert_eq!(pg("date").pg_type, Type::DATE);
        assert_eq!(pg("time").pg_type, Type::TIME);
        assert_eq!(pg("datetime").pg_type, Type::TIMESTAMP);
        assert_eq!(pg("timestamp").pg_type, Type::TIMESTAMP);
        assert_eq!(pg("timestamptz").pg_type, Type::TIMESTAMPTZ);
        assert_eq!(pg("timestamp(6)").typmod, 6);
    }

    #[test]
    fn json_vs_jsonb_distinguished_by_declared_text() {
        assert_eq!(pg("json").pg_type, Type::JSON);
        assert_eq!(pg("jsonb").pg_type, Type::JSONB);
    }

    #[test]
    fn uuid_conservative_is_bpchar_semantic_is_uuid() {
        let c = pg("uuid");
        assert_eq!(c.pg_type, Type::BPCHAR);
        assert_eq!(c.typmod, 40); // character(36)
        assert_eq!(pg_sem("uuid").pg_type, Type::UUID);
    }

    #[test]
    fn boolean_float_bit() {
        assert_eq!(pg("float").pg_type, Type::FLOAT4);
        assert_eq!(pg("double").pg_type, Type::FLOAT8);
        assert_eq!(pg("bit(8)").pg_type, Type::BIT);
        assert_eq!(pg("bit(8)").typmod, 8);
    }

    #[test]
    fn anchored_declared_type_is_stripped_before_mapping() {
        // The stored faithful form carries an affinity anchor; resolve() strips
        // it, so the mapping sees the real declared type.
        assert_eq!(pg("REAL numeric(10,2)").pg_type, Type::NUMERIC);
        assert_eq!(pg("TEXT datetime").pg_type, Type::TIMESTAMP);
        assert_eq!(pg("BLOB binary(16)").pg_type, Type::BYTEA);
    }

    #[test]
    fn enum_and_opaque_fall_back_to_text() {
        assert_eq!(pg("enum('a','b')").pg_type, Type::TEXT);
        assert_eq!(pg("geometry").pg_type, Type::TEXT);
    }
}
