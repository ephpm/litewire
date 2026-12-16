//! TDS response token encoding.
//!
//! Builds the binary token stream that goes inside TDS response packets.
//! Tokens are self-describing: a single byte identifies the token type,
//! followed by type-specific data.
//!
//! # COLMETADATA type fidelity
//!
//! The column type reported in COLMETADATA (and the matching value encoding)
//! is derived from the column's resolved canonical type
//! ([`litewire_translate::types`]), so a `char(36)` reflects as
//! `CHAR(36)`, a `decimal(10,2)` as `DECIMAL(10,2)`, a `uniqueidentifier` as
//! `UNIQUEIDENTIFIER`, and so on — rather than the old four-type collapse
//! (bigint/float/nvarchar(4000)/varbinary). Columns with no declared type (an
//! expression, or a catalog-view projection) fall back to inferring a scalar
//! type from the first row's value, so `object_id`/`system_type_id` come back
//! as integers rather than strings.

use bytes::{BufMut, BytesMut};
use litewire_backend::{Column, Value};
use litewire_translate::types::{self, CanonicalType};

// ── Token type constants ───────────────────────────────────────────────────

pub const TOKEN_ENVCHANGE: u8 = 0xE3;
pub const TOKEN_INFO: u8 = 0xAB;
pub const TOKEN_LOGINACK: u8 = 0xAD;
pub const TOKEN_COLMETADATA: u8 = 0x81;
pub const TOKEN_ROW: u8 = 0xD1;
pub const TOKEN_DONE: u8 = 0xFD;
pub const TOKEN_ERROR: u8 = 0xAA;

// ── DONE status flags ──────────────────────────────────────────────────────

pub const DONE_FINAL: u16 = 0x0000;
pub const DONE_COUNT: u16 = 0x0010;

// ── TDS type IDs for COLMETADATA (TDS 7.3+) ────────────────────────────────

/// UNIQUEIDENTIFIER (16-byte GUID).
const TYPE_GUID: u8 = 0x24;
/// Variable-length integer (1/2/4/8 bytes).
const TYPE_INTN: u8 = 0x26;
/// DATE (3 bytes, days since 0001-01-01).
const TYPE_DATEN: u8 = 0x28;
/// TIME(n).
const TYPE_TIMEN: u8 = 0x29;
/// DATETIME2(n).
const TYPE_DATETIME2: u8 = 0x2A;
/// Variable-length bit.
const TYPE_BITN: u8 = 0x68;
/// DECIMAL(p,s).
const TYPE_DECIMALN: u8 = 0x6A;
/// Variable-length float (4/8 bytes).
const TYPE_FLTN: u8 = 0x6D;
/// Variable-length binary (BIGVARBINARY).
const TYPE_BIGVARBINARY: u8 = 0xA5;
/// Variable-length non-Unicode string (BIGVARCHAR).
const TYPE_BIGVARCHAR: u8 = 0xA7;
/// Fixed-length binary (BIGBINARY).
const TYPE_BIGBINARY: u8 = 0xAD;
/// Fixed-length non-Unicode string (BIGCHAR).
const TYPE_BIGCHAR: u8 = 0xAF;
/// Variable-length Unicode string (NVARCHAR, UTF-16LE).
const TYPE_NVARCHAR: u8 = 0xE7;
/// Fixed-length Unicode string (NCHAR, UTF-16LE).
const TYPE_NCHAR: u8 = 0xEF;

/// A string/binary length field of `0xFFFF` in COLMETADATA signals a MAX
/// (partially length-prefixed, "PLP") type.
const PLP_MAX: u16 = 0xFFFF;
/// PLP NULL marker (8-byte length prefix).
const PLP_NULL: u64 = 0xFFFF_FFFF_FFFF_FFFF;
/// PLP terminator chunk length.
const PLP_TERMINATOR: u32 = 0;

/// Null marker for a fixed-size (non-PLP) string/binary value.
const CHARBIN_NULL: u16 = 0xFFFF;

// ── Collation (used for non-Unicode / Unicode string types) ────────────────

/// Default collation bytes (SQL_Latin1_General_CP1_CI_AS). The low word of
/// the LCID is `0x0409` (en-US) → codepage 1252, which decodes ASCII/Latin-1
/// faithfully on the client side.
const DEFAULT_COLLATION: [u8; 5] = [0x09, 0x04, 0xD0, 0x00, 0x34];

/// Information about a column for the TDS wire format.
pub struct TdsColumn {
    pub name: String,
    pub tds_type: TdsType,
}

/// A TDS wire type with the length / precision / scale needed to render both
/// its COLMETADATA TYPE_INFO and its row values faithfully.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TdsType {
    /// `BIT` (nullable, BITN).
    Bit,
    /// Signed integer of the given byte width (1/2/4/8), INTN.
    Int { bytes: u8 },
    /// Floating point of the given byte width (4/8), FLTN.
    Float { bytes: u8 },
    /// `DECIMAL(p,s)` / `NUMERIC(p,s)`.
    Decimal { precision: u8, scale: u8 },
    /// Fixed-length string. `unicode` selects NCHAR vs BIGCHAR; `chars` is the
    /// length in characters.
    Char { unicode: bool, chars: u16 },
    /// Variable-length string. `unicode` selects NVARCHAR vs BIGVARCHAR;
    /// `chars` is the length in characters, or `None` for a MAX type.
    VarChar { unicode: bool, chars: Option<u16> },
    /// Fixed-length binary (BIGBINARY), `len` bytes.
    Binary { len: u16 },
    /// Variable-length binary (BIGVARBINARY), `len` bytes or `None` for MAX.
    VarBinary { len: Option<u16> },
    /// `DATE`.
    Date,
    /// `TIME(scale)`.
    Time { scale: u8 },
    /// `DATETIME2(scale)`.
    DateTime2 { scale: u8 },
    /// `UNIQUEIDENTIFIER`.
    Guid,
}

impl TdsType {
    /// The default type for a column with no declared type and no value to
    /// infer from: a Unicode MAX string, which carries any value as text.
    const DEFAULT: TdsType = TdsType::VarChar {
        unicode: true,
        chars: None,
    };
}

/// Clamp an integer byte width to the four TDS INTN widths (1/2/4/8). A
/// 3-byte `mediumint` widens to 4; anything unusual widens to 8.
fn clamp_int_bytes(bytes: u8) -> u8 {
    match bytes {
        1 => 1,
        2 => 2,
        3 | 4 => 4,
        _ => 8,
    }
}

/// The DECIMAL/NUMERIC on-wire magnitude size (including the sign byte) for a
/// given precision: 5, 9, 13 or 17.
fn decimal_size(precision: u8) -> u8 {
    match precision {
        0..=9 => 5,
        10..=19 => 9,
        20..=28 => 13,
        _ => 17,
    }
}

/// Map a resolved canonical type to its faithful TDS wire type. `declared` is
/// the (anchor-stripped) declared text, used only to tell a Unicode `nchar` /
/// `nvarchar` from a non-Unicode `char` / `varchar` (the canonical model does
/// not record the `N` prefix).
#[must_use]
pub fn canonical_to_tds(declared: &str, canonical: &CanonicalType) -> TdsType {
    let unicode = declared.trim_start().to_ascii_lowercase().starts_with('n');
    match canonical {
        CanonicalType::Bool | CanonicalType::Bit { .. } => TdsType::Bit,
        CanonicalType::Int { bytes, .. } => TdsType::Int {
            bytes: clamp_int_bytes(*bytes),
        },
        CanonicalType::Decimal { precision, scale } => {
            let precision = precision.unwrap_or(18).clamp(1, 38) as u8;
            let scale = scale.unwrap_or(0).min(u32::from(precision)) as u8;
            TdsType::Decimal { precision, scale }
        }
        CanonicalType::Float32 => TdsType::Float { bytes: 4 },
        CanonicalType::Float64 => TdsType::Float { bytes: 8 },
        CanonicalType::Char { len } => {
            let chars = len.unwrap_or(1).clamp(1, 8000) as u16;
            TdsType::Char { unicode, chars }
        }
        CanonicalType::Varchar { len } => {
            let chars = match len {
                Some(n) if *n >= 1 && *n <= 8000 => Some(*n as u16),
                _ => None, // MAX (or absent / oversized)
            };
            TdsType::VarChar { unicode, chars }
        }
        // Unbounded text families reflect as NVARCHAR(MAX).
        CanonicalType::Text { .. } | CanonicalType::Json => TdsType::VarChar {
            unicode: true,
            chars: None,
        },
        CanonicalType::Binary { len } => TdsType::Binary {
            len: len.unwrap_or(1).clamp(1, 8000) as u16,
        },
        CanonicalType::Varbinary { len } => {
            let len = match len {
                Some(n) if *n >= 1 && *n <= 8000 => Some(*n as u16),
                _ => None,
            };
            TdsType::VarBinary { len }
        }
        CanonicalType::Blob { .. } => TdsType::VarBinary { len: None },
        CanonicalType::Date => TdsType::Date,
        CanonicalType::Time { precision } => TdsType::Time {
            scale: precision.unwrap_or(7).min(7) as u8,
        },
        CanonicalType::DateTime { precision } | CanonicalType::Timestamp { precision, .. } => {
            TdsType::DateTime2 {
                scale: precision.unwrap_or(7).min(7) as u8,
            }
        }
        CanonicalType::Uuid { .. } => TdsType::Guid,
        // enum/set and anything the parser did not recognise: carry as text.
        CanonicalType::Enum { .. } | CanonicalType::Set { .. } | CanonicalType::Opaque { .. } => {
            TdsType::VarChar {
                unicode: true,
                chars: Some(4000),
            }
        }
    }
}

/// Infer a scalar TDS type from an actual runtime value (used for columns with
/// no declared type, e.g. expressions and catalog-view projections). Integers
/// and floats stay scalar INT/FLOAT so a client reads them as numbers.
#[must_use]
pub fn value_to_tds_type(val: &Value) -> TdsType {
    match val {
        Value::Null => TdsType::DEFAULT,
        Value::Integer(_) => TdsType::Int { bytes: 8 },
        Value::Float(_) => TdsType::Float { bytes: 8 },
        Value::Text(_) => TdsType::DEFAULT,
        Value::Blob(_) => TdsType::VarBinary { len: None },
    }
}

/// Build column metadata from backend columns + optional first row for type
/// inference. A declared type is resolved through the type-fidelity resolver;
/// a column with none infers a scalar type from the first row's value.
pub fn build_columns(columns: &[Column], first_row: Option<&[Value]>) -> Vec<TdsColumn> {
    columns
        .iter()
        .enumerate()
        .map(|(idx, col)| {
            let tds_type = match col.decltype.as_deref() {
                Some(decltype) if !decltype.trim().is_empty() => {
                    let resolved = types::resolve(None, decltype);
                    canonical_to_tds(&resolved.declared, &resolved.canonical)
                }
                _ => first_row
                    .and_then(|row| row.get(idx))
                    .map(value_to_tds_type)
                    .unwrap_or(TdsType::DEFAULT),
            };
            TdsColumn {
                name: col.name.clone(),
                tds_type,
            }
        })
        .collect()
}

// ── Token writers ──────────────────────────────────────────────────────────

/// Write a LOGINACK token.
///
/// Confirms successful login with server name and TDS version.
pub fn write_loginack(buf: &mut BytesMut, server_name: &str) {
    let name_utf16: Vec<u8> = server_name
        .encode_utf16()
        .flat_map(|c| c.to_le_bytes())
        .collect();

    // Token + length(u16) + interface(u8) + tds_version(u32) + name_len(u8) + name + version(u32)
    let body_len = 1 + 4 + 1 + name_utf16.len() + 4;

    buf.put_u8(TOKEN_LOGINACK);
    buf.put_u16_le(body_len as u16);
    buf.put_u8(1); // Interface: SQL (1)
    buf.put_u32(0x7400_0004); // TDS 7.4
    buf.put_u8((server_name.chars().count()) as u8); // Name length (in chars)
    buf.put_slice(&name_utf16);
    buf.put_u32_le(0x0F00_0000); // Server version (15.0.0.0)
}

/// Write an ENVCHANGE token for database change.
pub fn write_envchange_database(buf: &mut BytesMut, db_name: &str) {
    let name_utf16: Vec<u8> = db_name
        .encode_utf16()
        .flat_map(|c| c.to_le_bytes())
        .collect();
    let char_len = db_name.chars().count() as u8;

    // type(1) + new_len(1) + new_value + old_len(1) + old_value
    let body_len = 1 + 1 + name_utf16.len() + 1 + name_utf16.len();

    buf.put_u8(TOKEN_ENVCHANGE);
    buf.put_u16_le(body_len as u16);
    buf.put_u8(1); // Type: Database
    buf.put_u8(char_len);
    buf.put_slice(&name_utf16);
    buf.put_u8(char_len);
    buf.put_slice(&name_utf16);
}

/// Write an ENVCHANGE token for packet size.
pub fn write_envchange_packet_size(buf: &mut BytesMut, size: u32) {
    let new_str = size.to_string();
    let new_utf16: Vec<u8> = new_str
        .encode_utf16()
        .flat_map(|c| c.to_le_bytes())
        .collect();
    let old_str = "4096";
    let old_utf16: Vec<u8> = old_str
        .encode_utf16()
        .flat_map(|c| c.to_le_bytes())
        .collect();

    let body_len = 1 + 1 + new_utf16.len() + 1 + old_utf16.len();

    buf.put_u8(TOKEN_ENVCHANGE);
    buf.put_u16_le(body_len as u16);
    buf.put_u8(4); // Type: Packet size
    buf.put_u8(new_str.chars().count() as u8);
    buf.put_slice(&new_utf16);
    buf.put_u8(old_str.chars().count() as u8);
    buf.put_slice(&old_utf16);
}

/// Write an INFO token.
pub fn write_info(buf: &mut BytesMut, number: u32, message: &str) {
    write_info_or_error(buf, TOKEN_INFO, number, 1, message, "", "", 0);
}

/// Write an ERROR token.
pub fn write_error(buf: &mut BytesMut, number: u32, message: &str) {
    write_info_or_error(buf, TOKEN_ERROR, number, 14, message, "", "", 0);
}

/// Shared writer for INFO (0xAB) and ERROR (0xAA) tokens -- same format.
#[allow(clippy::too_many_arguments)]
fn write_info_or_error(
    buf: &mut BytesMut,
    token: u8,
    number: u32,
    state: u8,
    message: &str,
    server_name: &str,
    proc_name: &str,
    line: u32,
) {
    let msg_utf16: Vec<u8> = message
        .encode_utf16()
        .flat_map(|c| c.to_le_bytes())
        .collect();
    let srv_utf16: Vec<u8> = server_name
        .encode_utf16()
        .flat_map(|c| c.to_le_bytes())
        .collect();
    let proc_utf16: Vec<u8> = proc_name
        .encode_utf16()
        .flat_map(|c| c.to_le_bytes())
        .collect();

    // number(4) + state(1) + class(1) + msg_len(2) + msg + srv_len(1) + srv + proc_len(1) + proc + line(4)
    let body_len = 4 + 1 + 1 + 2 + msg_utf16.len() + 1 + srv_utf16.len() + 1 + proc_utf16.len() + 4;

    buf.put_u8(token);
    buf.put_u16_le(body_len as u16);
    buf.put_u32_le(number);
    buf.put_u8(state); // State
    buf.put_u8(if token == TOKEN_ERROR { 14 } else { 0 }); // Class (severity)
    buf.put_u16_le(message.chars().count() as u16);
    buf.put_slice(&msg_utf16);
    buf.put_u8(server_name.chars().count() as u8);
    buf.put_slice(&srv_utf16);
    buf.put_u8(proc_name.chars().count() as u8);
    buf.put_slice(&proc_utf16);
    buf.put_u32_le(line);
}

/// Write the TYPE_INFO (type id + length / precision / scale / collation) for
/// one column, as it appears in COLMETADATA and in RPC parameter metadata.
fn write_type_info(buf: &mut BytesMut, ty: TdsType) {
    match ty {
        TdsType::Bit => {
            buf.put_u8(TYPE_BITN);
            buf.put_u8(1);
        }
        TdsType::Int { bytes } => {
            buf.put_u8(TYPE_INTN);
            buf.put_u8(bytes);
        }
        TdsType::Float { bytes } => {
            buf.put_u8(TYPE_FLTN);
            buf.put_u8(bytes);
        }
        TdsType::Decimal { precision, scale } => {
            buf.put_u8(TYPE_DECIMALN);
            buf.put_u8(decimal_size(precision));
            buf.put_u8(precision);
            buf.put_u8(scale);
        }
        TdsType::Char { unicode, chars } => {
            if unicode {
                buf.put_u8(TYPE_NCHAR);
                buf.put_u16_le(chars.saturating_mul(2));
            } else {
                buf.put_u8(TYPE_BIGCHAR);
                buf.put_u16_le(chars);
            }
            buf.put_slice(&DEFAULT_COLLATION);
        }
        TdsType::VarChar { unicode, chars } => {
            buf.put_u8(if unicode {
                TYPE_NVARCHAR
            } else {
                TYPE_BIGVARCHAR
            });
            match chars {
                Some(n) if unicode => buf.put_u16_le(n.saturating_mul(2)),
                Some(n) => buf.put_u16_le(n),
                None => buf.put_u16_le(PLP_MAX),
            }
            buf.put_slice(&DEFAULT_COLLATION);
        }
        TdsType::Binary { len } => {
            buf.put_u8(TYPE_BIGBINARY);
            buf.put_u16_le(len);
        }
        TdsType::VarBinary { len } => {
            buf.put_u8(TYPE_BIGVARBINARY);
            buf.put_u16_le(len.unwrap_or(PLP_MAX));
        }
        TdsType::Date => {
            buf.put_u8(TYPE_DATEN);
        }
        TdsType::Time { scale } => {
            buf.put_u8(TYPE_TIMEN);
            buf.put_u8(scale);
        }
        TdsType::DateTime2 { scale } => {
            buf.put_u8(TYPE_DATETIME2);
            buf.put_u8(scale);
        }
        TdsType::Guid => {
            buf.put_u8(TYPE_GUID);
            buf.put_u8(16);
        }
    }
}

/// Write a COLMETADATA token describing result set columns.
pub fn write_colmetadata(buf: &mut BytesMut, columns: &[TdsColumn]) {
    buf.put_u8(TOKEN_COLMETADATA);
    buf.put_u16_le(columns.len() as u16); // Column count

    for col in columns {
        buf.put_u32_le(0); // UserType
        buf.put_u16_le(0x08); // Flags: nullable
        write_type_info(buf, col.tds_type);

        // Column name (B_VARCHAR: length in chars as u8, then UTF-16LE).
        let name_utf16: Vec<u8> = col
            .name
            .encode_utf16()
            .flat_map(|c| c.to_le_bytes())
            .collect();
        buf.put_u8(col.name.chars().count() as u8);
        buf.put_slice(&name_utf16);
    }
}

/// Write a ROW token for one result row.
pub fn write_row(buf: &mut BytesMut, columns: &[TdsColumn], row: &[Value]) {
    buf.put_u8(TOKEN_ROW);

    for (idx, val) in row.iter().enumerate() {
        let tds_type = columns.get(idx).map_or(TdsType::DEFAULT, |c| c.tds_type);
        write_value(buf, val, tds_type);
    }
}

// ── Value coercion helpers ──────────────────────────────────────────────────

/// Coerce a SQLite value to an `i64`, if it holds one.
fn as_i64(val: &Value) -> Option<i64> {
    match val {
        Value::Integer(i) => Some(*i),
        Value::Float(f) => Some(*f as i64),
        Value::Text(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

/// Coerce a SQLite value to an `f64`, if it holds one.
fn as_f64(val: &Value) -> Option<f64> {
    match val {
        Value::Integer(i) => Some(*i as f64),
        Value::Float(f) => Some(*f),
        Value::Text(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
}

/// Coerce a SQLite value to its string form.
fn as_string(val: &Value) -> Option<String> {
    match val {
        Value::Null => None,
        Value::Integer(i) => Some(i.to_string()),
        Value::Float(f) => Some(f.to_string()),
        Value::Text(s) => Some(s.clone()),
        Value::Blob(b) => Some(String::from_utf8_lossy(b).into_owned()),
    }
}

/// Coerce a SQLite value to raw bytes, if it holds any.
fn as_bytes(val: &Value) -> Option<Vec<u8>> {
    match val {
        Value::Null => None,
        Value::Blob(b) => Some(b.clone()),
        Value::Text(s) => Some(s.as_bytes().to_vec()),
        Value::Integer(i) => Some(i.to_string().into_bytes()),
        Value::Float(f) => Some(f.to_string().into_bytes()),
    }
}

// ── Value writers ───────────────────────────────────────────────────────────

/// Encode a single value in TDS wire format for the column's declared type.
fn write_value(buf: &mut BytesMut, val: &Value, tds_type: TdsType) {
    if matches!(val, Value::Null) {
        write_null(buf, tds_type);
        return;
    }
    match tds_type {
        TdsType::Bit => {
            let b = as_i64(val).map(|i| i != 0).unwrap_or(false);
            buf.put_u8(1);
            buf.put_u8(u8::from(b));
        }
        TdsType::Int { bytes } => match as_i64(val) {
            Some(i) => write_intn(buf, i, bytes),
            None => write_null(buf, tds_type),
        },
        TdsType::Float { bytes } => match as_f64(val) {
            Some(f) => {
                if bytes == 4 {
                    buf.put_u8(4);
                    buf.put_f32_le(f as f32);
                } else {
                    buf.put_u8(8);
                    buf.put_f64_le(f);
                }
            }
            None => write_null(buf, tds_type),
        },
        TdsType::Decimal { precision, scale } => {
            // Prefer an exact string parse (keeps full precision for a decimal
            // stored as text); fall back to the f64 path for numeric storage.
            if let Value::Text(s) = val
                && let Some((positive, magnitude)) = parse_decimal_mantissa(s, scale)
            {
                write_decimal_parts(buf, precision, positive, magnitude);
                return;
            }
            match as_f64(val) {
                Some(f) => write_decimal(buf, f, precision, scale),
                None => write_null(buf, tds_type),
            }
        }
        TdsType::Char { unicode, .. } | TdsType::VarChar { unicode, .. } => {
            let max = matches!(tds_type, TdsType::VarChar { chars: None, .. });
            match as_string(val) {
                Some(s) => write_string(buf, &s, unicode, max),
                None => write_null(buf, tds_type),
            }
        }
        TdsType::Binary { .. } | TdsType::VarBinary { .. } => {
            let max = matches!(tds_type, TdsType::VarBinary { len: None });
            match as_bytes(val) {
                Some(b) => write_binary(buf, &b, max),
                None => write_null(buf, tds_type),
            }
        }
        TdsType::Date => match val {
            Value::Text(s) => match parse_date(s) {
                Some((y, m, d)) => {
                    buf.put_u8(3);
                    put_u24_le(buf, days_since_year_one(y, m, d));
                }
                None => write_null(buf, tds_type),
            },
            _ => write_null(buf, tds_type),
        },
        TdsType::Time { scale } => match val {
            Value::Text(s) => match parse_time(s, scale) {
                Some(incr) => write_time_body(buf, incr, scale),
                None => write_null(buf, tds_type),
            },
            _ => write_null(buf, tds_type),
        },
        TdsType::DateTime2 { scale } => match val {
            Value::Text(s) => {
                write_datetime2(buf, s, scale).unwrap_or_else(|| write_null(buf, tds_type))
            }
            _ => write_null(buf, tds_type),
        },
        TdsType::Guid => match val {
            Value::Text(s) => match parse_guid(s) {
                Some(bytes) => {
                    buf.put_u8(16);
                    buf.put_slice(&bytes);
                }
                None => write_null(buf, tds_type),
            },
            _ => write_null(buf, tds_type),
        },
    }
}

/// Write the NULL encoding for a column type.
fn write_null(buf: &mut BytesMut, tds_type: TdsType) {
    match tds_type {
        TdsType::Bit
        | TdsType::Int { .. }
        | TdsType::Float { .. }
        | TdsType::Decimal { .. }
        | TdsType::Date
        | TdsType::Time { .. }
        | TdsType::DateTime2 { .. }
        | TdsType::Guid => {
            buf.put_u8(0); // zero-length = NULL
        }
        TdsType::Char { .. } => {
            buf.put_u16_le(CHARBIN_NULL);
        }
        TdsType::VarChar { chars: None, .. } | TdsType::VarBinary { len: None } => {
            buf.put_u64_le(PLP_NULL);
        }
        TdsType::VarChar { .. } | TdsType::Binary { .. } | TdsType::VarBinary { .. } => {
            buf.put_u16_le(CHARBIN_NULL);
        }
    }
}

/// Choose the INTN value width that actually represents `value` without loss,
/// never narrower than the column's declared width. TDS `tinyint` (width 1) is
/// **unsigned** `0..=255`; `smallint`/`int`/`bigint` (2/4/8) are signed. INTN
/// row values are self-describing (each carries its own length prefix), so a
/// value that overflows the declared width widens to 2/4/8 rather than wrapping
/// — emitting the right number beats silently truncating it to a bogus one.
fn fit_int_bytes(value: i64, declared: u8) -> u8 {
    let fits = |w: u8| match w {
        1 => (0..=255).contains(&value),
        2 => (i64::from(i16::MIN)..=i64::from(i16::MAX)).contains(&value),
        4 => (i64::from(i32::MIN)..=i64::from(i32::MAX)).contains(&value),
        _ => true,
    };
    for w in [declared, 2, 4, 8] {
        if fits(w) {
            return w;
        }
    }
    8
}

/// Write an INTN value, widening the declared width if needed so the value is
/// never silently truncated (little-endian two's complement; width 1 unsigned).
fn write_intn(buf: &mut BytesMut, value: i64, declared_bytes: u8) {
    let bytes = fit_int_bytes(value, declared_bytes);
    buf.put_u8(bytes);
    let le = value.to_le_bytes();
    buf.put_slice(&le[..bytes as usize]);
}

/// Write a DECIMAL/NUMERIC value from an already-scaled sign + magnitude. The
/// magnitude is saturated to what the on-wire field holds (`4/8/12/16` bytes),
/// so a value exceeding the declared precision never wraps to a bogus number.
fn write_decimal_parts(buf: &mut BytesMut, precision: u8, positive: bool, magnitude: u128) {
    let size = decimal_size(precision); // total on-wire length incl. sign byte
    let mag_bytes = (size - 1) as usize; // 4 / 8 / 12 / 16
    let cap: u128 = if mag_bytes >= 16 {
        u128::MAX
    } else {
        (1u128 << (mag_bytes * 8)) - 1
    };
    let magnitude = magnitude.min(cap);
    buf.put_u8(size);
    buf.put_u8(u8::from(positive));
    let le = magnitude.to_le_bytes(); // 16 bytes
    buf.put_slice(&le[..mag_bytes]);
}

/// Write a DECIMAL/NUMERIC value scaled to `scale` fractional digits (f64 path;
/// use [`parse_decimal_mantissa`] + [`write_decimal_parts`] for exact text).
fn write_decimal(buf: &mut BytesMut, value: f64, precision: u8, scale: u8) {
    let scaled = (value.abs() * 10f64.powi(i32::from(scale))).round();
    let magnitude: u128 = if scaled.is_finite() && scaled >= 0.0 {
        scaled as u128
    } else {
        0
    };
    write_decimal_parts(buf, precision, value >= 0.0, magnitude);
}

/// Parse a decimal string into a sign and a magnitude scaled to exactly `scale`
/// fractional digits, without going through `f64` (so `decimal(38,s)` keeps full
/// precision). Rounds half-up on the first dropped fractional digit. Returns
/// `None` if the text is not a plain decimal numeral.
fn parse_decimal_mantissa(s: &str, scale: u8) -> Option<(bool, u128)> {
    let t = s.trim();
    let (positive, rest) = match t.strip_prefix('-') {
        Some(r) => (false, r),
        None => (true, t.strip_prefix('+').unwrap_or(t)),
    };
    let (int_part, frac_part) = match rest.split_once('.') {
        Some((a, b)) => (a, b),
        None => (rest, ""),
    };
    if int_part.is_empty() && frac_part.is_empty() {
        return None;
    }
    if !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let scale = scale as usize;
    let mut digits = String::with_capacity(int_part.len() + scale);
    digits.push_str(int_part);
    let frac_bytes = frac_part.as_bytes();
    for i in 0..scale {
        digits.push(if i < frac_bytes.len() {
            frac_bytes[i] as char
        } else {
            '0'
        });
    }
    let trimmed = digits.trim_start_matches('0');
    // An empty string means all-zero (0); a non-empty string that overflows
    // `u128` saturates, and `write_decimal_parts` clamps it to the field.
    let mut magnitude: u128 = if trimmed.is_empty() {
        0
    } else {
        trimmed.parse().unwrap_or(u128::MAX)
    };
    // Round half-up using the first dropped fractional digit.
    if let Some(&d) = frac_bytes.get(scale)
        && d >= b'5'
    {
        magnitude = magnitude.saturating_add(1);
    }
    Some((positive, magnitude))
}

/// The largest byte count a non-MAX (`u16`-length-prefixed) string or binary
/// value may carry: `0xFFFF` is reserved as the NULL marker, so a real value
/// tops out one below it.
const CHARBIN_MAX_LEN: usize = 0xFFFE;

/// Encode a char into a single CP1252 (Windows-1252) byte, if it has one.
/// ASCII (`0x00..=0x7F`) and the Latin-1 upper range (`0xA0..=0xFF`) map to
/// their own code point; the `0x80..=0x9F` band holds CP1252's extra
/// printables (€ ‚ ƒ „ … † ‡ ' ' " " • – — ™ …), which Latin-1 lacks.
fn cp1252_byte(c: char) -> Option<u8> {
    match c {
        '\u{00}'..='\u{7F}' | '\u{A0}'..='\u{FF}' => Some(c as u8),
        '\u{20AC}' => Some(0x80),
        '\u{201A}' => Some(0x82),
        '\u{0192}' => Some(0x83),
        '\u{201E}' => Some(0x84),
        '\u{2026}' => Some(0x85),
        '\u{2020}' => Some(0x86),
        '\u{2021}' => Some(0x87),
        '\u{02C6}' => Some(0x88),
        '\u{2030}' => Some(0x89),
        '\u{0160}' => Some(0x8A),
        '\u{2039}' => Some(0x8B),
        '\u{0152}' => Some(0x8C),
        '\u{017D}' => Some(0x8E),
        '\u{2018}' => Some(0x91),
        '\u{2019}' => Some(0x92),
        '\u{201C}' => Some(0x93),
        '\u{201D}' => Some(0x94),
        '\u{2022}' => Some(0x95),
        '\u{2013}' => Some(0x96),
        '\u{2014}' => Some(0x97),
        '\u{02DC}' => Some(0x98),
        '\u{2122}' => Some(0x99),
        '\u{0161}' => Some(0x9A),
        '\u{203A}' => Some(0x9B),
        '\u{0153}' => Some(0x9C),
        '\u{017E}' => Some(0x9E),
        '\u{0178}' => Some(0x9F),
        _ => None,
    }
}

/// Write a string value: non-PLP (`u16` length + bytes) for a bounded type, or
/// PLP for a MAX type. `unicode` selects UTF-16LE vs CP1252 bytes. A bounded
/// value longer than the `u16` length field can express is clamped so the
/// declared length and the bytes written always agree (an over-long value
/// never desyncs the stream); for Unicode the clamp stays on a code-unit
/// boundary.
fn write_string(buf: &mut BytesMut, s: &str, unicode: bool, max: bool) {
    let data: Vec<u8> = if unicode {
        s.encode_utf16().flat_map(|c| c.to_le_bytes()).collect()
    } else {
        // Non-Unicode BIGCHAR/BIGVARCHAR: encode to the declared CP1252
        // collation; a char CP1252 cannot represent falls back to '?'.
        s.chars().map(|c| cp1252_byte(c).unwrap_or(b'?')).collect()
    };
    if max {
        write_plp(buf, &data);
    } else {
        let mut n = data.len().min(CHARBIN_MAX_LEN);
        if unicode {
            n &= !1; // keep whole UTF-16 code units
        }
        buf.put_u16_le(n as u16);
        buf.put_slice(&data[..n]);
    }
}

/// Write a binary value: non-PLP for a bounded type, PLP for a MAX type. A
/// bounded value longer than the `u16` length field is clamped so the declared
/// length matches the bytes written (never a wrapped length over full data).
fn write_binary(buf: &mut BytesMut, data: &[u8], max: bool) {
    if max {
        write_plp(buf, data);
    } else {
        let n = data.len().min(CHARBIN_MAX_LEN);
        buf.put_u16_le(n as u16);
        buf.put_slice(&data[..n]);
    }
}

/// Write a partially-length-prefixed (PLP) body: total length, a single data
/// chunk, then the zero-length terminator.
fn write_plp(buf: &mut BytesMut, data: &[u8]) {
    buf.put_u64_le(data.len() as u64);
    if !data.is_empty() {
        buf.put_u32_le(data.len() as u32);
        buf.put_slice(data);
    }
    buf.put_u32_le(PLP_TERMINATOR);
}

/// Write a `TIME(scale)` value body: a length byte then the little-endian
/// increments (3/4/5 bytes depending on scale).
fn write_time_body(buf: &mut BytesMut, increments: u64, scale: u8) {
    let len = time_len(scale);
    buf.put_u8(len);
    let le = increments.to_le_bytes();
    buf.put_slice(&le[..len as usize]);
}

/// Write a `DATETIME2(scale)` value (`Some(())` on success). Returns `None`
/// when the text does not parse, so the caller writes NULL instead.
fn write_datetime2(buf: &mut BytesMut, s: &str, scale: u8) -> Option<()> {
    let (date_part, time_part) = split_datetime(s);
    let (y, m, d) = parse_date(date_part)?;
    let increments = match time_part {
        Some(t) => parse_time(t, scale)?,
        None => 0,
    };
    let tlen = time_len(scale);
    buf.put_u8(tlen + 3); // total body length
    let le = increments.to_le_bytes();
    buf.put_slice(&le[..tlen as usize]);
    put_u24_le(buf, days_since_year_one(y, m, d));
    Some(())
}

/// On-wire byte length of a `TIME`/`DATETIME2` time component for a scale.
fn time_len(scale: u8) -> u8 {
    match scale {
        0..=2 => 3,
        3..=4 => 4,
        _ => 5,
    }
}

/// Write the low 3 bytes of `value` little-endian (DATE / DATETIME2 date part).
fn put_u24_le(buf: &mut BytesMut, value: u32) {
    let le = value.to_le_bytes();
    buf.put_slice(&le[..3]);
}

// ── Date / time / guid parsing ───────────────────────────────────────────────

/// Days from `0001-01-01` (= 0) to the given proleptic-Gregorian date.
/// Clamped to a non-negative 24-bit value, as the DATE wire type requires.
fn days_since_year_one(year: i32, month: u32, day: u32) -> u32 {
    // Howard Hinnant's days_from_civil, offset so 0001-01-01 == 0.
    let y = if month <= 2 { year - 1 } else { year };
    let era = (if y >= 0 { y } else { y - 399 }) / 400;
    let yoe = (y - era * 400) as i64; // [0, 399]
    let mp = i64::from(if month > 2 { month - 3 } else { month + 9 });
    let doy = (153 * mp + 2) / 5 + i64::from(day) - 1; // [0, 365]
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy; // [0, 146096]
    let days_from_1970 = i64::from(era) * 146097 + doe - 719468;
    let days = days_from_1970 + 719162; // 0001-01-01 == 0
    days.clamp(0, 0x00FF_FFFF) as u32
}

/// Split a datetime string into its date and optional time parts, on the first
/// `T` or space separator.
fn split_datetime(s: &str) -> (&str, Option<&str>) {
    let s = s.trim();
    if let Some(idx) = s.find(['T', ' ']) {
        (&s[..idx], Some(s[idx + 1..].trim()))
    } else {
        (s, None)
    }
}

/// Parse a `YYYY-MM-DD` date (leading part of a datetime accepted).
fn parse_date(s: &str) -> Option<(i32, u32, u32)> {
    let date = split_datetime(s).0;
    let mut parts = date.split('-');
    let y: i32 = parts.next()?.trim().parse().ok()?;
    let m: u32 = parts.next()?.trim().parse().ok()?;
    let d: u32 = parts.next()?.trim().parse().ok()?;
    if (1..=12).contains(&m) && (1..=31).contains(&d) {
        Some((y, m, d))
    } else {
        None
    }
}

/// Strip a trailing timezone designator (`Z`, or a `+HH:MM` / `-HH:MM` offset)
/// from an ISO8601 time string. The wall-clock time is kept as written, which
/// is the faithful value for a `TIME`/`DATETIME2` column (neither carries a
/// zone); this stops a perfectly valid timestamp from parsing to NULL.
fn strip_tz(t: &str) -> &str {
    let t = t.trim().trim_end_matches(['Z', 'z']);
    match t.rfind(['+', '-']) {
        Some(pos) if pos > 0 => t[..pos].trim_end(),
        _ => t,
    }
}

/// Parse a `HH:MM:SS[.frac]` time (an optional trailing `Z`/offset tolerated)
/// into `10^-scale`-second increments since midnight.
fn parse_time(s: &str, scale: u8) -> Option<u64> {
    let t = strip_tz(s);
    let (hms, frac) = match t.split_once('.') {
        Some((a, b)) => (a, Some(b)),
        None => (t, None),
    };
    let mut parts = hms.split(':');
    let h: u64 = parts.next()?.trim().parse().ok()?;
    let mi: u64 = parts.next()?.trim().parse().ok()?;
    let sec: u64 = parts.next().unwrap_or("0").trim().parse().ok()?;
    if h >= 24 || mi >= 60 || sec >= 60 {
        return None;
    }
    let whole = (h * 3600 + mi * 60 + sec) * 10u64.pow(u32::from(scale));
    let fractional = frac.map_or(0, |f| scale_fraction(f, scale));
    Some(whole + fractional)
}

/// Scale a fractional-second digit string to exactly `scale` digits.
fn scale_fraction(frac: &str, scale: u8) -> u64 {
    let digits: String = frac.chars().take_while(char::is_ascii_digit).collect();
    let scale = scale as usize;
    let mut s: String = digits.chars().take(scale).collect();
    while s.len() < scale {
        s.push('0');
    }
    s.parse().unwrap_or(0)
}

/// Parse a 36-char canonical UUID string into the 16 bytes a TDS
/// UNIQUEIDENTIFIER value carries (the first three groups little-endian, as
/// `tiberius`'s `reorder_bytes` expects).
fn parse_guid(s: &str) -> Option<[u8; 16]> {
    let hex: Vec<u8> = s.chars().filter(|c| *c != '-').map(|c| c as u8).collect();
    if hex.len() != 32 {
        return None;
    }
    let mut big = [0u8; 16];
    for (i, b) in big.iter_mut().enumerate() {
        let hi = hex_val(hex[i * 2])?;
        let lo = hex_val(hex[i * 2 + 1])?;
        *b = (hi << 4) | lo;
    }
    // Reorder the first three groups to little-endian for the wire.
    big.swap(0, 3);
    big.swap(1, 2);
    big.swap(4, 5);
    big.swap(6, 7);
    Some(big)
}

/// Hex digit value, or `None` if `c` is not a hex digit.
fn hex_val(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

/// Write an ENVCHANGE token for BEGIN TRANSACTION.
///
/// Sends a transaction descriptor (8 bytes) as the new value.
pub fn write_envchange_begin_tran(buf: &mut BytesMut, tran_id: u64) {
    let new_val = tran_id.to_le_bytes();
    // type(1) + new_len(1) + new_value(8) + old_len(1)
    let body_len = 1 + 1 + 8 + 1;

    buf.put_u8(TOKEN_ENVCHANGE);
    buf.put_u16_le(body_len as u16);
    buf.put_u8(8); // Type: Begin Transaction
    buf.put_u8(8); // New value length
    buf.put_slice(&new_val);
    buf.put_u8(0); // Old value length (no previous transaction)
}

/// Write an ENVCHANGE token for COMMIT TRANSACTION.
pub fn write_envchange_commit_tran(buf: &mut BytesMut, old_tran_id: u64) {
    let old_val = old_tran_id.to_le_bytes();
    // type(1) + new_len(1) + old_len(1) + old_value(8)
    let body_len = 1 + 1 + 1 + 8;

    buf.put_u8(TOKEN_ENVCHANGE);
    buf.put_u16_le(body_len as u16);
    buf.put_u8(9); // Type: Commit Transaction
    buf.put_u8(0); // New value length (no active transaction)
    buf.put_u8(8); // Old value length
    buf.put_slice(&old_val);
}

/// Write an ENVCHANGE token for ROLLBACK TRANSACTION.
pub fn write_envchange_rollback_tran(buf: &mut BytesMut, old_tran_id: u64) {
    let old_val = old_tran_id.to_le_bytes();
    // type(1) + new_len(1) + old_len(1) + old_value(8)
    let body_len = 1 + 1 + 1 + 8;

    buf.put_u8(TOKEN_ENVCHANGE);
    buf.put_u16_le(body_len as u16);
    buf.put_u8(10); // Type: Rollback Transaction
    buf.put_u8(0); // New value length (no active transaction)
    buf.put_u8(8); // Old value length
    buf.put_slice(&old_val);
}

/// Write a DONE token (end of result set / batch).
pub fn write_done(buf: &mut BytesMut, status: u16, row_count: u64) {
    buf.put_u8(TOKEN_DONE);
    buf.put_u16_le(status);
    buf.put_u16_le(0); // CurCmd
    buf.put_u64_le(row_count); // DoneRowCount (8 bytes in TDS 7.2+)
}

#[cfg(test)]
mod tests {
    use super::*;
    use litewire_backend::Column;

    fn col(name: &str, decltype: Option<&str>) -> Column {
        Column {
            name: name.into(),
            decltype: decltype.map(str::to_string),
        }
    }

    // ── canonical_to_tds mapping ────────────────────────────────────────────

    #[test]
    fn maps_core_faithful_types() {
        let cases: &[(&str, TdsType)] = &[
            (
                "char(36)",
                TdsType::Char {
                    unicode: false,
                    chars: 36,
                },
            ),
            (
                "varchar(255)",
                TdsType::VarChar {
                    unicode: false,
                    chars: Some(255),
                },
            ),
            (
                "nvarchar(100)",
                TdsType::VarChar {
                    unicode: true,
                    chars: Some(100),
                },
            ),
            (
                "decimal(10,2)",
                TdsType::Decimal {
                    precision: 10,
                    scale: 2,
                },
            ),
            ("bit", TdsType::Bit),
            ("datetime2", TdsType::DateTime2 { scale: 7 }),
            ("date", TdsType::Date),
            ("uniqueidentifier", TdsType::Guid),
            ("binary(16)", TdsType::Binary { len: 16 }),
            ("varbinary(max)", TdsType::VarBinary { len: None }),
            (
                "json",
                TdsType::VarChar {
                    unicode: true,
                    chars: None,
                },
            ),
        ];
        for (declared, expected) in cases {
            let resolved = types::resolve(None, declared);
            let got = canonical_to_tds(&resolved.declared, &resolved.canonical);
            assert_eq!(got, *expected, "declared type {declared}");
        }
    }

    #[test]
    fn nvarchar_max_resolves_to_unicode_max() {
        // `nvarchar` with no length (how nvarchar(max) is stored) -> NVARCHAR MAX.
        let resolved = types::resolve(None, "nvarchar");
        assert_eq!(
            canonical_to_tds(&resolved.declared, &resolved.canonical),
            TdsType::VarChar {
                unicode: true,
                chars: None
            }
        );
    }

    #[test]
    fn build_columns_uses_declared_type() {
        let cols = build_columns(
            &[
                col("id", Some("char(36)")),
                col("price", Some("REAL decimal(10,2)")),
            ],
            None,
        );
        assert_eq!(
            cols[0].tds_type,
            TdsType::Char {
                unicode: false,
                chars: 36
            }
        );
        assert_eq!(
            cols[1].tds_type,
            TdsType::Decimal {
                precision: 10,
                scale: 2
            }
        );
    }

    #[test]
    fn build_columns_infers_scalar_int_for_undeclared() {
        // Catalog projections have no declared type; an integer value must come
        // back as a scalar INT, not a string.
        let cols = build_columns(&[col("object_id", None)], Some(&[Value::Integer(5)]));
        assert_eq!(cols[0].tds_type, TdsType::Int { bytes: 8 });
    }

    // ── TYPE_INFO byte layout ───────────────────────────────────────────────

    fn type_info(ty: TdsType) -> Vec<u8> {
        let mut buf = BytesMut::new();
        write_type_info(&mut buf, ty);
        buf.to_vec()
    }

    #[test]
    fn type_info_bytes_are_faithful() {
        assert_eq!(type_info(TdsType::Guid), vec![TYPE_GUID, 16]);
        assert_eq!(type_info(TdsType::Bit), vec![TYPE_BITN, 1]);
        assert_eq!(type_info(TdsType::Int { bytes: 8 }), vec![TYPE_INTN, 8]);
        assert_eq!(type_info(TdsType::Int { bytes: 4 }), vec![TYPE_INTN, 4]);
        assert_eq!(
            type_info(TdsType::Decimal {
                precision: 10,
                scale: 2
            }),
            vec![TYPE_DECIMALN, 9, 10, 2]
        );
        assert_eq!(type_info(TdsType::Date), vec![TYPE_DATEN]);
        assert_eq!(
            type_info(TdsType::DateTime2 { scale: 7 }),
            vec![TYPE_DATETIME2, 7]
        );
        // varchar(255): BIGVARCHAR, len 255 bytes, + 5 collation bytes.
        let vc = type_info(TdsType::VarChar {
            unicode: false,
            chars: Some(255),
        });
        assert_eq!(vc[0], TYPE_BIGVARCHAR);
        assert_eq!(u16::from_le_bytes([vc[1], vc[2]]), 255);
        assert_eq!(vc.len(), 1 + 2 + 5);
        // nvarchar(100): NVARCHAR, len 200 bytes (2 per char).
        let nvc = type_info(TdsType::VarChar {
            unicode: true,
            chars: Some(100),
        });
        assert_eq!(nvc[0], TYPE_NVARCHAR);
        assert_eq!(u16::from_le_bytes([nvc[1], nvc[2]]), 200);
        // nvarchar(max): NVARCHAR, 0xFFFF.
        let nmax = type_info(TdsType::VarChar {
            unicode: true,
            chars: None,
        });
        assert_eq!(nmax[0], TYPE_NVARCHAR);
        assert_eq!(u16::from_le_bytes([nmax[1], nmax[2]]), PLP_MAX);
    }

    // ── value byte layout ───────────────────────────────────────────────────

    fn value_bytes(val: &Value, ty: TdsType) -> Vec<u8> {
        let mut buf = BytesMut::new();
        write_value(&mut buf, val, ty);
        buf.to_vec()
    }

    #[test]
    fn intn_value_is_length_prefixed_le() {
        assert_eq!(
            value_bytes(&Value::Integer(42), TdsType::Int { bytes: 8 }),
            {
                let mut v = vec![8u8];
                v.extend_from_slice(&42i64.to_le_bytes());
                v
            }
        );
        // NULL -> zero length.
        assert_eq!(
            value_bytes(&Value::Null, TdsType::Int { bytes: 8 }),
            vec![0]
        );
    }

    #[test]
    fn bit_value() {
        assert_eq!(value_bytes(&Value::Integer(1), TdsType::Bit), vec![1, 1]);
        assert_eq!(value_bytes(&Value::Integer(0), TdsType::Bit), vec![1, 0]);
        assert_eq!(value_bytes(&Value::Null, TdsType::Bit), vec![0]);
    }

    #[test]
    fn decimal_value_scaled_magnitude() {
        // 12.34 at scale 2 -> magnitude 1234, sign 1, size 9 (8 magnitude bytes).
        let bytes = value_bytes(
            &Value::Float(12.34),
            TdsType::Decimal {
                precision: 10,
                scale: 2,
            },
        );
        assert_eq!(bytes[0], 9); // length incl. sign
        assert_eq!(bytes[1], 1); // positive
        let mag = u64::from_le_bytes(bytes[2..10].try_into().unwrap());
        assert_eq!(mag, 1234);
        // negative sign byte 0.
        let neg = value_bytes(
            &Value::Float(-1.0),
            TdsType::Decimal {
                precision: 10,
                scale: 2,
            },
        );
        assert_eq!(neg[1], 0);
        assert_eq!(u64::from_le_bytes(neg[2..10].try_into().unwrap()), 100);
    }

    #[test]
    fn bigvarchar_value_non_plp() {
        // "Ab" -> u16 length 2 + Latin-1 bytes.
        let bytes = value_bytes(
            &Value::Text("Ab".into()),
            TdsType::VarChar {
                unicode: false,
                chars: Some(255),
            },
        );
        assert_eq!(bytes, vec![2, 0, b'A', b'b']);
    }

    #[test]
    fn nvarchar_max_value_is_plp() {
        let bytes = value_bytes(
            &Value::Text("Hi".into()),
            TdsType::VarChar {
                unicode: true,
                chars: None,
            },
        );
        // u64 total len (4 bytes of UTF-16), then chunk len (4), data, terminator.
        let total = u64::from_le_bytes(bytes[0..8].try_into().unwrap());
        assert_eq!(total, 4);
        let chunk = u32::from_le_bytes(bytes[8..12].try_into().unwrap());
        assert_eq!(chunk, 4);
        assert_eq!(&bytes[12..16], &[b'H', 0, b'i', 0]);
        let term = u32::from_le_bytes(bytes[16..20].try_into().unwrap());
        assert_eq!(term, 0);
        // NULL -> 8-byte all-ones.
        let null = value_bytes(
            &Value::Null,
            TdsType::VarChar {
                unicode: true,
                chars: None,
            },
        );
        assert_eq!(u64::from_le_bytes(null[0..8].try_into().unwrap()), PLP_NULL);
    }

    #[test]
    fn date_value_days_since_year_one() {
        // 0001-01-01 is day 0.
        assert_eq!(days_since_year_one(1, 1, 1), 0);
        // 1970-01-01 is day 719162.
        assert_eq!(days_since_year_one(1970, 1, 1), 719_162);
        // 2000-01-01.
        assert_eq!(days_since_year_one(2000, 1, 1), 730_119);
        let bytes = value_bytes(&Value::Text("2000-01-01".into()), TdsType::Date);
        assert_eq!(bytes[0], 3);
        let mut d = [0u8; 4];
        d[..3].copy_from_slice(&bytes[1..4]);
        assert_eq!(u32::from_le_bytes(d), 730_119);
    }

    #[test]
    fn datetime2_value_layout() {
        // '2000-01-01 12:00:00' at scale 7: 5 time bytes + 3 date bytes, rlen 8.
        let bytes = value_bytes(
            &Value::Text("2000-01-01 12:00:00".into()),
            TdsType::DateTime2 { scale: 7 },
        );
        assert_eq!(bytes[0], 8); // total body length
        let mut t = [0u8; 8];
        t[..5].copy_from_slice(&bytes[1..6]);
        let increments = u64::from_le_bytes(t);
        assert_eq!(increments, 12 * 3600 * 10_000_000);
        let mut d = [0u8; 4];
        d[..3].copy_from_slice(&bytes[6..9]);
        assert_eq!(u32::from_le_bytes(d), 730_119);
    }

    #[test]
    fn time_value_increments() {
        // 01:00:00.5 at scale 7 -> (3600)*1e7 + 5_000_000.
        let incr = parse_time("01:00:00.5", 7).unwrap();
        assert_eq!(incr, 3600 * 10_000_000 + 5_000_000);
        // scale 0 -> whole seconds, 3 bytes.
        let bytes = value_bytes(&Value::Text("00:00:05".into()), TdsType::Time { scale: 0 });
        assert_eq!(bytes[0], 3);
        let mut t = [0u8; 8];
        t[..3].copy_from_slice(&bytes[1..4]);
        assert_eq!(u64::from_le_bytes(t), 5);
    }

    #[test]
    fn guid_value_len_and_reorder() {
        let bytes = value_bytes(
            &Value::Text("00112233-4455-6677-8899-aabbccddeeff".into()),
            TdsType::Guid,
        );
        assert_eq!(bytes[0], 16);
        // First three groups little-endian; last two as-is.
        assert_eq!(
            &bytes[1..17],
            &[
                0x33, 0x22, 0x11, 0x00, // time_low LE
                0x55, 0x44, // time_mid LE
                0x77, 0x66, // time_hi LE
                0x88, 0x99, // clock seq (as-is)
                0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, // node (as-is)
            ]
        );
        assert_eq!(value_bytes(&Value::Null, TdsType::Guid), vec![0]);
    }

    // ── M1: integer width fitting (no silent narrowing; unsigned tinyint) ────

    #[test]
    fn intn_width_fits_value_without_truncation() {
        // tinyint (width 1) is unsigned 0..=255: an in-range value stays 1 byte.
        assert_eq!(fit_int_bytes(200, 1), 1);
        assert_eq!(
            value_bytes(&Value::Integer(200), TdsType::Int { bytes: 1 }),
            vec![1, 200]
        );
        // A negative value cannot be a tinyint byte → widen to signed smallint.
        assert_eq!(fit_int_bytes(-5, 1), 2);
        let neg = value_bytes(&Value::Integer(-5), TdsType::Int { bytes: 1 });
        assert_eq!(neg[0], 2);
        assert_eq!(i16::from_le_bytes([neg[1], neg[2]]), -5);
        // 300 overflows a tinyint byte → widen to 2.
        assert_eq!(fit_int_bytes(300, 1), 2);
        // Overflowing the declared width widens, never wraps.
        assert_eq!(fit_int_bytes(5_000_000_000, 4), 8);
        let big = value_bytes(&Value::Integer(5_000_000_000), TdsType::Int { bytes: 4 });
        assert_eq!(big[0], 8);
        assert_eq!(
            i64::from_le_bytes(big[1..9].try_into().unwrap()),
            5_000_000_000
        );
        // Declared width is never shrunk when the value fits.
        assert_eq!(fit_int_bytes(1, 8), 8);
        assert_eq!(fit_int_bytes(1, 4), 4);
    }

    // ── M3: bounded string/binary length can never desync the stream ─────────

    #[test]
    fn oversized_bounded_value_length_matches_bytes() {
        // A value far longer than the u16 length field: the clamped length
        // prefix must equal the number of value bytes actually written.
        let huge = "A".repeat(50_000); // 100_000 UTF-16 bytes
        let bytes = value_bytes(
            &Value::Text(huge),
            TdsType::VarChar {
                unicode: true,
                chars: Some(4000),
            },
        );
        let declared = u16::from_le_bytes([bytes[0], bytes[1]]) as usize;
        assert_eq!(declared, bytes.len() - 2);
        assert_eq!(declared, CHARBIN_MAX_LEN & !1); // even, clamped
        // Binary clamps the same way.
        let bin = value_bytes(
            &Value::Blob(vec![0xAB; 80_000]),
            TdsType::VarBinary { len: Some(8000) },
        );
        let blen = u16::from_le_bytes([bin[0], bin[1]]) as usize;
        assert_eq!(blen, bin.len() - 2);
        assert_eq!(blen, CHARBIN_MAX_LEN);
    }

    // ── M3: decimal keeps full precision and saturates instead of wrapping ───

    #[test]
    fn decimal_mantissa_parses_exactly() {
        assert_eq!(parse_decimal_mantissa("123.45", 2), Some((true, 12345)));
        assert_eq!(parse_decimal_mantissa("-0.5", 2), Some((false, 50)));
        assert_eq!(parse_decimal_mantissa("42", 0), Some((true, 42)));
        // Half-up rounding on the first dropped digit.
        assert_eq!(parse_decimal_mantissa("1.005", 2), Some((true, 101)));
        assert_eq!(parse_decimal_mantissa("1.004", 2), Some((true, 100)));
        // A 32-digit decimal f64 could never hold, carried exactly.
        assert_eq!(
            parse_decimal_mantissa("123456789012345678901234567890.12", 2),
            Some((true, 12_345_678_901_234_567_890_123_456_789_012))
        );
        assert_eq!(parse_decimal_mantissa("not a number", 2), None);
    }

    #[test]
    fn decimal_text_value_is_exact() {
        // decimal(38,2): a value f64 would round is carried byte-exact.
        let bytes = value_bytes(
            &Value::Text("123456789012345678901234567890.12".into()),
            TdsType::Decimal {
                precision: 38,
                scale: 2,
            },
        );
        assert_eq!(bytes[0], 17); // size incl. sign
        assert_eq!(bytes[1], 1); // positive
        let mag = u128::from_le_bytes(bytes[2..18].try_into().unwrap());
        assert_eq!(mag, 12_345_678_901_234_567_890_123_456_789_012);
    }

    #[test]
    fn decimal_magnitude_saturates_to_field() {
        // precision 9 → 4 magnitude bytes (cap 2^32-1); an overflowing value
        // saturates to the cap rather than wrapping to a small wrong number.
        let mut buf = BytesMut::new();
        write_decimal_parts(&mut buf, 9, true, 10_000_000_000);
        let out = buf.to_vec();
        assert_eq!(out[0], 5); // size incl. sign
        assert_eq!(out[1], 1);
        assert_eq!(u32::from_le_bytes(out[2..6].try_into().unwrap()), u32::MAX);
    }

    // ── M6: ISO8601 timezone designators no longer force NULL ────────────────

    #[test]
    fn temporal_tolerates_timezone_suffix() {
        // 'Z' suffix on a datetime.
        let z = value_bytes(
            &Value::Text("2000-01-01T12:00:00Z".into()),
            TdsType::DateTime2 { scale: 7 },
        );
        assert_ne!(z, vec![0], "Z-suffixed datetime must not be NULL");
        let mut t = [0u8; 8];
        t[..5].copy_from_slice(&z[1..6]);
        assert_eq!(u64::from_le_bytes(t), 12 * 3600 * 10_000_000);
        // Numeric offset: the wall-clock time is kept.
        let off = value_bytes(
            &Value::Text("2000-01-01 12:00:00+05:00".into()),
            TdsType::DateTime2 { scale: 7 },
        );
        let mut t2 = [0u8; 8];
        t2[..5].copy_from_slice(&off[1..6]);
        assert_eq!(u64::from_le_bytes(t2), 12 * 3600 * 10_000_000);
        // TIME with 'Z'.
        let tz = value_bytes(&Value::Text("12:00:00Z".into()), TdsType::Time { scale: 0 });
        assert_eq!(tz[0], 3);
        let mut t3 = [0u8; 8];
        t3[..3].copy_from_slice(&tz[1..4]);
        assert_eq!(u64::from_le_bytes(t3), 43_200);
    }

    // ── M2: non-Unicode strings encode CP1252, not bare Latin-1 ──────────────

    #[test]
    fn cp1252_encodes_windows_1252_printables() {
        assert_eq!(cp1252_byte('€'), Some(0x80));
        assert_eq!(cp1252_byte('\u{2019}'), Some(0x92)); // right single quote
        assert_eq!(cp1252_byte('\u{2014}'), Some(0x97)); // em dash
        assert_eq!(cp1252_byte('é'), Some(0xE9)); // Latin-1 range unchanged
        assert_eq!(cp1252_byte('A'), Some(0x41));
        assert_eq!(cp1252_byte('☃'), None); // outside CP1252 → caller uses '?'
        // The euro sign round-trips to its CP1252 byte, not '?'.
        let bytes = value_bytes(
            &Value::Text("€".into()),
            TdsType::VarChar {
                unicode: false,
                chars: Some(255),
            },
        );
        assert_eq!(bytes, vec![1, 0, 0x80]);
    }

    #[test]
    fn value_to_tds_type_scalars() {
        assert_eq!(
            value_to_tds_type(&Value::Integer(1)),
            TdsType::Int { bytes: 8 }
        );
        assert_eq!(
            value_to_tds_type(&Value::Float(1.0)),
            TdsType::Float { bytes: 8 }
        );
        assert!(matches!(
            value_to_tds_type(&Value::Text("x".into())),
            TdsType::VarChar {
                unicode: true,
                chars: None
            }
        ));
    }
}
