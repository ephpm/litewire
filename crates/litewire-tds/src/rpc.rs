//! Decoding of TDS RPC Request and Transaction Manager Request payloads.
//!
//! Every parameterized statement a .NET / JDBC / tiberius client sends arrives
//! as an RPC (`sp_executesql`, `sp_prepexec`, `sp_execute`, ...). Each RPC
//! parameter is `name | status | TYPE_INFO | value`; this module turns those
//! into [`litewire_backend::Value`]s so the handler can bind them.
//!
//! Everything here is pure (no I/O) so it is unit-testable byte-for-byte.

use litewire_backend::Value;

/// Well-known procedure IDs (MS-TDS 2.2.6.6).
pub mod proc_id {
    pub const SP_EXECUTESQL: u16 = 10;
    pub const SP_PREPARE: u16 = 11;
    pub const SP_EXECUTE: u16 = 12;
    pub const SP_PREPEXEC: u16 = 13;
    pub const SP_UNPREPARE: u16 = 15;
}

/// Which procedure an RPC invokes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RpcProc {
    /// A well-known procedure ID.
    Id(u16),
    /// A procedure referenced by name (e.g. `sp_reset_connection`).
    Name(String),
}

impl RpcProc {
    /// Normalize to a well-known ID when the name is one we implement, so a
    /// client that sends `sp_executesql` by name behaves like one sending ID 10.
    #[must_use]
    pub fn canonical_id(&self) -> Option<u16> {
        match self {
            Self::Id(id) => Some(*id),
            Self::Name(n) => match n.to_ascii_lowercase().as_str() {
                "sp_executesql" => Some(proc_id::SP_EXECUTESQL),
                "sp_prepare" => Some(proc_id::SP_PREPARE),
                "sp_execute" => Some(proc_id::SP_EXECUTE),
                "sp_prepexec" => Some(proc_id::SP_PREPEXEC),
                "sp_unprepare" => Some(proc_id::SP_UNPREPARE),
                _ => None,
            },
        }
    }
}

/// One decoded RPC parameter.
#[derive(Debug, Clone, PartialEq)]
pub struct RpcParam {
    /// Name with the leading `@` stripped (may be empty: positional).
    pub name: String,
    /// `fByRefValue` -- an OUTPUT parameter.
    pub by_ref: bool,
    pub value: Value,
}

/// A decoded RPC request (first call in the batch only).
#[derive(Debug, Clone, PartialEq)]
pub struct RpcCall {
    pub proc: RpcProc,
    pub params: Vec<RpcParam>,
}

/// A decoded Transaction Manager request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TmRequest {
    /// `TM_BEGIN_XACT`.
    Begin,
    /// `TM_COMMIT_XACT`; `begin_new` is the `fBeginXact` chaining flag.
    Commit { begin_new: bool },
    /// `TM_ROLLBACK_XACT`; a non-empty name rolls back to that savepoint.
    Rollback { name: String, begin_new: bool },
    /// `TM_SAVE_XACT` -- create a savepoint.
    Save { name: String },
}

/// Little-endian byte cursor.
struct Cur<'a> {
    d: &'a [u8],
    p: usize,
}

impl<'a> Cur<'a> {
    fn new(d: &'a [u8]) -> Self {
        Self { d, p: 0 }
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        let end = self
            .p
            .checked_add(n)
            .filter(|e| *e <= self.d.len())
            .ok_or_else(|| "unexpected end of RPC payload".to_string())?;
        let s = &self.d[self.p..end];
        self.p = end;
        Ok(s)
    }
    fn u8(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }
    fn u16(&mut self) -> Result<u16, String> {
        let b = self.take(2)?;
        Ok(u16::from_le_bytes([b[0], b[1]]))
    }
    fn u32(&mut self) -> Result<u32, String> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }
    fn u64(&mut self) -> Result<u64, String> {
        let b = self.take(8)?;
        let mut a = [0u8; 8];
        a.copy_from_slice(b);
        Ok(u64::from_le_bytes(a))
    }
    fn at_end(&self) -> bool {
        self.p >= self.d.len()
    }
}

/// Decode UTF-16LE.
#[must_use]
pub fn decode_utf16le(data: &[u8]) -> Option<String> {
    if !data.len().is_multiple_of(2) {
        return None;
    }
    let chars: Vec<u16> = data
        .as_chunks::<2>()
        .0
        .iter()
        .map(|c| u16::from_le_bytes(*c))
        .collect();
    String::from_utf16(&chars).ok()
}

/// Read a `B_VARCHAR` (1-byte char count + UTF-16LE).
fn b_varchar(c: &mut Cur) -> Result<String, String> {
    let n = c.u8()? as usize;
    decode_utf16le(c.take(n * 2)?).ok_or_else(|| "invalid UTF-16 name".to_string())
}

/// Parse an RPC request body (after ALL_HEADERS).
///
/// Only the first RPC of a batch is decoded; the 0x80/0xFF batch separator
/// ends the parameter list.
pub fn parse_rpc_call(payload: &[u8]) -> Result<RpcCall, String> {
    let mut c = Cur::new(payload);
    let name_len = c.u16()?;
    let proc = if name_len == 0xFFFF {
        RpcProc::Id(c.u16()?)
    } else {
        let raw = c.take(name_len as usize * 2)?;
        RpcProc::Name(decode_utf16le(raw).ok_or("invalid procedure name")?)
    };
    let _option_flags = c.u16()?;

    let mut params = Vec::new();
    while !c.at_end() {
        // A leading 0x80 / 0xFF is the batch separator (0xFE is the old
        // no-exec flag); a parameter name length is a char count < 128.
        if c.d[c.p] >= 0x80 {
            break;
        }
        let name = b_varchar(&mut c)?;
        let status = c.u8()?;
        let value = read_typed_value(&mut c)?;
        params.push(RpcParam {
            name: name.trim_start_matches('@').to_string(),
            by_ref: status & 0x01 != 0,
            value,
        });
    }
    Ok(RpcCall { proc, params })
}

/// Parse a Transaction Manager request body (after ALL_HEADERS).
pub fn parse_tm_request(payload: &[u8]) -> Result<TmRequest, String> {
    let mut c = Cur::new(payload);
    let kind = c.u16()?;
    match kind {
        // TM_BEGIN_XACT: isolation level + name; both irrelevant to SQLite.
        5 => Ok(TmRequest::Begin),
        // TM_COMMIT_XACT / TM_ROLLBACK_XACT: name, flags[, new isolation, new name].
        7 | 8 => {
            let name = b_varchar(&mut c).unwrap_or_default();
            let begin_new = c.u8().is_ok_and(|f| f & 0x01 != 0);
            if kind == 7 {
                Ok(TmRequest::Commit { begin_new })
            } else {
                Ok(TmRequest::Rollback { name, begin_new })
            }
        }
        // TM_SAVE_XACT: savepoint name.
        9 => Ok(TmRequest::Save {
            name: b_varchar(&mut c)?,
        }),
        other => Err(format!("unsupported transaction manager request {other}")),
    }
}

/// Split a `sp_executesql` `@params` declaration (`@p0 int, @p1 nvarchar(50)`)
/// into normalized parameter names (no `@`), in order.
#[must_use]
pub fn parse_param_decl_names(decl: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut depth = 0i32;
    let mut cur = String::new();
    let mut flush = |cur: &mut String| {
        if let Some(tok) = cur.split_whitespace().next() {
            out.push(tok.trim_start_matches('@').to_string());
        }
        cur.clear();
    };
    for ch in decl.chars() {
        match ch {
            '(' => {
                depth += 1;
                cur.push(ch);
            }
            ')' => {
                depth -= 1;
                cur.push(ch);
            }
            ',' if depth == 0 => flush(&mut cur),
            _ => cur.push(ch),
        }
    }
    flush(&mut cur);
    out
}

/// The distinct `@name` parameters in `sql`, in first-appearance order -- the
/// order SQLite numbers named parameters, and so the order values must be
/// bound positionally. Skips string/identifier literals, comments and `@@`
/// system variables. Names keep their `@` and original spelling.
#[must_use]
pub fn named_param_order(sql: &str) -> Vec<String> {
    let b = sql.as_bytes();
    let mut out: Vec<String> = Vec::new();
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            q @ (b'\'' | b'"') => {
                i += 1;
                while i < b.len() && b[i] != q {
                    i += 1;
                }
                i += 1; // a doubled quote simply re-enters on the next pass
            }
            b'[' => {
                while i < b.len() && b[i] != b']' {
                    i += 1;
                }
                i += 1;
            }
            b'-' if b.get(i + 1) == Some(&b'-') => {
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if b.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i + 1 < b.len() && !(b[i] == b'*' && b[i + 1] == b'/') {
                    i += 1;
                }
                i += 2;
            }
            b'@' => {
                let start = i;
                i += 1;
                if b.get(i) == Some(&b'@') {
                    // `@@rowcount` etc.: not a bind parameter.
                    i += 1;
                    while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                        i += 1;
                    }
                    continue;
                }
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_' || b[i] == b'$')
                {
                    i += 1;
                }
                if i > start + 1 {
                    let name = &sql[start..i];
                    if !out.iter().any(|n| n == name) {
                        out.push(name.to_string());
                    }
                }
            }
            _ => i += 1,
        }
    }
    out
}

// ── typed values ───────────────────────────────────────────────────────────

/// Read `TYPE_INFO` + value for one parameter.
fn read_typed_value(c: &mut Cur) -> Result<Value, String> {
    let ty = c.u8()?;
    match ty {
        0x1F => Ok(Value::Null),
        // Fixed-length types: no length prefix.
        0x30 => Ok(Value::Integer(i64::from(c.u8()?))),
        0x32 => Ok(Value::Integer(i64::from(c.u8()? & 1))),
        0x34 => Ok(Value::Integer(i64::from(c.u16()? as i16))),
        0x38 => Ok(Value::Integer(i64::from(c.u32()? as i32))),
        0x7F => Ok(Value::Integer(c.u64()? as i64)),
        0x3B => Ok(Value::Float(f64::from(f32::from_bits(c.u32()?)))),
        0x3E => Ok(Value::Float(f64::from_bits(c.u64()?))),
        0x7A => Ok(Value::Float(f64::from(c.u32()? as i32) / 10_000.0)),
        0x3C => {
            let hi = i64::from(c.u32()? as i32);
            let lo = i64::from(c.u32()?);
            Ok(Value::Float(((hi << 32) | lo) as f64 / 10_000.0))
        }
        0x3D => fmt_datetime(c.take(8)?),
        0x3A => fmt_smalldatetime(c.take(4)?),
        // Nullable fixed-width families: maxlen, then per-value length.
        0x26 | 0x68 | 0x6D | 0x6E | 0x6F => {
            let _max = c.u8()?;
            let len = c.u8()? as usize;
            if len == 0 {
                return Ok(Value::Null);
            }
            let b = c.take(len)?;
            match (ty, len) {
                (0x26, 1) => Ok(Value::Integer(i64::from(b[0]))),
                (0x26, 2) => Ok(Value::Integer(i64::from(i16::from_le_bytes([b[0], b[1]])))),
                (0x26, 4) => Ok(Value::Integer(i64::from(i32::from_le_bytes([
                    b[0], b[1], b[2], b[3],
                ])))),
                (0x26, 8) => Ok(Value::Integer(i64::from_le_bytes(arr8(b)))),
                (0x68, 1) => Ok(Value::Integer(i64::from(b[0] & 1))),
                (0x6D, 4) => Ok(Value::Float(f64::from(f32::from_le_bytes([
                    b[0], b[1], b[2], b[3],
                ])))),
                (0x6D, 8) => Ok(Value::Float(f64::from_le_bytes(arr8(b)))),
                (0x6E, 4) => Ok(Value::Float(
                    f64::from(i32::from_le_bytes([b[0], b[1], b[2], b[3]])) / 10_000.0,
                )),
                (0x6E, 8) => {
                    let hi = i64::from(i32::from_le_bytes([b[0], b[1], b[2], b[3]]));
                    let lo = i64::from(u32::from_le_bytes([b[4], b[5], b[6], b[7]]));
                    Ok(Value::Float(((hi << 32) | lo) as f64 / 10_000.0))
                }
                (0x6F, 8) => fmt_datetime(b),
                (0x6F, 4) => fmt_smalldatetime(b),
                _ => Err(format!("bad length {len} for TDS type 0x{ty:02X}")),
            }
        }
        0x24 => {
            let _max = c.u8()?;
            let len = c.u8()? as usize;
            if len == 0 {
                return Ok(Value::Null);
            }
            let b = c.take(len)?;
            if len != 16 {
                return Err("bad uniqueidentifier length".into());
            }
            Ok(Value::Text(fmt_guid(b)))
        }
        0x6A | 0x6C => {
            let _max = c.u8()?;
            let _precision = c.u8()?;
            let scale = c.u8()?;
            let len = c.u8()? as usize;
            if len == 0 {
                return Ok(Value::Null);
            }
            let b = c.take(len)?;
            if !(2..=17).contains(&len) {
                return Err("bad decimal length".into());
            }
            let positive = b[0] != 0;
            let mut mag = 0u128;
            for (i, byte) in b[1..].iter().enumerate() {
                mag |= u128::from(*byte) << (8 * i);
            }
            Ok(decimal_value(positive, mag, scale))
        }
        // Date/time family.
        0x28 => {
            let len = c.u8()? as usize;
            if len == 0 {
                return Ok(Value::Null);
            }
            let b = c.take(len)?;
            if len != 3 {
                return Err("bad date length".into());
            }
            let (y, m, d) = civil_from_days(i64::from(date3(b)));
            Ok(Value::Text(format!("{y:04}-{m:02}-{d:02}")))
        }
        0x29..=0x2B => {
            let scale = c.u8()?;
            if scale > 7 {
                return Err("bad time scale".into());
            }
            let len = c.u8()? as usize;
            if len == 0 {
                return Ok(Value::Null);
            }
            let b = c.take(len)?;
            let tlen = time_len(scale);
            let need = match ty {
                0x29 => tlen,
                0x2A => tlen + 3,
                _ => tlen + 5,
            };
            if len != need {
                return Err("bad date/time length".into());
            }
            let mut ticks = 0u64;
            for (i, byte) in b[..tlen].iter().enumerate() {
                ticks |= u64::from(*byte) << (8 * i);
            }
            let per_sec = 10u64.pow(u32::from(scale));
            let secs = (ticks / per_sec) as i64;
            let frac = ticks % per_sec;
            let frac_s = if scale == 0 {
                String::new()
            } else {
                format!(".{:0width$}", frac, width = scale as usize)
            };
            if ty == 0x29 {
                let (h, mi, s) = (secs / 3600, secs / 60 % 60, secs % 60);
                return Ok(Value::Text(format!("{h:02}:{mi:02}:{s:02}{frac_s}")));
            }
            let mut total = i64::from(date3(&b[tlen..tlen + 3])) * 86_400 + secs;
            let mut suffix = String::new();
            if ty == 0x2B {
                let off = i64::from(i16::from_le_bytes([b[tlen + 3], b[tlen + 4]]));
                total += off * 60;
                let sign = if off < 0 { '-' } else { '+' };
                suffix = format!("{sign}{:02}:{:02}", off.abs() / 60, off.abs() % 60);
            }
            let (y, mo, d) = civil_from_days(total.div_euclid(86_400));
            let rem = total.rem_euclid(86_400);
            Ok(Value::Text(format!(
                "{y:04}-{mo:02}-{d:02} {:02}:{:02}:{:02}{frac_s}{suffix}",
                rem / 3600,
                rem / 60 % 60,
                rem % 60
            )))
        }
        // Character / binary.
        0xE7 | 0xEF | 0xA7 | 0xAF | 0xA5 | 0xAD => {
            let max = c.u16()?;
            if matches!(ty, 0xE7 | 0xEF | 0xA7 | 0xAF) {
                c.take(5)?; // collation
            }
            let bytes = if max == 0xFFFF {
                read_plp(c)?
            } else {
                let len = c.u16()?;
                if len == 0xFFFF {
                    None
                } else {
                    Some(c.take(len as usize)?.to_vec())
                }
            };
            let Some(bytes) = bytes else {
                return Ok(Value::Null);
            };
            match ty {
                0xE7 | 0xEF => decode_utf16le(&bytes)
                    .map(Value::Text)
                    .ok_or_else(|| "invalid UTF-16 string parameter".to_string()),
                // Single-byte code page: UTF-8 when valid, else Latin-1.
                0xA7 | 0xAF => Ok(Value::Text(String::from_utf8(bytes).unwrap_or_else(|e| {
                    e.into_bytes().iter().map(|b| char::from(*b)).collect()
                }))),
                _ => Ok(Value::Blob(bytes)),
            }
        }
        // XML: schema-present flag, then a PLP UTF-16 document.
        0xF1 => {
            if c.u8()? != 0 {
                return Err("XML parameters with a schema collection are not supported".into());
            }
            match read_plp(c)? {
                None => Ok(Value::Null),
                Some(b) => decode_utf16le(&b)
                    .map(Value::Text)
                    .ok_or_else(|| "invalid UTF-16 XML parameter".to_string()),
            }
        }
        other => Err(format!("unsupported parameter type 0x{other:02X}")),
    }
}

/// Read a PLP (partially length-prefixed) value. `None` = SQL NULL.
fn read_plp(c: &mut Cur) -> Result<Option<Vec<u8>>, String> {
    let total = c.u64()?;
    if total == u64::MAX {
        return Ok(None);
    }
    let mut out = Vec::new();
    loop {
        let chunk = c.u32()? as usize;
        if chunk == 0 {
            break;
        }
        out.extend_from_slice(c.take(chunk)?);
    }
    Ok(Some(out))
}

fn arr8(b: &[u8]) -> [u8; 8] {
    let mut a = [0u8; 8];
    a.copy_from_slice(&b[..8]);
    a
}

fn time_len(scale: u8) -> usize {
    match scale {
        0..=2 => 3,
        3..=4 => 4,
        _ => 5,
    }
}

/// Days since 0001-01-01 (3-byte LE) -> days since 1970-01-01.
fn date3(b: &[u8]) -> i32 {
    let d = i32::from(b[0]) | i32::from(b[1]) << 8 | i32::from(b[2]) << 16;
    d - 719_162
}

/// Days since 1970-01-01 -> (year, month, day). Hinnant's `civil_from_days`.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// `datetime`: i32 days since 1900-01-01 + u32 1/300-second ticks.
fn fmt_datetime(b: &[u8]) -> Result<Value, String> {
    if b.len() != 8 {
        return Err("bad datetime length".into());
    }
    let days = i64::from(i32::from_le_bytes([b[0], b[1], b[2], b[3]]));
    let ticks = i64::from(u32::from_le_bytes([b[4], b[5], b[6], b[7]]));
    let ms = (ticks * 1000 + 150) / 300;
    Ok(Value::Text(fmt_1900(days, ms / 1000, Some(ms % 1000))))
}

/// `smalldatetime`: u16 days since 1900-01-01 + u16 minutes.
fn fmt_smalldatetime(b: &[u8]) -> Result<Value, String> {
    if b.len() != 4 {
        return Err("bad smalldatetime length".into());
    }
    let days = i64::from(u16::from_le_bytes([b[0], b[1]]));
    let mins = i64::from(u16::from_le_bytes([b[2], b[3]]));
    Ok(Value::Text(fmt_1900(days, mins * 60, None)))
}

fn fmt_1900(days: i64, secs: i64, millis: Option<i64>) -> String {
    // 1900-01-01 is 25_567 days before the Unix epoch.
    let (y, m, d) = civil_from_days(days - 25_567);
    let mut s = format!(
        "{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}",
        secs / 3600,
        secs / 60 % 60,
        secs % 60
    );
    if let Some(ms) = millis {
        s.push_str(&format!(".{ms:03}"));
    }
    s
}

/// uniqueidentifier wire bytes (mixed-endian) -> lowercase canonical text.
fn fmt_guid(b: &[u8]) -> String {
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        b[3],
        b[2],
        b[1],
        b[0],
        b[5],
        b[4],
        b[7],
        b[6],
        b[8],
        b[9],
        b[10],
        b[11],
        b[12],
        b[13],
        b[14],
        b[15]
    )
}

/// Decimal magnitude/scale -> `Integer` when exact scale 0, else `Float`.
fn decimal_value(positive: bool, mag: u128, scale: u8) -> Value {
    if scale == 0
        && let Ok(v) = i64::try_from(mag)
    {
        return Value::Integer(if positive { v } else { -v });
    }
    let f = mag as f64 / 10f64.powi(i32::from(scale));
    Value::Float(if positive { f } else { -f })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn u16le(s: &str) -> Vec<u8> {
        s.encode_utf16().flat_map(u16::to_le_bytes).collect()
    }

    /// Encode `name | status | NVARCHAR(4000) value`.
    fn nvarchar_param(name: &str, val: &str) -> Vec<u8> {
        let mut v = vec![name.encode_utf16().count() as u8];
        v.extend(u16le(name));
        v.push(0);
        v.push(0xE7);
        v.extend(8000u16.to_le_bytes());
        v.extend([0x09, 0x04, 0xD0, 0x00, 0x34]);
        let data = u16le(val);
        v.extend((data.len() as u16).to_le_bytes());
        v.extend(data);
        v
    }

    fn intn_param(name: &str, val: Option<i32>) -> Vec<u8> {
        let mut v = vec![name.encode_utf16().count() as u8];
        v.extend(u16le(name));
        v.push(0);
        v.extend([0x26, 4]);
        match val {
            Some(i) => {
                v.push(4);
                v.extend(i.to_le_bytes());
            }
            None => v.push(0),
        }
        v
    }

    fn rpc_header(id: u16) -> Vec<u8> {
        let mut v = vec![0xFF, 0xFF];
        v.extend(id.to_le_bytes());
        v.extend([0, 0]);
        v
    }

    #[test]
    fn parses_executesql_with_named_params() {
        let mut p = rpc_header(10);
        p.extend(nvarchar_param("", "SELECT @p0"));
        p.extend(nvarchar_param("", "@p0 int"));
        p.extend(intn_param("@p0", Some(42)));
        let call = parse_rpc_call(&p).unwrap();
        assert_eq!(call.proc, RpcProc::Id(10));
        assert_eq!(call.params.len(), 3);
        assert_eq!(call.params[0].value, Value::Text("SELECT @p0".into()));
        assert_eq!(call.params[2].name, "p0");
        assert_eq!(call.params[2].value, Value::Integer(42));
    }

    #[test]
    fn null_intn_and_batch_separator() {
        let mut p = rpc_header(10);
        p.extend(intn_param("@a", None));
        p.push(0x80); // batch separator, then a second call we ignore
        p.extend([0xFF, 0xFF, 10, 0, 0, 0]);
        let call = parse_rpc_call(&p).unwrap();
        assert_eq!(call.params.len(), 1);
        assert_eq!(call.params[0].value, Value::Null);
    }

    #[test]
    fn named_proc() {
        let mut p = ("sp_reset_connection".len() as u16).to_le_bytes().to_vec();
        p.extend(u16le("sp_reset_connection"));
        p.extend([0, 0]);
        let call = parse_rpc_call(&p).unwrap();
        assert_eq!(call.proc, RpcProc::Name("sp_reset_connection".into()));
        assert_eq!(call.proc.canonical_id(), None);
        assert_eq!(
            RpcProc::Name("SP_ExecuteSql".into()).canonical_id(),
            Some(10)
        );
    }

    #[test]
    fn plp_nvarchar() {
        let mut p = rpc_header(10);
        p.push(0); // no name
        p.push(0);
        p.push(0xE7);
        p.extend(0xFFFFu16.to_le_bytes());
        p.extend([0x09, 0x04, 0xD0, 0x00, 0x34]);
        let data = u16le("hello world");
        p.extend((data.len() as u64).to_le_bytes());
        p.extend(5u32.to_le_bytes());
        p.extend(&data[..5]);
        p.extend(((data.len() - 5) as u32).to_le_bytes());
        p.extend(&data[5..]);
        p.extend(0u32.to_le_bytes());
        let call = parse_rpc_call(&p).unwrap();
        assert_eq!(call.params[0].value, Value::Text("hello world".into()));
    }

    #[test]
    fn plp_null() {
        let mut p = rpc_header(10);
        p.extend([0, 0, 0xE7]);
        p.extend(0xFFFFu16.to_le_bytes());
        p.extend([0; 5]);
        p.extend(u64::MAX.to_le_bytes());
        assert_eq!(parse_rpc_call(&p).unwrap().params[0].value, Value::Null);
    }

    #[test]
    fn misc_types() {
        let one = |ty: &[u8]| {
            let mut p = rpc_header(10);
            p.extend([0, 0]);
            p.extend(ty);
            parse_rpc_call(&p).unwrap().params.remove(0).value
        };
        // bigint fixed
        let mut b = vec![0x7F];
        b.extend((-5i64).to_le_bytes());
        assert_eq!(one(&b), Value::Integer(-5));
        // BITN true
        assert_eq!(one(&[0x68, 1, 1, 1]), Value::Integer(1));
        // FLTN 8
        let mut b = vec![0x6D, 8, 8];
        b.extend(1.5f64.to_le_bytes());
        assert_eq!(one(&b), Value::Float(1.5));
        // numeric(10,2) = -12.50 => 1250 scale 2, negative
        let mut b = vec![0x6C, 9, 10, 2, 5, 0];
        b.extend(1250u32.to_le_bytes());
        assert_eq!(one(&b), Value::Float(-12.5));
        // date 2024-03-01 = days since 0001-01-01
        let days = 738_945u32; // 2024-03-01
        let mut b = vec![0x28, 3];
        b.extend(&days.to_le_bytes()[..3]);
        assert_eq!(one(&b), Value::Text("2024-03-01".into()));
        // guid
        let mut b = vec![0x24, 16, 16];
        b.extend([
            0x33, 0x22, 0x11, 0x00, 0x55, 0x44, 0x77, 0x66, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
            0xee, 0xff,
        ]);
        assert_eq!(
            one(&b),
            Value::Text("00112233-4455-6677-8899-aabbccddeeff".into())
        );
        // varbinary
        assert_eq!(
            one(&[0xA5, 10, 0, 3, 0, 1, 2, 3]),
            Value::Blob(vec![1, 2, 3])
        );
        // datetime2(3) 2024-03-01 01:02:03.456
        let secs = 3600 + 120 + 3;
        let ticks = (secs * 1000 + 456) as u32;
        let mut b = vec![0x2A, 3, 7];
        b.extend(ticks.to_le_bytes());
        b.extend(&days.to_le_bytes()[..3]);
        assert_eq!(one(&b), Value::Text("2024-03-01 01:02:03.456".into()));
    }

    #[test]
    fn unsupported_type_is_an_error() {
        let mut p = rpc_header(10);
        p.extend([0, 0, 0x62]);
        assert!(parse_rpc_call(&p).is_err());
    }

    #[test]
    fn truncated_payload_is_an_error() {
        let mut p = rpc_header(10);
        p.extend(nvarchar_param("", "SELECT 1"));
        p.truncate(p.len() - 3);
        assert!(parse_rpc_call(&p).is_err());
    }

    #[test]
    fn named_param_order_first_appearance() {
        assert_eq!(
            named_param_order("SELECT * FROM t WHERE b = @p1 AND a = @p0 AND c = @p1"),
            vec!["@p1", "@p0"]
        );
    }

    #[test]
    fn named_param_order_skips_literals_comments_sysvars() {
        let sql = "SELECT '@no', \"@nor\", [@nob], @@rowcount, @yes -- @c\n, /* @d */ @yes2";
        assert_eq!(named_param_order(sql), vec!["@yes", "@yes2"]);
    }

    #[test]
    fn param_decl_names() {
        assert_eq!(
            parse_param_decl_names("@p0 int, @p1 nvarchar(50), @p2 decimal(10,2)"),
            vec!["p0", "p1", "p2"]
        );
        assert!(parse_param_decl_names("").is_empty());
    }

    #[test]
    fn tm_requests() {
        // begin: type 5, isolation 0, empty name
        assert_eq!(parse_tm_request(&[5, 0, 0, 0]).unwrap(), TmRequest::Begin);
        // commit, no name, no chain
        assert_eq!(
            parse_tm_request(&[7, 0, 0, 0]).unwrap(),
            TmRequest::Commit { begin_new: false }
        );
        // rollback chained
        assert_eq!(
            parse_tm_request(&[8, 0, 0, 1, 0, 0]).unwrap(),
            TmRequest::Rollback {
                name: String::new(),
                begin_new: true
            }
        );
        // save "sp1"
        let mut p = vec![9, 0, 3];
        p.extend(u16le("sp1"));
        assert_eq!(
            parse_tm_request(&p).unwrap(),
            TmRequest::Save { name: "sp1".into() }
        );
        assert!(parse_tm_request(&[0, 0]).is_err());
    }
}
