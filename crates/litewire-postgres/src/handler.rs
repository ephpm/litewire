//! PostgreSQL wire protocol handler.
//!
//! Implements `SimpleQueryHandler` and `ExtendedQueryHandler` from the `pgwire`
//! crate, translating incoming PostgreSQL SQL to SQLite via `litewire-translate`
//! and executing against the backend.

use std::error::Error;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::{BufMut, BytesMut};
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, TimeZone, Utc};
use futures::stream;
use pgwire::api::portal::{Format, Portal};
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use pgwire::api::results::{
    DataRowEncoder, DescribePortalResponse, DescribeStatementResponse, FieldFormat, FieldInfo,
    QueryResponse, Response, Tag,
};
use pgwire::api::stmt::{NoopQueryParser, StoredStatement};
use pgwire::api::{ClientInfo, Type};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::data::DataRow;
use pgwire::types::ToSqlText;
use postgres_types::{IsNull, ToSql, to_sql_checked};
use rust_decimal::Decimal;
use tracing::{debug, warn};

use litewire_backend::{BackendError, SharedBackend, Value};
use litewire_session::{Session, SessionError};
use litewire_translate::{self, Dialect, StatementKind, TranslateCache, TranslateResult, classify};

use crate::error_map;
use crate::types::{InferMode, pg_type_for_decltype};

/// Handler for a single PostgreSQL client connection.
///
/// Owns a per-session [`Session`] (over one `BackendConn`) so `BEGIN`/`COMMIT`/
/// `ROLLBACK` are isolated from other pgwire clients and the type-fidelity
/// overlay is bootstrapped on the connection. The pgwire handler traits are
/// `&self`, while [`Session`]'s overlay/state path is `&mut self`, so the
/// session lives behind a `Mutex`; one client issues one statement at a time,
/// so the lock is never contended.
///
/// Wire-specific execution (result-set field inference, PostgreSQL SQLSTATE
/// mapping via [`crate::error_map`]) still runs against the session's
/// [`Session::conn`] escape hatch rather than [`Session::run_translated`],
/// whose error mapping is MySQL-shaped. Migrating the execution itself onto the
/// session (for `SET`/`SHOW` GUC handling and transaction-state tracking)
/// depends on per-dialect error mapping and is tracked as PostgreSQL
/// translation-layer work.
pub struct PostgresHandler {
    session: tokio::sync::Mutex<Session>,
    query_parser: Arc<NoopQueryParser>,
    translate_cache: Arc<TranslateCache>,
    /// Log the inbound statement with the parser error on a translation
    /// failure. Off by default (see [`crate::PostgresFrontendConfig`]).
    log_failed_sql: bool,
    /// Conservative vs. semantic wire type inference (see [`crate::types`]).
    infer_mode: InferMode,
}

impl PostgresHandler {
    /// Open a fresh backend session for this pgwire client.
    ///
    /// # Errors
    ///
    /// Returns the backend's error if the underlying session cannot be
    /// opened.
    pub async fn new(
        backend: SharedBackend,
        translate_cache: Arc<TranslateCache>,
        log_failed_sql: bool,
        infer_mode: InferMode,
    ) -> Result<Self, BackendError> {
        let conn = backend.connect().await?;
        let session = Session::with_cache(conn, Dialect::PostgreSQL, translate_cache.clone());
        Ok(Self {
            session: tokio::sync::Mutex::new(session),
            query_parser: Arc::new(NoopQueryParser::new()),
            translate_cache,
            log_failed_sql,
            infer_mode,
        })
    }

    /// The faithful PostgreSQL type OID for a result column: the canonical
    /// declared type when the backend reports one, else `fallback` (used for
    /// expression columns, which carry no declared type).
    fn field_type(&self, decltype: Option<&str>, fallback: impl FnOnce() -> Type) -> Type {
        pg_type_for_decltype(decltype, self.infer_mode).map_or_else(fallback, |c| c.pg_type)
    }

    /// Translate SQL from PostgreSQL dialect to SQLite and classify it.
    fn translate_sql(&self, query: &str) -> Result<(String, StatementKind), String> {
        let translated =
            litewire_translate::translate_cached(&self.translate_cache, query, Dialect::PostgreSQL)
                .map_err(|e| e.to_string())?;

        let Some(result) = translated.first() else {
            return Ok((String::new(), StatementKind::Other));
        };

        match result {
            TranslateResult::Noop => Ok((String::new(), StatementKind::Other)),
            TranslateResult::Metadata(meta) => {
                let sql = meta.to_sqlite_sql();
                Ok((sql, StatementKind::Query))
            }
            // Only the MySQL dialect produces table rebuilds.
            TranslateResult::RebuildTable(_) => Err("table rebuilds are MySQL-only".to_string()),
            TranslateResult::Sql(sql) => {
                let kind = classify(sql);
                Ok((sql.clone(), kind))
            }
        }
    }

    /// Execute a query and return a pgwire `Response`.
    async fn exec_query<'a>(
        &self,
        sql: &str,
        params: &[Value],
        format: &Format,
    ) -> PgWireResult<Response<'a>> {
        let kind = classify(sql);
        match kind {
            StatementKind::Query => self.do_select(sql, params, format).await,
            _ => self.do_mutation(sql, params, &kind).await,
        }
    }

    /// Execute a SELECT and build a query response with rows.
    async fn do_select<'a>(
        &self,
        sql: &str,
        params: &[Value],
        format: &Format,
    ) -> PgWireResult<Response<'a>> {
        let rs = {
            let mut session = self.session.lock().await;
            // Create the overlay tables only when this read actually joins them
            // (a catalog view); an ordinary SELECT never writes to the backend
            // here. See [`litewire_translate::overlay::references_overlay`].
            if litewire_translate::overlay::references_overlay(sql) {
                session.ensure_overlay().await.map_err(pg_session_error)?;
            }
            session
                .conn
                .query(sql, params)
                .await
                .map_err(|e| pg_backend_error(&e))?
        };

        // Build field info, inferring types from declared type first,
        // then falling back to the first row's actual values for expressions
        // without a declared type (e.g. `SELECT 1 + 2`).
        let fields: Vec<FieldInfo> = rs
            .columns
            .iter()
            .enumerate()
            .map(|(idx, col)| {
                let pg_type = self.field_type(col.decltype.as_deref(), || {
                    // Expression column: infer from the first row's value.
                    rs.rows
                        .first()
                        .and_then(|row| row.get(idx))
                        .map(value_to_pg_type)
                        .unwrap_or(Type::TEXT)
                });
                FieldInfo::new(
                    col.name.clone(),
                    None,
                    None,
                    pg_type,
                    format.format_for(idx),
                )
            })
            .collect();

        let schema = Arc::new(fields);
        let mut rows: Vec<PgWireResult<DataRow>> = Vec::with_capacity(rs.rows.len());

        for row in &rs.rows {
            let mut encoder = DataRowEncoder::new(schema.clone());
            for (idx, val) in row.iter().enumerate() {
                encode_value(&mut encoder, val, &schema[idx])?;
            }
            rows.push(encoder.finish());
        }

        Ok(Response::Query(QueryResponse::new(
            schema,
            stream::iter(rows),
        )))
    }

    /// Execute a mutation (INSERT/UPDATE/DELETE/DDL) and return an execution response.
    async fn do_mutation<'a>(
        &self,
        sql: &str,
        params: &[Value],
        kind: &StatementKind,
    ) -> PgWireResult<Response<'a>> {
        // Transaction commands need special Response variants, handle before
        // the generic execute path to avoid double-execution.
        if *kind == StatementKind::Transaction {
            let upper = sql.trim().to_ascii_uppercase();
            {
                let mut session = self.session.lock().await;
                session
                    .conn
                    .execute(sql, params)
                    .await
                    .map_err(|e| pg_backend_error(&e))?;
                // Keep the session's own transaction flag in step with the
                // statement it just ran (only after the backend accepted it).
                if upper.starts_with("BEGIN") || upper.starts_with("START") {
                    session.in_transaction = true;
                } else if upper.starts_with("COMMIT") || upper.starts_with("ROLLBACK") {
                    session.in_transaction = false;
                }
            }

            if upper.starts_with("BEGIN") || upper.starts_with("START") {
                return Ok(Response::TransactionStart(Tag::new("BEGIN")));
            }
            if upper.starts_with("COMMIT") {
                return Ok(Response::TransactionEnd(Tag::new("COMMIT")));
            }
            if upper.starts_with("ROLLBACK") {
                return Ok(Response::TransactionEnd(Tag::new("ROLLBACK")));
            }
            return Ok(Response::Execution(Tag::new("OK")));
        }

        let result = {
            let session = self.session.lock().await;
            session
                .conn
                .execute(sql, params)
                .await
                .map_err(|e| pg_backend_error(&e))?
        };

        let tag_name = match kind {
            StatementKind::Mutation => {
                let upper = sql.trim().to_ascii_uppercase();
                if upper.starts_with("INSERT") {
                    "INSERT"
                } else if upper.starts_with("UPDATE") {
                    "UPDATE"
                } else if upper.starts_with("DELETE") {
                    "DELETE"
                } else {
                    "OK"
                }
            }
            StatementKind::Ddl => {
                let upper = sql.trim().to_ascii_uppercase();
                if upper.starts_with("CREATE") {
                    "CREATE"
                } else if upper.starts_with("DROP") {
                    "DROP"
                } else if upper.starts_with("ALTER") {
                    "ALTER"
                } else {
                    "OK"
                }
            }
            _ => "OK",
        };

        let mut tag = Tag::new(tag_name);
        if *kind == StatementKind::Mutation {
            tag = tag.with_rows(result.affected_rows as usize);
        }

        Ok(Response::Execution(tag))
    }

    /// Build column metadata for a query.
    ///
    /// Fast path: call the backend's `describe_columns`, which on rusqlite
    /// reads column types off the prepared statement without executing.
    /// If any column comes back without a declared type (typical for
    /// expression columns like `SELECT 1 + 2`), fall back to a `LIMIT 1`
    /// probe so we can infer from an actual value.
    async fn probe_columns(&self, sql: &str, format: &Format) -> PgWireResult<Vec<FieldInfo>> {
        let needs_overlay = litewire_translate::overlay::references_overlay(sql);
        let cols = {
            let mut session = self.session.lock().await;
            if needs_overlay && session.ensure_overlay().await.is_err() {
                return Ok(vec![]);
            }
            match session.conn.describe_columns(sql).await {
                Ok(c) => c,
                Err(_) => return Ok(vec![]),
            }
        };

        let has_untyped = cols.iter().any(|c| c.decltype.is_none());
        if !has_untyped {
            return Ok(cols
                .iter()
                .enumerate()
                .map(|(idx, col)| {
                    FieldInfo::new(
                        col.name.clone(),
                        None,
                        None,
                        self.field_type(col.decltype.as_deref(), || Type::TEXT),
                        format.format_for(idx),
                    )
                })
                .collect());
        }

        // At least one expression column; probe for a real row to infer.
        let probe = format!("{sql} LIMIT 1");
        let probe_result = {
            let mut session = self.session.lock().await;
            if needs_overlay && session.ensure_overlay().await.is_err() {
                return Ok(vec![]);
            }
            session.conn.query(&probe, &[]).await
        };
        match probe_result {
            Ok(rs) => Ok(rs
                .columns
                .iter()
                .enumerate()
                .map(|(idx, col)| {
                    let pg_type = self.field_type(col.decltype.as_deref(), || {
                        rs.rows
                            .first()
                            .and_then(|row| row.get(idx))
                            .map(value_to_pg_type)
                            .unwrap_or(Type::TEXT)
                    });
                    FieldInfo::new(
                        col.name.clone(),
                        None,
                        None,
                        pg_type,
                        format.format_for(idx),
                    )
                })
                .collect()),
            Err(_) => Ok(vec![]),
        }
    }
}

/// Infer the PostgreSQL type from an actual runtime value.
///
/// Used when a column has no declared type (e.g. expression results).
fn value_to_pg_type(val: &Value) -> Type {
    match val {
        Value::Null => Type::TEXT,
        Value::Integer(_) => Type::INT8,
        Value::Float(_) => Type::FLOAT8,
        Value::Text(_) => Type::TEXT,
        Value::Blob(_) => Type::BYTEA,
    }
}

/// Encode a single backend `Value` into a pgwire `DataRowEncoder`.
///
/// The column's wire type OID and result-format code both live in `field`; the
/// backend hands us the raw SQLite storage value (one of five storage classes),
/// which rarely matches the shape the declared OID advertises. In **text**
/// format the stored value's own text form is already a valid PostgreSQL
/// datum, so we pass it through (only `bool` needs the `t`/`f` spelling). In
/// **binary** format the bytes must match the OID exactly — an `INT2` column
/// emits two bytes, a `TIMESTAMP` eight microsecond-since-2000 bytes, a
/// `NUMERIC` its digit-group encoding — so we transcode the storage value into
/// the Rust type whose `ToSql` writes that OID's wire form. Before this, every
/// column but `bool`/`int2`/`int4`/`float4` shipped its raw SQLite bytes under
/// the faithful OID, which a binary-reading client (tokio-postgres defaults to
/// binary) decoded as garbage or rejected outright.
fn encode_value(encoder: &mut DataRowEncoder, val: &Value, field: &FieldInfo) -> PgWireResult<()> {
    let ty = field.datatype();
    if field.format() == FieldFormat::Binary {
        encode_binary(encoder, val, ty)
    } else {
        encode_text(encoder, val, ty)
    }
}

/// Encode a value for the **text** result format. The stored value's natural
/// text rendering is a valid datum for its column, so this only distinguishes
/// `bool` (which PostgreSQL spells `t`/`f`); integers print at full width,
/// which the `atttypmod` the catalog advertises still caps for the client.
fn encode_text(encoder: &mut DataRowEncoder, val: &Value, ty: &Type) -> PgWireResult<()> {
    match val {
        Value::Null => encoder.encode_field(&None::<i8>),
        Value::Integer(i) => {
            if *ty == Type::BOOL {
                encoder.encode_field(&(*i != 0))
            } else {
                encoder.encode_field(i)
            }
        }
        Value::Float(f) => encoder.encode_field(f),
        Value::Text(s) => encoder.encode_field(&s.as_str()),
        Value::Blob(b) => encoder.encode_field(&b.as_slice()),
    }
}

/// Encode a value for the **binary** result format, transcoding the SQLite
/// storage value into the wire form the column's OID demands. A value that
/// cannot be coerced to its declared type (e.g. non-timestamp text in a
/// `timestamp` column — data SQLite's loose typing allowed) falls back to its
/// raw storage encoding, i.e. the pre-fidelity behaviour, rather than failing
/// the row.
fn encode_binary(encoder: &mut DataRowEncoder, val: &Value, ty: &Type) -> PgWireResult<()> {
    match val {
        Value::Null => encoder.encode_field(&None::<i8>),
        Value::Integer(i) => {
            let i = *i;
            // Match the width the OID advertises: the client reads exactly as
            // many bytes as the type is wide. `as` truncation only loses data
            // for a value already outside the column's declared range, which
            // SQLite never enforced on insert.
            if *ty == Type::BOOL {
                encoder.encode_field(&(i != 0))
            } else if *ty == Type::INT2 {
                encoder.encode_field(&(i as i16))
            } else if *ty == Type::INT4 {
                encoder.encode_field(&(i as i32))
            } else if *ty == Type::NUMERIC {
                encoder.encode_field(&Decimal::from(i))
            } else if *ty == Type::FLOAT4 {
                encoder.encode_field(&(i as f32))
            } else if *ty == Type::FLOAT8 {
                encoder.encode_field(&(i as f64))
            } else {
                encoder.encode_field(&i)
            }
        }
        Value::Float(f) => {
            let f = *f;
            if *ty == Type::FLOAT4 {
                encoder.encode_field(&(f as f32))
            } else if *ty == Type::NUMERIC {
                match Decimal::try_from(f) {
                    Ok(d) => encoder.encode_field(&d),
                    Err(_) => encoder.encode_field(&f),
                }
            } else {
                encoder.encode_field(&f)
            }
        }
        Value::Text(s) => encode_text_binary(encoder, s, ty),
        Value::Blob(b) => encoder.encode_field(&b.as_slice()),
    }
}

/// Encode a SQLite `TEXT` value for the binary format under its column's OID.
/// Temporal/numeric/jsonb/bit/uuid columns store their value as text in SQLite
/// but demand a typed binary wire form; a parse failure falls back to shipping
/// the raw text (correct for the text-shaped OIDs, and no worse than the
/// pre-fidelity behaviour for the rest). Plain `json` needs no transcode — its
/// binary wire form is the UTF-8 text itself.
fn encode_text_binary(encoder: &mut DataRowEncoder, s: &str, ty: &Type) -> PgWireResult<()> {
    if *ty == Type::NUMERIC
        && let Ok(d) = s.trim().parse::<Decimal>()
    {
        return encoder.encode_field(&d);
    }
    if *ty == Type::TIMESTAMP
        && let Some(dt) = parse_naive_datetime(s)
    {
        return encoder.encode_field(&dt);
    }
    if *ty == Type::TIMESTAMPTZ
        && let Some(dt) = parse_timestamptz(s)
    {
        return encoder.encode_field(&dt);
    }
    if *ty == Type::DATE
        && let Some(d) = parse_naive_date(s)
    {
        return encoder.encode_field(&d);
    }
    if *ty == Type::TIME
        && let Some(t) = parse_naive_time(s)
    {
        return encoder.encode_field(&t);
    }
    if *ty == Type::JSONB {
        return encoder.encode_field(&PgJsonb(s));
    }
    if (*ty == Type::BIT || *ty == Type::VARBIT)
        && let Some(b) = PgBit::parse(s)
    {
        return encoder.encode_field(&b);
    }
    if *ty == Type::UUID
        && let Some(u) = PgUuid::parse(s)
    {
        return encoder.encode_field(&u);
    }
    encoder.encode_field(&s)
}

/// Parse a SQLite datetime text (`YYYY-MM-DD HH:MM:SS[.fff]`, optional `T`
/// separator; a bare date becomes midnight) into a `NaiveDateTime`.
fn parse_naive_datetime(s: &str) -> Option<NaiveDateTime> {
    let s = s.trim();
    for fmt in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f"] {
        if let Ok(dt) = NaiveDateTime::parse_from_str(s, fmt) {
            return Some(dt);
        }
    }
    NaiveDate::parse_from_str(s, "%Y-%m-%d")
        .ok()
        .and_then(|d| d.and_hms_opt(0, 0, 0))
}

/// Parse a SQLite date text (`YYYY-MM-DD`) into a `NaiveDate`.
fn parse_naive_date(s: &str) -> Option<NaiveDate> {
    NaiveDate::parse_from_str(s.trim(), "%Y-%m-%d").ok()
}

/// Parse a SQLite time text (`HH:MM:SS[.fff]`) into a `NaiveTime`.
fn parse_naive_time(s: &str) -> Option<NaiveTime> {
    NaiveTime::parse_from_str(s.trim(), "%H:%M:%S%.f").ok()
}

/// Parse a SQLite timestamp text into a UTC instant: an RFC 3339 string keeps
/// its offset; a naive datetime is taken as already-UTC (SQLite's convention).
fn parse_timestamptz(s: &str) -> Option<DateTime<Utc>> {
    let s = s.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Some(dt.with_timezone(&Utc));
    }
    parse_naive_datetime(s).map(|ndt| Utc.from_utc_datetime(&ndt))
}

/// A SQLite-stored JSON string encoded under the `jsonb` OID: the binary wire
/// form is a `1` version byte followed by the UTF-8 text (plain `json` has no
/// version byte and so needs no wrapper).
#[derive(Debug)]
struct PgJsonb<'a>(&'a str);

impl ToSql for PgJsonb<'_> {
    fn to_sql(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        out.put_u8(1);
        out.put_slice(self.0.as_bytes());
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::JSONB
    }

    to_sql_checked!();
}

impl ToSqlText for PgJsonb<'_> {
    fn to_sql_text(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        out.put_slice(self.0.as_bytes());
        Ok(IsNull::No)
    }
}

/// A SQLite-stored bit string (`"1010"`) encoded under the `bit`/`varbit` OID:
/// the binary wire form is the bit count as `i32` followed by the bits packed
/// MSB-first into `ceil(n/8)` bytes.
#[derive(Debug)]
struct PgBit<'a> {
    text: &'a str,
    nbits: i32,
    bytes: Vec<u8>,
}

impl<'a> PgBit<'a> {
    fn parse(s: &'a str) -> Option<Self> {
        if s.is_empty() || !s.bytes().all(|b| b == b'0' || b == b'1') {
            return None;
        }
        let nbits = i32::try_from(s.len()).ok()?;
        let mut bytes = vec![0u8; s.len().div_ceil(8)];
        for (i, b) in s.bytes().enumerate() {
            if b == b'1' {
                bytes[i / 8] |= 0x80u8 >> (i % 8);
            }
        }
        Some(Self {
            text: s,
            nbits,
            bytes,
        })
    }
}

impl ToSql for PgBit<'_> {
    fn to_sql(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        out.put_i32(self.nbits);
        out.put_slice(&self.bytes);
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::BIT || *ty == Type::VARBIT
    }

    to_sql_checked!();
}

impl ToSqlText for PgBit<'_> {
    fn to_sql_text(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        out.put_slice(self.text.as_bytes());
        Ok(IsNull::No)
    }
}

/// A SQLite-stored UUID text encoded under the native `uuid` OID (reached only
/// in semantic inference mode; the conservative default maps `uuid` to
/// `bpchar` and takes the plain text path). The binary wire form is the 16
/// decoded bytes; the text form is the stored string unchanged.
#[derive(Debug)]
struct PgUuid<'a> {
    text: &'a str,
    bytes: [u8; 16],
}

impl<'a> PgUuid<'a> {
    fn parse(s: &'a str) -> Option<Self> {
        let mut bytes = [0u8; 16];
        let mut idx = 0usize;
        let mut hi: Option<u8> = None;
        for c in s.chars() {
            if c == '-' {
                continue;
            }
            let v = u8::try_from(c.to_digit(16)?).ok()?;
            match hi {
                None => hi = Some(v),
                Some(h) => {
                    if idx >= 16 {
                        return None;
                    }
                    bytes[idx] = (h << 4) | v;
                    idx += 1;
                    hi = None;
                }
            }
        }
        (idx == 16 && hi.is_none()).then_some(Self { text: s, bytes })
    }
}

impl ToSql for PgUuid<'_> {
    fn to_sql(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        out.put_slice(&self.bytes);
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::UUID
    }

    to_sql_checked!();
}

impl ToSqlText for PgUuid<'_> {
    fn to_sql_text(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        out.put_slice(self.text.as_bytes());
        Ok(IsNull::No)
    }
}

/// Extract parameter values from a portal, converting from PG binary format
/// to backend `Value` types.
fn extract_params(portal: &Portal<String>) -> Vec<Value> {
    let mut values = Vec::with_capacity(portal.parameter_len());
    for i in 0..portal.parameter_len() {
        let param_type = portal
            .statement
            .parameter_types
            .get(i)
            .cloned()
            .unwrap_or(Type::TEXT);

        let val = match &param_type {
            t if *t == Type::BOOL => portal
                .parameter::<bool>(i, &param_type)
                .ok()
                .flatten()
                .map_or(Value::Null, |v| Value::Integer(i64::from(v))),

            t if *t == Type::INT2 => portal
                .parameter::<i16>(i, &param_type)
                .ok()
                .flatten()
                .map_or(Value::Null, |v| Value::Integer(i64::from(v))),

            t if *t == Type::INT4 => portal
                .parameter::<i32>(i, &param_type)
                .ok()
                .flatten()
                .map_or(Value::Null, |v| Value::Integer(i64::from(v))),

            t if *t == Type::INT8 => portal
                .parameter::<i64>(i, &param_type)
                .ok()
                .flatten()
                .map_or(Value::Null, Value::Integer),

            t if *t == Type::FLOAT4 => portal
                .parameter::<f32>(i, &param_type)
                .ok()
                .flatten()
                .map_or(Value::Null, |v| Value::Float(f64::from(v))),

            t if *t == Type::FLOAT8 => portal
                .parameter::<f64>(i, &param_type)
                .ok()
                .flatten()
                .map_or(Value::Null, Value::Float),

            t if *t == Type::BYTEA => portal
                .parameter::<Vec<u8>>(i, &param_type)
                .ok()
                .flatten()
                .map_or(Value::Null, Value::Blob),

            // Default: treat as text
            _ => portal
                .parameter::<String>(i, &Type::TEXT)
                .ok()
                .flatten()
                .map_or(Value::Null, Value::Text),
        };
        values.push(val);
    }
    values
}

/// First 2000 characters of `sql`, with an explicit elision marker, so a huge
/// statement logged on the (opt-in) translation-error path cannot flood the
/// logs. Char-boundary safe.
fn truncate_for_log(sql: &str) -> String {
    const LIMIT: usize = 2000;
    let total = sql.chars().count();
    if total <= LIMIT {
        return sql.to_string();
    }
    let head: String = sql.chars().take(LIMIT).collect();
    format!("{head}… [truncated, {total} chars total]")
}

/// Build a PgWireError from an arbitrary error string with SQLSTATE `XX000`
/// (internal_error). Prefer [`pg_backend_error`] for messages that came from
/// the backend so they get classified into a specific SQLSTATE.
fn pg_error(msg: &str) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_owned(),
        "XX000".to_owned(),
        msg.to_owned(),
    )))
}

/// Build a PgWireError from a [`SessionError`]. Used only for the overlay
/// bootstrap (`ensure_overlay`), whose failure is an internal backend DDL
/// error; the SQLSTATE triple a `SessionError::Db` carries is MySQL-shaped, so
/// the message is re-classified through the PostgreSQL [`crate::error_map`].
fn pg_session_error(err: SessionError) -> PgWireError {
    match err {
        SessionError::Db { message, .. } => {
            let mapped = error_map::classify(&message);
            PgWireError::UserError(Box::new(ErrorInfo::new(
                "ERROR".to_owned(),
                mapped.sqlstate.to_owned(),
                mapped.message,
            )))
        }
        other => pg_error(&other.to_string()),
    }
}

/// Build a PgWireError from a litewire-backend error, classifying it into a
/// real PostgreSQL SQLSTATE (see [`crate::error_map`]).
fn pg_backend_error(err: &litewire_backend::BackendError) -> PgWireError {
    let mapped = error_map::classify(&err.to_string());
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_owned(),
        mapped.sqlstate.to_owned(),
        mapped.message,
    )))
}

#[async_trait]
impl SimpleQueryHandler for PostgresHandler {
    async fn do_query<'a, C>(
        &self,
        _client: &mut C,
        query: &'a str,
    ) -> PgWireResult<Vec<Response<'a>>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        debug!(sql = %query, "PG simple query");

        let translated =
            litewire_translate::translate_cached(&self.translate_cache, query, Dialect::PostgreSQL)
                .map_err(|e| {
                    if self.log_failed_sql {
                        warn!(sql = %truncate_for_log(query), "SQL translation error: {e}");
                    } else {
                        warn!("SQL translation error: {e}");
                    }
                    pg_error(&e.to_string())
                })?;

        let mut responses = Vec::new();

        for result in translated.iter() {
            let resp = match result {
                TranslateResult::Noop => Response::Execution(Tag::new("SET")),
                TranslateResult::Metadata(meta) => {
                    let sqlite_sql = meta.to_sqlite_sql();
                    self.exec_query(&sqlite_sql, &[], &Format::UnifiedText)
                        .await?
                }
                // Only the MySQL dialect produces table rebuilds.
                TranslateResult::RebuildTable(_) => {
                    return Err(pg_error("table rebuilds are MySQL-only"));
                }
                TranslateResult::Sql(sqlite_sql) => {
                    if sqlite_sql.is_empty() {
                        Response::Execution(Tag::new("OK"))
                    } else {
                        self.exec_query(sqlite_sql, &[], &Format::UnifiedText)
                            .await?
                    }
                }
            };
            responses.push(resp);
        }

        if responses.is_empty() {
            responses.push(Response::Execution(Tag::new("OK")));
        }

        Ok(responses)
    }
}

#[async_trait]
impl ExtendedQueryHandler for PostgresHandler {
    type Statement = String;
    type QueryParser = NoopQueryParser;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        self.query_parser.clone()
    }

    async fn do_query<'a, 'b: 'a, C>(
        &'b self,
        _client: &mut C,
        portal: &'a Portal<Self::Statement>,
        _max_rows: usize,
    ) -> PgWireResult<Response<'a>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        let query = &portal.statement.statement;
        debug!(sql = %query, "PG extended query execute");

        let (sqlite_sql, _kind) = self.translate_sql(query).map_err(|e| pg_error(&e))?;

        if sqlite_sql.is_empty() {
            return Ok(Response::Execution(Tag::new("OK")));
        }

        let params = extract_params(portal);
        self.exec_query(&sqlite_sql, &params, &portal.result_column_format)
            .await
    }

    async fn do_describe_statement<C>(
        &self,
        _client: &mut C,
        stmt: &StoredStatement<Self::Statement>,
    ) -> PgWireResult<DescribeStatementResponse>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        let (sqlite_sql, kind) = self
            .translate_sql(&stmt.statement)
            .map_err(|e| pg_error(&e))?;

        let param_types = stmt.parameter_types.clone();

        if kind == StatementKind::Query && !sqlite_sql.is_empty() {
            let fields = self
                .probe_columns(&sqlite_sql, &Format::UnifiedBinary)
                .await?;
            Ok(DescribeStatementResponse::new(param_types, fields))
        } else {
            Ok(DescribeStatementResponse::new(param_types, vec![]))
        }
    }

    async fn do_describe_portal<C>(
        &self,
        _client: &mut C,
        portal: &Portal<Self::Statement>,
    ) -> PgWireResult<DescribePortalResponse>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        let (sqlite_sql, kind) = self
            .translate_sql(&portal.statement.statement)
            .map_err(|e| pg_error(&e))?;

        if kind == StatementKind::Query && !sqlite_sql.is_empty() {
            let fields = self
                .probe_columns(&sqlite_sql, &portal.result_column_format)
                .await?;
            Ok(DescribePortalResponse::new(fields))
        } else {
            Ok(DescribePortalResponse::new(vec![]))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use bytes::Bytes;
    use pgwire::api::portal::{Format, Portal};
    use pgwire::api::results::{FieldFormat, FieldInfo};
    use pgwire::api::stmt::StoredStatement;

    // ── value_to_pg_type ───────────────────────────────────────────────────

    #[test]
    fn value_to_pg_type_null() {
        assert_eq!(value_to_pg_type(&Value::Null), Type::TEXT);
    }

    #[test]
    fn value_to_pg_type_integer() {
        assert_eq!(value_to_pg_type(&Value::Integer(42)), Type::INT8);
    }

    #[test]
    fn value_to_pg_type_float() {
        assert_eq!(value_to_pg_type(&Value::Float(2.5)), Type::FLOAT8);
    }

    #[test]
    fn value_to_pg_type_text() {
        assert_eq!(value_to_pg_type(&Value::Text("hello".into())), Type::TEXT);
    }

    #[test]
    fn value_to_pg_type_blob() {
        assert_eq!(value_to_pg_type(&Value::Blob(vec![1, 2, 3])), Type::BYTEA);
    }

    // ── encode_value ───────────────────────────────────────────────────────

    /// Helper: create a single-column schema and encode one value into it.
    fn encode_single(val: &Value, pg_type: Type) -> PgWireResult<()> {
        let field = FieldInfo::new(
            "col".into(),
            None,
            None,
            pg_type.clone(),
            FieldFormat::Binary,
        );
        let schema = Arc::new(vec![FieldInfo::new(
            "col".into(),
            None,
            None,
            pg_type,
            FieldFormat::Binary,
        )]);
        let mut encoder = DataRowEncoder::new(schema);
        encode_value(&mut encoder, val, &field)?;
        let _row = encoder.finish()?;
        Ok(())
    }

    #[test]
    fn encode_null() {
        encode_single(&Value::Null, Type::TEXT).expect("encoding null should succeed");
    }

    #[test]
    fn encode_integer() {
        encode_single(&Value::Integer(42), Type::INT8).expect("encoding integer should succeed");
    }

    #[test]
    fn encode_negative_integer() {
        encode_single(&Value::Integer(-100), Type::INT8)
            .expect("encoding negative integer should succeed");
    }

    #[test]
    fn encode_float() {
        encode_single(&Value::Float(2.5), Type::FLOAT8).expect("encoding float should succeed");
    }

    #[test]
    fn encode_text() {
        encode_single(&Value::Text("hello world".into()), Type::TEXT)
            .expect("encoding text should succeed");
    }

    #[test]
    fn encode_empty_text() {
        encode_single(&Value::Text(String::new()), Type::TEXT)
            .expect("encoding empty text should succeed");
    }

    #[test]
    fn encode_blob() {
        encode_single(&Value::Blob(vec![0xDE, 0xAD, 0xBE, 0xEF]), Type::BYTEA)
            .expect("encoding blob should succeed");
    }

    #[test]
    fn encode_empty_blob() {
        encode_single(&Value::Blob(vec![]), Type::BYTEA)
            .expect("encoding empty blob should succeed");
    }

    #[test]
    fn encode_bool_true() {
        // Integer 1 with BOOL type should encode as true.
        encode_single(&Value::Integer(1), Type::BOOL).expect("encoding bool true should succeed");
    }

    #[test]
    fn encode_bool_false() {
        // Integer 0 with BOOL type should encode as false.
        encode_single(&Value::Integer(0), Type::BOOL).expect("encoding bool false should succeed");
    }

    #[test]
    fn encode_bool_nonzero() {
        // Any nonzero integer with BOOL type should encode as true.
        encode_single(&Value::Integer(42), Type::BOOL)
            .expect("encoding nonzero bool should succeed");
    }

    // ── encode_value: binary transcode (type fidelity) ────────────────────

    fn single_schema(ty: Type, fmt: FieldFormat) -> Arc<Vec<FieldInfo>> {
        Arc::new(vec![FieldInfo::new("c".into(), None, None, ty, fmt)])
    }

    /// The `DataRow` body `encode_value` produces for one value/OID/format.
    fn encoded(val: &Value, ty: Type, fmt: FieldFormat) -> BytesMut {
        let schema = single_schema(ty, fmt);
        let field = schema[0].clone();
        let mut enc = DataRowEncoder::new(schema);
        encode_value(&mut enc, val, &field).expect("encode");
        enc.finish().expect("finish").data
    }

    /// The `DataRow` body produced by encoding a typed reference directly —
    /// the ground truth for what the OID's wire form should be.
    fn reference<T: ToSql + ToSqlText>(v: &T, ty: Type, fmt: FieldFormat) -> BytesMut {
        let schema = single_schema(ty, fmt);
        let mut enc = DataRowEncoder::new(schema);
        enc.encode_field(v).expect("encode ref");
        enc.finish().expect("finish").data
    }

    fn len_prefixed(payload: &[u8]) -> BytesMut {
        let mut b = BytesMut::new();
        b.put_i32(i32::try_from(payload.len()).unwrap());
        b.put_slice(payload);
        b
    }

    #[test]
    fn binary_timestamp_text_transcodes_to_typed_form() {
        let v = Value::Text("2024-01-02 03:04:05".into());
        let want = NaiveDate::from_ymd_opt(2024, 1, 2)
            .unwrap()
            .and_hms_opt(3, 4, 5)
            .unwrap();
        assert_eq!(
            encoded(&v, Type::TIMESTAMP, FieldFormat::Binary),
            reference(&want, Type::TIMESTAMP, FieldFormat::Binary),
        );
        // Decisively not the old raw-text byte stream a binary client choked on.
        assert_ne!(
            encoded(&v, Type::TIMESTAMP, FieldFormat::Binary),
            reference(&"2024-01-02 03:04:05", Type::TIMESTAMP, FieldFormat::Binary),
        );
    }

    #[test]
    fn binary_timestamp_with_fraction_and_t_separator() {
        let v = Value::Text("2024-01-02T03:04:05.5".into());
        let want = NaiveDate::from_ymd_opt(2024, 1, 2)
            .unwrap()
            .and_hms_milli_opt(3, 4, 5, 500)
            .unwrap();
        assert_eq!(
            encoded(&v, Type::TIMESTAMP, FieldFormat::Binary),
            reference(&want, Type::TIMESTAMP, FieldFormat::Binary),
        );
    }

    #[test]
    fn binary_timestamptz_text_transcodes() {
        let v = Value::Text("2024-01-02 03:04:05".into());
        let want = Utc.with_ymd_and_hms(2024, 1, 2, 3, 4, 5).unwrap();
        assert_eq!(
            encoded(&v, Type::TIMESTAMPTZ, FieldFormat::Binary),
            reference(&want, Type::TIMESTAMPTZ, FieldFormat::Binary),
        );
    }

    #[test]
    fn binary_date_and_time_transcode() {
        assert_eq!(
            encoded(
                &Value::Text("2024-01-02".into()),
                Type::DATE,
                FieldFormat::Binary
            ),
            reference(
                &NaiveDate::from_ymd_opt(2024, 1, 2).unwrap(),
                Type::DATE,
                FieldFormat::Binary,
            ),
        );
        assert_eq!(
            encoded(
                &Value::Text("03:04:05".into()),
                Type::TIME,
                FieldFormat::Binary
            ),
            reference(
                &NaiveTime::from_hms_opt(3, 4, 5).unwrap(),
                Type::TIME,
                FieldFormat::Binary,
            ),
        );
    }

    #[test]
    fn binary_numeric_transcodes_from_text_integer_and_float() {
        assert_eq!(
            encoded(
                &Value::Text("12.34".into()),
                Type::NUMERIC,
                FieldFormat::Binary
            ),
            reference(
                &"12.34".parse::<Decimal>().unwrap(),
                Type::NUMERIC,
                FieldFormat::Binary,
            ),
        );
        assert_eq!(
            encoded(&Value::Integer(42), Type::NUMERIC, FieldFormat::Binary),
            reference(&Decimal::from(42i64), Type::NUMERIC, FieldFormat::Binary),
        );
        assert_eq!(
            encoded(&Value::Float(2.5), Type::NUMERIC, FieldFormat::Binary),
            reference(
                &Decimal::try_from(2.5f64).unwrap(),
                Type::NUMERIC,
                FieldFormat::Binary,
            ),
        );
    }

    #[test]
    fn binary_int2_narrows_to_two_bytes() {
        assert_eq!(
            encoded(&Value::Integer(1000), Type::INT2, FieldFormat::Binary),
            reference(&1000i16, Type::INT2, FieldFormat::Binary),
        );
    }

    #[test]
    fn binary_jsonb_prepends_version_byte() {
        let json = "{\"a\":1}";
        let mut payload = vec![1u8];
        payload.extend_from_slice(json.as_bytes());
        assert_eq!(
            encoded(&Value::Text(json.into()), Type::JSONB, FieldFormat::Binary),
            len_prefixed(&payload),
        );
    }

    #[test]
    fn binary_json_is_raw_text() {
        let json = "{\"a\":1}";
        assert_eq!(
            encoded(&Value::Text(json.into()), Type::JSON, FieldFormat::Binary),
            len_prefixed(json.as_bytes()),
        );
    }

    #[test]
    fn binary_bit_packs_msb_first() {
        // "1010" → nbits 4, one byte 0b1010_0000.
        assert_eq!(
            encoded(&Value::Text("1010".into()), Type::BIT, FieldFormat::Binary),
            len_prefixed(&[0, 0, 0, 4, 0b1010_0000]),
        );
    }

    #[test]
    fn binary_uuid_semantic_decodes_sixteen_bytes() {
        let u = "550e8400-e29b-41d4-a716-446655440000";
        assert_eq!(
            encoded(&Value::Text(u.into()), Type::UUID, FieldFormat::Binary),
            len_prefixed(&[
                0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44,
                0x00, 0x00,
            ]),
        );
    }

    #[test]
    fn binary_unparseable_value_falls_back_to_raw_text() {
        let v = Value::Text("not a date".into());
        assert_eq!(
            encoded(&v, Type::TIMESTAMP, FieldFormat::Binary),
            reference(&"not a date", Type::TIMESTAMP, FieldFormat::Binary),
        );
    }

    #[test]
    fn text_format_timestamp_passes_through_unchanged() {
        let v = Value::Text("2024-01-02 03:04:05".into());
        assert_eq!(
            encoded(&v, Type::TIMESTAMP, FieldFormat::Text),
            len_prefixed(b"2024-01-02 03:04:05"),
        );
    }

    #[test]
    fn text_format_bool_is_t_or_f() {
        assert_eq!(
            encoded(&Value::Integer(1), Type::BOOL, FieldFormat::Text),
            len_prefixed(b"t"),
        );
        assert_eq!(
            encoded(&Value::Integer(0), Type::BOOL, FieldFormat::Text),
            len_prefixed(b"f"),
        );
    }

    // ── extract_params ─────────────────────────────────────────────────────

    /// Helper: build a Portal with given parameter types and binary parameter bytes.
    fn make_portal(param_types: Vec<Type>, parameters: Vec<Option<Bytes>>) -> Portal<String> {
        let stmt = Arc::new(StoredStatement::new(
            String::new(),
            String::new(),
            param_types,
        ));
        let mut portal = Portal::<String>::default();
        portal.statement = stmt;
        portal.parameter_format = Format::UnifiedBinary;
        portal.parameters = parameters;
        portal
    }

    #[test]
    fn extract_params_bool_true() {
        let portal = make_portal(vec![Type::BOOL], vec![Some(Bytes::from_static(&[1]))]);
        let params = extract_params(&portal);
        assert_eq!(params, vec![Value::Integer(1)]);
    }

    #[test]
    fn extract_params_bool_false() {
        let portal = make_portal(vec![Type::BOOL], vec![Some(Bytes::from_static(&[0]))]);
        let params = extract_params(&portal);
        assert_eq!(params, vec![Value::Integer(0)]);
    }

    #[test]
    fn extract_params_int2() {
        let portal = make_portal(
            vec![Type::INT2],
            vec![Some(Bytes::from(42_i16.to_be_bytes().to_vec()))],
        );
        let params = extract_params(&portal);
        assert_eq!(params, vec![Value::Integer(42)]);
    }

    #[test]
    fn extract_params_int4() {
        let portal = make_portal(
            vec![Type::INT4],
            vec![Some(Bytes::from(1000_i32.to_be_bytes().to_vec()))],
        );
        let params = extract_params(&portal);
        assert_eq!(params, vec![Value::Integer(1000)]);
    }

    #[test]
    fn extract_params_int8() {
        let portal = make_portal(
            vec![Type::INT8],
            vec![Some(Bytes::from(i64::MAX.to_be_bytes().to_vec()))],
        );
        let params = extract_params(&portal);
        assert_eq!(params, vec![Value::Integer(i64::MAX)]);
    }

    #[test]
    fn extract_params_int8_negative() {
        let portal = make_portal(
            vec![Type::INT8],
            vec![Some(Bytes::from((-99_i64).to_be_bytes().to_vec()))],
        );
        let params = extract_params(&portal);
        assert_eq!(params, vec![Value::Integer(-99)]);
    }

    #[test]
    fn extract_params_float4() {
        let portal = make_portal(
            vec![Type::FLOAT4],
            vec![Some(Bytes::from(2.5_f32.to_be_bytes().to_vec()))],
        );
        let params = extract_params(&portal);
        assert_eq!(params, vec![Value::Float(2.5)]);
    }

    #[test]
    fn extract_params_float8() {
        let portal = make_portal(
            vec![Type::FLOAT8],
            vec![Some(Bytes::from(2.5_f64.to_be_bytes().to_vec()))],
        );
        let params = extract_params(&portal);
        assert_eq!(params, vec![Value::Float(2.5)]);
    }

    #[test]
    fn extract_params_text() {
        let portal = make_portal(vec![Type::TEXT], vec![Some(Bytes::from("hello"))]);
        let params = extract_params(&portal);
        assert_eq!(params, vec![Value::Text("hello".into())]);
    }

    #[test]
    fn extract_params_bytea() {
        let data = vec![0xCA, 0xFE, 0xBA, 0xBE];
        let portal = make_portal(vec![Type::BYTEA], vec![Some(Bytes::from(data.clone()))]);
        let params = extract_params(&portal);
        assert_eq!(params, vec![Value::Blob(data)]);
    }

    #[test]
    fn extract_params_null() {
        let portal = make_portal(vec![Type::TEXT], vec![None]);
        let params = extract_params(&portal);
        assert_eq!(params, vec![Value::Null]);
    }

    #[test]
    fn extract_params_null_int() {
        let portal = make_portal(vec![Type::INT8], vec![None]);
        let params = extract_params(&portal);
        assert_eq!(params, vec![Value::Null]);
    }

    #[test]
    fn extract_params_unknown_type_defaults_to_text() {
        // VARCHAR is not explicitly handled, so it should fall through to the
        // default TEXT branch.
        let portal = make_portal(vec![Type::VARCHAR], vec![Some(Bytes::from("fallback"))]);
        let params = extract_params(&portal);
        assert_eq!(params, vec![Value::Text("fallback".into())]);
    }

    #[test]
    fn extract_params_multiple() {
        let portal = make_portal(
            vec![Type::INT8, Type::TEXT, Type::BOOL],
            vec![
                Some(Bytes::from(7_i64.to_be_bytes().to_vec())),
                Some(Bytes::from("world")),
                Some(Bytes::from_static(&[1])),
            ],
        );
        let params = extract_params(&portal);
        assert_eq!(
            params,
            vec![
                Value::Integer(7),
                Value::Text("world".into()),
                Value::Integer(1),
            ]
        );
    }

    #[test]
    fn extract_params_empty() {
        let portal = make_portal(vec![], vec![]);
        let params = extract_params(&portal);
        assert!(params.is_empty());
    }

    // ── pg_error ───────────────────────────────────────────────────────────

    #[test]
    fn pg_error_produces_user_error() {
        let err = pg_error("something went wrong");
        match err {
            PgWireError::UserError(info) => {
                assert_eq!(info.severity, "ERROR");
                assert_eq!(info.code, "XX000");
                assert_eq!(info.message, "something went wrong");
            }
            other => panic!("expected UserError, got: {other:?}"),
        }
    }

    #[test]
    fn pg_error_empty_message() {
        let err = pg_error("");
        match err {
            PgWireError::UserError(info) => {
                assert_eq!(info.message, "");
            }
            other => panic!("expected UserError, got: {other:?}"),
        }
    }
}
