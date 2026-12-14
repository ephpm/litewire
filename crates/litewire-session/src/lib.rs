//! Dialect-aware SQL session layer for litewire.
//!
//! [`Session`] is the protocol-independent core of a litewire client
//! connection. It owns a per-client [`BackendConn`], translates incoming SQL
//! from a source [`Dialect`] to SQLite, tracks explicit-transaction state,
//! and maps backend errors to MySQL error codes.
//!
//! It was extracted from the MySQL wire frontend's handler so that embedders
//! (such as ePHPm's in-process PHP bridge) can get the exact semantics the
//! wire path has always had -- `SET NAMES` returns OK without touching the
//! backend, `SHOW TABLES` runs the metadata emulation, and
//! `BEGIN`/`COMMIT`/`ROLLBACK` update the session's transaction flag --
//! without opening a TCP connection to the proxy they are embedded in.
//! Wire frontends delegate to `Session` and keep only protocol framing.

pub mod error_map;
mod user_locks;

use std::collections::HashMap;
use std::sync::Arc;

use litewire_backend::user_lock::{UserLockOp, UserLockReply};
use litewire_backend::{BackendConn, BackendError, Column, ExecuteResult, ResultSet, Value};
use litewire_translate::alter::ColumnRebuild;
use litewire_translate::metadata::{
    DEFAULT_SQL_MODE, SessionVars, SetSqlMode, SqlModeValue, detect_set_sql_mode,
};
use litewire_translate::pg_guc::{self, GucStatement};
use litewire_translate::user_locks::LockValue;
use litewire_translate::{
    Dialect, StatementKind, TranslateCache, TranslateError, TranslateResult,
    calc_found_rows_count_sql, classify, connection_id_select_column, found_rows_select_column,
    translate_cached,
};

/// What [`Session::apply_guc`] did with a PostgreSQL parameter statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GucEffect {
    /// `SET` / `RESET` / `DISCARD`: applied to the session; nothing to run.
    Applied,
    /// `SHOW`: the one-row `SELECT` that answers it.
    Show(String),
}

/// MySQL `ER_PARSE_ERROR` (SQLSTATE 42000) -- what translation failures map
/// to at the MySQL wire layer, exposed here so embedders can report the same
/// code without depending on a wire-protocol crate.
pub const ER_PARSE_ERROR: u16 = 1064;

/// Error from a [`Session`] operation.
///
/// Both variants carry (or can produce, via [`SessionError::code`] /
/// [`SessionError::sqlstate`]) the mapped MySQL error triple, so callers can
/// surface errors exactly the way the MySQL wire frontend does.
#[derive(Debug, thiserror::Error)]
pub enum SessionError {
    /// The SQL could not be translated to SQLite (parse error or
    /// unsupported construct). Maps to `ER_PARSE_ERROR` (1064 / 42000).
    ///
    /// `transparent` so the message is byte-identical to what the MySQL
    /// handler historically put on the wire (`TranslateError`'s Display).
    #[error(transparent)]
    Translate(#[from] TranslateError),

    /// The backend rejected the statement. The code/SQLSTATE come from
    /// [`error_map::classify`]; `message` is the backend error's Display
    /// output, forwarded verbatim (as the wire frontend has always done).
    #[error("{message}")]
    Db {
        /// Mapped MySQL error code (e.g. 1062 for duplicate entry).
        code: u16,
        /// Mapped SQLSTATE (e.g. `b"23000"`).
        sqlstate: [u8; 5],
        /// The backend error message, verbatim.
        message: String,
    },
}

impl SessionError {
    /// The mapped MySQL error code.
    #[must_use]
    pub fn code(&self) -> u16 {
        match self {
            Self::Translate(_) => ER_PARSE_ERROR,
            Self::Db { code, .. } => *code,
        }
    }

    /// The mapped SQLSTATE.
    #[must_use]
    pub fn sqlstate(&self) -> [u8; 5] {
        match self {
            Self::Translate(_) => *b"42000",
            Self::Db { sqlstate, .. } => *sqlstate,
        }
    }
}

/// The OK half of a [`SessionResult`]: everything a caller needs to frame a
/// MySQL OK packet (or an embedder needs to report an execute result).
#[derive(Debug, Clone)]
pub struct SessionOk {
    /// Rows changed by the statement (0 for DDL, transactions, and no-ops).
    pub affected_rows: u64,
    /// `last_insert_rowid`, clamped to 0 when absent or negative -- the
    /// same clamping the MySQL wire frontend has always applied.
    pub last_insert_id: u64,
    /// Whether the session is inside an explicit transaction *after* this
    /// statement. Mirrors [`Session::in_transaction`]; carried here so wire
    /// codecs can set `SERVER_STATUS_IN_TRANS` without a second lookup.
    pub in_transaction: bool,
    /// True when the statement was a dialect no-op (e.g. `SET NAMES
    /// utf8mb4`) or empty input, and therefore never reached the backend.
    ///
    /// The MySQL frontend frames no-ops in `COM_QUERY` as a default OK
    /// packet (no status flags) rather than one carrying the transaction
    /// flag; this field lets it preserve that behavior exactly.
    pub noop: bool,
}

/// Result of a successfully executed statement.
#[derive(Debug, Clone)]
pub enum SessionResult {
    /// A result set (SELECT, SHOW/DESCRIBE metadata emulation, PRAGMA, ...).
    Rows(ResultSet),
    /// An OK response (INSERT/UPDATE/DELETE/DDL/transaction control/no-op).
    Ok(SessionOk),
}

/// A statement prepared once via [`Session::prepare`] and executed any
/// number of times via [`Session::execute_prepared`].
///
/// Unlike the raw [`Session::translate_sql`] + [`Session::run_translated`]
/// pair, this carries the session-level specials that cannot be expressed
/// in translated SQL alone -- `SELECT FOUND_ROWS()` (answered from session
/// state) and `SQL_CALC_FOUND_ROWS` (triggers the extra `COUNT(*)` round
/// trip after execution).
#[derive(Debug, Clone)]
pub struct Prepared {
    /// The translated SQLite SQL, `?` placeholders preserved. Empty for
    /// dialect no-ops (`SET NAMES ...`). For a `SELECT FOUND_ROWS()` this
    /// is an equivalent SQLite shim usable for column description, but it
    /// is never executed.
    pub sqlite_sql: String,
    /// Classification of `sqlite_sql` for routing/framing decisions.
    pub kind: StatementKind,
    /// `FOUND_ROWS`-related special handling, if any.
    special: Option<PreparedSpecial>,
}

/// Session-level special handling attached to a [`Prepared`] statement.
#[derive(Debug, Clone)]
enum PreparedSpecial {
    /// A bare `SELECT FOUND_ROWS()`: executing it reads session state
    /// instead of the backend. `column` is the result column name.
    FoundRows { column: String },
    /// A bare `SELECT CONNECTION_ID()`: executing it reads the connection's
    /// lock-session id (see [`Session::connection_id_row`]). `column` is the
    /// result column name.
    ConnectionId { column: String },
    /// The statement carried `SQL_CALC_FOUND_ROWS`: after executing it,
    /// run `count_sql` (same parameter list) and store the total.
    CalcFoundRows { count_sql: String },
    /// The statement calls a named-lock function (`GET_LOCK()` & co.) or is
    /// a `DO`. It cannot be translated ahead of time — the calls are session
    /// operations whose results depend on the parameters bound at execute
    /// time — so the original text is kept and re-evaluated per execution.
    /// `sqlite_sql` is a describable shim (every call replaced by `0`).
    UserLocks {
        mysql_sql: String,
        placeholder_count: usize,
    },
    /// A statement the session evaluates itself rather than as one SQLite
    /// statement: `SET [SESSION] sql_mode = ...` (session state) or an
    /// `ALTER TABLE` that needs a table rebuild. It is re-run through
    /// [`Session::query`] at execute time with the bound parameters.
    /// `sqlite_sql` is empty (nothing to describe).
    Requery {
        mysql_sql: String,
        placeholder_count: usize,
    },
}

impl Prepared {
    /// Number of `?` parameters the client must bind.
    ///
    /// Normally the placeholders in the translated SQL. For a named-lock
    /// statement it is the count in the **original** text: the lock calls'
    /// own placeholders are consumed before the SQLite text is built, so
    /// counting there would under-report.
    #[must_use]
    pub fn param_count(&self) -> usize {
        match &self.special {
            Some(
                PreparedSpecial::UserLocks {
                    placeholder_count, ..
                }
                | PreparedSpecial::Requery {
                    placeholder_count, ..
                },
            ) => *placeholder_count,
            _ => self.sqlite_sql.chars().filter(|&c| c == '?').count(),
        }
    }
}

/// A dialect-aware SQL session over one backend connection.
///
/// One `Session` corresponds to one client (one MySQL wire connection, or
/// one embedder thread). It is intentionally `&mut self` on the query path:
/// transaction state is per-session and must not be shared.
pub struct Session {
    /// The underlying per-session backend connection.
    ///
    /// Public as a deliberate escape hatch: SQL sent directly through
    /// `conn` bypasses dialect translation, transaction-state tracking, and
    /// error mapping. The MySQL frontend uses it for
    /// [`BackendConn::describe_columns`] during `COM_STMT_PREPARE`.
    pub conn: Box<dyn BackendConn>,

    /// Whether the session believes it is inside an explicit transaction.
    ///
    /// Updated automatically when [`Session::query`] /
    /// [`Session::run_translated`] executes `BEGIN` / `START TRANSACTION`
    /// (set) or `COMMIT` / `ROLLBACK` (cleared) successfully. Public for
    /// introspection by wire codecs; it only drives status reporting, never
    /// backend behavior.
    pub in_transaction: bool,

    /// What `SELECT FOUND_ROWS()` reports. See [`Session::found_rows`].
    found_rows: u64,

    /// Whether a `GET_LOCK()` on this session has succeeded since the last
    /// `RELEASE_ALL_LOCKS()`. See [`Session::may_hold_user_locks`].
    user_locks_held: bool,

    /// The session `sql_mode` set by `SET [SESSION] sql_mode = ...`, read
    /// back by `SELECT @@sql_mode`. `None` = never set (the default).
    /// Recorded, not enforced: see [`litewire_translate::metadata::DEFAULT_SQL_MODE`].
    sql_mode: Option<String>,

    /// PostgreSQL run-time parameters set by `SET <guc> ...`, keyed by
    /// lower-cased name, read back by `SHOW <guc>`. Recorded, not enforced.
    /// Empty (and unused) for other dialects. See [`Session::apply_guc`].
    gucs: HashMap<String, String>,

    /// True while [`Session::run_batch_atomically`] holds the `litewire_ddl`
    /// savepoint around a DDL and its overlay writes. A nested
    /// [`Session::rebuild_table`] reads it to choose a savepoint over `BEGIN`
    /// (which cannot start inside the already-open transaction). Never touches
    /// the client-visible [`Session::in_transaction`] flag.
    in_managed_savepoint: bool,

    /// True while a table rebuild has switched foreign-key enforcement off
    /// (see [`Session::suspend_foreign_keys`]); the rebuild then re-checks
    /// the rebuilt table's constraints itself before committing.
    fks_suspended: bool,

    /// Foreign-key enforcement was switched off by a rebuild and not yet
    /// switched back on. Sticky until [`Session::try_restore_fks`] succeeds.
    fk_restore_pending: bool,

    /// Whether the type-fidelity overlay tables have been created on this
    /// session's connection yet. Flipped true by the first
    /// [`Session::ensure_overlay`] so the idempotent DDL runs at most once
    /// per session. See [`Session::ensure_overlay`].
    overlay_ready: bool,

    dialect: Dialect,
    cache: Arc<TranslateCache>,
}

impl Session {
    /// Create a session over `conn`, translating from `dialect`.
    ///
    /// Uses a private translation cache. If many sessions share one process
    /// (a wire frontend accepting many clients), prefer
    /// [`Session::with_cache`] with a shared cache so repeated statements
    /// are parsed once per process rather than once per session.
    #[must_use]
    pub fn new(conn: Box<dyn BackendConn>, dialect: Dialect) -> Self {
        Self::with_cache(conn, dialect, Arc::new(TranslateCache::default()))
    }

    /// Create a session that shares `cache` with other sessions.
    #[must_use]
    pub fn with_cache(
        conn: Box<dyn BackendConn>,
        dialect: Dialect,
        cache: Arc<TranslateCache>,
    ) -> Self {
        Self {
            conn,
            in_transaction: false,
            found_rows: 0,
            user_locks_held: false,
            sql_mode: None,
            gucs: HashMap::new(),
            in_managed_savepoint: false,
            fks_suspended: false,
            fk_restore_pending: false,
            overlay_ready: false,
            dialect,
            cache,
        }
    }

    /// The dialect this session translates from.
    #[must_use]
    pub fn dialect(&self) -> Dialect {
        self.dialect
    }

    /// Whether this session **may** hold MySQL named locks: a `GET_LOCK()`
    /// succeeded on it and no `RELEASE_ALL_LOCKS()` has run since.
    ///
    /// Conservative on purpose — individual `RELEASE_LOCK()` calls do not
    /// clear it, because the count lives in the lock registry, not here. It
    /// exists so a caller that must guarantee locks are gone at a boundary
    /// (a connection reset, the end of a request that borrows a long-lived
    /// session) can skip the round trip in the common case of a session that
    /// never locked anything.
    #[must_use]
    pub fn may_hold_user_locks(&self) -> bool {
        self.user_locks_held
    }

    /// Release every named lock this session holds (`RELEASE_ALL_LOCKS()`),
    /// returning how many acquisitions were released. A no-op returning 0
    /// when [`Session::may_hold_user_locks`] is false.
    ///
    /// # Errors
    ///
    /// Returns [`SessionError::Db`] if the connection cannot perform the
    /// release (its backend has no lock scope, or a forwarding backend lost
    /// its peer — in which case the peer's session, and the locks with it,
    /// are gone anyway).
    pub async fn release_user_locks(&mut self) -> Result<u64, SessionError> {
        if !self.user_locks_held {
            return Ok(0);
        }
        let reply = self
            .conn
            .user_lock(&UserLockOp::ReleaseAll)
            .await
            .map_err(map_backend_err)?;
        self.user_locks_held = false;
        Ok(reply.and_then(|n| u64::try_from(n).ok()).unwrap_or(0))
    }

    /// Track the lock-holding state after `op` produced `reply`.
    fn note_user_lock(&mut self, op: &UserLockOp, reply: UserLockReply) {
        match op {
            UserLockOp::Get { .. } if reply == Some(1) => self.user_locks_held = true,
            UserLockOp::ReleaseAll => self.user_locks_held = false,
            _ => {}
        }
    }

    /// The value the session's next `SELECT FOUND_ROWS()` will report.
    ///
    /// Implemented MySQL subset (the part WordPress and friends rely on):
    ///
    /// * After a `SELECT SQL_CALC_FOUND_ROWS ...`, this is the total row
    ///   count the query would have produced without `LIMIT`/`OFFSET`
    ///   (computed via one extra `COUNT(*)` round trip — only for
    ///   statements that actually carried the hint).
    /// * After any other statement returning rows (including metadata
    ///   emulation), this is that result set's row count — MySQL's
    ///   documented behavior for `SELECT`s without the hint.
    /// * `SELECT FOUND_ROWS()` itself returns one row, so afterwards the
    ///   value is 1, as on MySQL. Statements that return no result set
    ///   leave the value unchanged; a fresh session reports 0.
    ///
    /// Not implemented: the hint inside multi-statement input, and
    /// `LIMIT`/`OFFSET` given as bound placeholders — both fall back to
    /// the plain returned-row count.
    #[must_use]
    pub fn found_rows(&self) -> u64 {
        self.found_rows
    }

    /// Translate `query` and return the **first** translated statement as
    /// `(sqlite_sql, kind)`. No-ops return `(String::new(), StatementKind::Other)`.
    ///
    /// # Multi-statement note
    ///
    /// [`litewire_translate::translate`] returns a `Vec` because one input
    /// can legitimately expand to several SQLite statements on the MySQL
    /// path: (a) multi-statement input text, and (b) `ALTER TABLE ... ADD
    /// {KEY|INDEX|UNIQUE}`, which expands into one `CREATE INDEX` per key
    /// plus an optional residual `ALTER TABLE`. This helper exists for the
    /// prepared-statement path (`COM_STMT_PREPARE`), which is
    /// single-statement by protocol definition, and keeps that path's
    /// historical first-result-only behavior. Text-protocol statements
    /// should go through [`Session::query`], which executes *all*
    /// translated statements -- and prepared statements are better served
    /// by [`Session::prepare`] / [`Session::execute_prepared`], which add
    /// the FOUND_ROWS session specials on top of this translation.
    ///
    /// # Errors
    ///
    /// Returns [`SessionError::Translate`] if the SQL cannot be parsed or
    /// contains unsupported constructs.
    pub fn translate_sql(&self, query: &str) -> Result<(String, StatementKind), SessionError> {
        let translated = translate_cached(&self.cache, query, self.dialect)?;

        let Some(result) = translated.first() else {
            return Ok((String::new(), StatementKind::Other));
        };

        match result {
            TranslateResult::Noop => Ok((String::new(), StatementKind::Other)),
            TranslateResult::Metadata(meta) => {
                let sql = meta.to_sqlite_sql_with(&self.session_vars());
                Ok((sql, StatementKind::Query))
            }
            // The cached entry is shared, so this clones the one
            // statement actually returned -- not every statement the
            // input expanded to.
            TranslateResult::Sql(sql) => {
                let kind = classify(sql);
                Ok((sql.clone(), kind))
            }
            // Executed by the session (see `prepare`); nothing to describe.
            TranslateResult::RebuildTable(_) => Ok((String::new(), StatementKind::Ddl)),
        }
    }

    /// Translate `sql` from the session dialect and execute it.
    ///
    /// Semantics (identical to the MySQL wire frontend's text protocol):
    ///
    /// * **No-ops** (`SET NAMES ...`, `LOCK TABLES`, ...) return
    ///   [`SessionResult::Ok`] with `noop = true` without touching the
    ///   backend. Empty input behaves the same way.
    /// * **Metadata queries** (`SHOW ...`, `DESCRIBE`,
    ///   `information_schema` selects) execute their SQLite emulation SQL
    ///   and return its rows.
    /// * **Transaction control** (`BEGIN`/`START TRANSACTION`, `COMMIT`,
    ///   `ROLLBACK`) executes against the backend and, on success, updates
    ///   [`Session::in_transaction`].
    /// * **Named-lock functions** (`GET_LOCK()`, `RELEASE_LOCK()`,
    ///   `RELEASE_ALL_LOCKS()`, `IS_FREE_LOCK()`, `IS_USED_LOCK()`) and the
    ///   `DO <expr>` statement are evaluated by the session — each call once,
    ///   in source order, through the connection's lock scope — and their
    ///   results substituted into the statement before it runs. See
    ///   [`litewire_translate::user_locks`] for the supported shapes.
    /// * When translation expands to **multiple statements** (see
    ///   [`Session::translate_sql`]), every statement is executed in order;
    ///   the first error stops execution and the result of the **last**
    ///   statement is returned.
    ///
    /// `params` bind to `?` placeholders in the translated SQL. Because a
    /// single placeholder list cannot be split across several statements,
    /// passing a non-empty `params` with input that expands to more than
    /// one statement is an error. (Metadata emulation SQL never contains
    /// placeholders; `params` are ignored on that path, as they always have
    /// been on the wire path.)
    ///
    /// # Errors
    ///
    /// [`SessionError::Translate`] on parse/translation failure,
    /// [`SessionError::Db`] with the mapped MySQL error triple when the
    /// backend rejects a statement.
    pub async fn query(
        &mut self,
        sql: &str,
        params: &[Value],
    ) -> Result<SessionResult, SessionError> {
        // A rebuild's foreign-key restore that could not be applied (it was
        // attempted inside a transaction) is retried here, and surfaces as an
        // error rather than leaving enforcement silently off.
        self.try_restore_fks().await?;

        // Named-lock calls and `DO` are session operations; one cheap scan
        // for the common case of a statement without them.
        if let Some(plan) = litewire_translate::user_locks::detect(sql, self.dialect) {
            let plan = plan?;
            return user_locks::run(self, &plan, params).await;
        }

        // `SET [SESSION] sql_mode = ...` is recorded so `SELECT @@sql_mode`
        // reads it back.
        if self.dialect == Dialect::MySQL
            && let Some(set) = detect_set_sql_mode(sql)
        {
            return self.set_sql_mode(&set, params).await;
        }

        // PostgreSQL `SET <guc>` is recorded and `SHOW <guc>` answered from
        // the record (see [`Session::apply_guc`]).
        if self.dialect == Dialect::PostgreSQL
            && let Some(effect) = self.apply_guc(sql)
        {
            return match effect {
                GucEffect::Applied => Ok(SessionResult::Ok(self.ok(0, 0, true))),
                GucEffect::Show(select) => Box::pin(self.query(&select, &[])).await,
            };
        }

        // A bare `SELECT FOUND_ROWS()` is answered from session state and
        // never reaches the backend (see [`Session::found_rows`]).
        if let Some(column) = found_rows_select_column(sql, self.dialect) {
            return Ok(SessionResult::Rows(self.take_found_rows(column)));
        }

        // A bare `SELECT CONNECTION_ID()` is answered from the connection's
        // lock scope so it agrees with `IS_USED_LOCK()` (see
        // [`Session::connection_id_row`]).
        if let Some(column) = connection_id_select_column(sql, self.dialect) {
            return Ok(SessionResult::Rows(self.connection_id_row(column).await));
        }

        // `None` for everything but statements carrying SQL_CALC_FOUND_ROWS
        // (one allocation-free scan) -- non-calc queries pay no extra work.
        let count_sql = calc_found_rows_count_sql(sql, self.dialect);

        let translated = translate_cached(&self.cache, sql, self.dialect)?;

        if translated.len() > 1 && !params.is_empty() {
            return Err(SessionError::Translate(TranslateError::Unsupported(
                "parameters cannot be bound to a statement that expands to multiple \
                 SQLite statements"
                    .to_string(),
            )));
        }

        self.run_results(&translated, params, count_sql).await
    }

    /// Turn foreign-key enforcement off for the duration of **one** table
    /// rebuild.
    ///
    /// A rebuild drops and recreates the table, which with foreign keys
    /// enforced would cascade-delete (or be blocked by) the rows of every table
    /// that references it, so SQLite's rebuild procedure turns enforcement off
    /// first. `PRAGMA foreign_keys` is silently ignored once a transaction or
    /// savepoint is open, so this must run *immediately before* the rebuild's
    /// own savepoint/transaction is opened and is skipped (returns `false`)
    /// whenever one is already open -- the client's own transaction, or the
    /// `litewire_ddl` savepoint of an enclosing rebuild batch. The check is made
    /// at this moment, not once per packet, because a packet such as
    /// `BEGIN; ALTER TABLE ...` changes `in_transaction` part-way through.
    ///
    /// Returns `true` when enforcement *was on and has been switched off*; the
    /// caller must then call [`Session::finish_fk_suspend`] on every exit path.
    /// `false` means there is nothing to undo (Turso does not enforce foreign
    /// keys, enforcement was already off, or it cannot be changed here).
    async fn suspend_foreign_keys(&mut self) -> Result<bool, SessionError> {
        if self.in_transaction || self.in_managed_savepoint {
            return Ok(false);
        }
        // A restore that failed earlier must succeed before it is suspended
        // again, or "was on" would be misread as "was off".
        self.try_restore_fks().await?;
        let prior = self
            .conn
            .set_foreign_keys(false)
            .await
            .map_err(map_backend_err)?;
        self.fks_suspended = prior == Some(true);
        if self.fks_suspended {
            self.fk_restore_pending = true;
        }
        Ok(self.fks_suspended)
    }

    /// Re-enable foreign-key enforcement if a rebuild switched it off and it has
    /// not been restored yet.
    ///
    /// The restore is sticky: while it cannot be applied (a transaction is
    /// open) `fk_restore_pending` stays set, it is retried at the top of every
    /// later statement and after `COMMIT`/`ROLLBACK`, and the error is returned
    /// to the client rather than leaving enforcement silently off.
    async fn try_restore_fks(&mut self) -> Result<(), SessionError> {
        if !self.fk_restore_pending || self.in_transaction || self.in_managed_savepoint {
            return Ok(());
        }
        match self.conn.set_foreign_keys(true).await {
            Ok(_) => {
                self.fk_restore_pending = false;
                Ok(())
            }
            Err(e) => {
                tracing::warn!(error = %e, "could not restore foreign-key enforcement after a table rebuild");
                let mut err = map_backend_err(e);
                if let SessionError::Db { message, .. } = &mut err {
                    *message = format!(
                        "foreign-key enforcement could not be restored after a table rebuild: {message}"
                    );
                }
                Err(err)
            }
        }
    }

    /// End a rebuild's suspension: restore enforcement and fold a failed
    /// restore into the result. A failed rebuild's own error wins.
    async fn finish_fk_suspend(
        &mut self,
        suspended: bool,
        outcome: Result<SessionResult, SessionError>,
    ) -> Result<SessionResult, SessionError> {
        if !suspended {
            return outcome;
        }
        self.fks_suspended = false;
        let restored = self.try_restore_fks().await;
        match (outcome, restored) {
            (Ok(v), Ok(())) => Ok(v),
            (Ok(_), Err(e)) | (Err(e), _) => Err(e),
        }
    }
    /// Execute already-translated statements: the overlay-atomic batch path or
    /// the plain statement-by-statement path.
    async fn run_results(
        &mut self,
        translated: &[TranslateResult],
        params: &[Value],
        count_sql: Option<String>,
    ) -> Result<SessionResult, SessionError> {
        // A DDL statement and the type-fidelity overlay writes translated for
        // it must commit or roll back together, so the overlay can never end
        // up out of step with the schema. When the batch carries overlay
        // writes, run it inside a savepoint and return the DDL's result rather
        // than an overlay INSERT's affected-row count.
        if translated.iter().any(is_overlay_write_result) {
            let last = self.run_batch_atomically(translated, params).await?;
            // Overlay batches are DDL; they never carry SQL_CALC_FOUND_ROWS.
            return Ok(last);
        }

        // Empty input (zero statements) returns OK, as the wire path does.
        let mut last = SessionResult::Ok(self.ok(0, 0, true));

        for result in translated.iter() {
            last = self.dispatch(result, params).await?;
        }

        if let (Some(count_sql), SessionResult::Rows(_)) = (count_sql, &last) {
            self.store_calc_found_rows(&count_sql, params).await;
        }

        Ok(last)
    }

    /// Run a burst of **already-final, parameter-free** statements on this
    /// session's own backend connection, in source order, stopping at the
    /// first error. Thin wrapper over [`BackendConn::exec_batch`] that keeps
    /// the connection encapsulated.
    ///
    /// Unlike [`Session::query`] this does **not** translate, split, or track
    /// transaction state: the caller supplies the final statements (e.g. a
    /// forwarding caller that has already translated and validated a pure-write
    /// burst) and the session runs them verbatim. Keeping them on the session's
    /// pinned connection is the point — a following `last_insert_rowid()` /
    /// `changes()` issued through this same session observes the batch, which a
    /// throw-away per-batch connection would not.
    ///
    /// It is the caller's responsibility to only pass a burst for which running
    /// it as one batch is observably identical to running each statement
    /// through [`Session::query`]: no parameters, no transaction control, no
    /// row-returning or session-special statements. The session's own
    /// `in_transaction` flag is neither read nor updated here.
    ///
    /// The error is the raw [`BackendError`] (not a [`SessionError`]), because
    /// no translation or MySQL-code mapping is performed on this path; the
    /// caller maps it as it sees fit.
    ///
    /// # Errors
    ///
    /// Returns the failing statement's [`BackendError`]; statements before it
    /// have already executed and autocommitted on this connection.
    pub async fn exec_batch(
        &self,
        statements: &[String],
    ) -> Result<Vec<ExecuteResult>, BackendError> {
        self.conn.exec_batch(statements).await
    }

    /// The value PostgreSQL parameter `name` currently holds on this session:
    /// what `SET` last recorded, else its built-in default. `None` for a name
    /// that is neither set nor built in.
    #[must_use]
    pub fn guc(&self, name: &str) -> Option<&str> {
        let key = name.to_ascii_lowercase();
        self.gucs
            .get(&key)
            .map(String::as_str)
            .or_else(|| pg_guc::lookup(&key).map(|g| g.default))
    }

    /// Handle `sql` if it is a single PostgreSQL parameter statement
    /// (`SET <guc> TO ...`, `SET TIME ZONE ...`, `RESET`, `DISCARD ALL`,
    /// `SHOW <guc>`); `None` for anything else.
    ///
    /// `SET` records the value (`DEFAULT` / `RESET` forget it) and changes
    /// nothing in the backend -- SQLite has no such parameters, and a driver
    /// only needs the statement accepted and the value readable. `SHOW` yields
    /// the `SELECT` that answers it from the record, or from the built-in
    /// default.
    ///
    /// Wire frontends that execute through [`Session::conn`] rather than
    /// [`Session::query`] call this directly before translating.
    pub fn apply_guc(&mut self, sql: &str) -> Option<GucEffect> {
        let stmt = pg_guc::parse(sql)?;
        let effect = self.guc_effect(&stmt)?;
        match stmt {
            GucStatement::Set { name, value } => match value {
                Some(v) => {
                    self.gucs.insert(name, v);
                }
                None => {
                    self.gucs.remove(&name);
                }
            },
            GucStatement::ResetAll => self.gucs.clear(),
            GucStatement::Ignored | GucStatement::Show { .. } => {}
        }
        Some(effect)
    }

    /// What [`Session::apply_guc`] would answer for `sql`, without changing the
    /// session. A wire frontend classifies at Parse/Describe time with this, so
    /// a prepared-but-never-executed `SET` does not take effect.
    #[must_use]
    pub fn peek_guc(&self, sql: &str) -> Option<GucEffect> {
        self.guc_effect(&pg_guc::parse(sql)?)
    }

    fn guc_effect(&self, stmt: &GucStatement) -> Option<GucEffect> {
        match stmt {
            GucStatement::Show { name } => {
                let recorded = self.gucs.get(name).map(String::as_str);
                pg_guc::show_sql(name, recorded).map(GucEffect::Show)
            }
            _ => Some(GucEffect::Applied),
        }
    }

    /// The session `sql_mode`: what `SELECT @@sql_mode` reports. Empty
    /// until the client sets one.
    #[must_use]
    pub fn sql_mode(&self) -> &str {
        self.sql_mode.as_deref().unwrap_or(DEFAULT_SQL_MODE)
    }

    /// Per-session values metadata answers depend on.
    fn session_vars(&self) -> SessionVars<'_> {
        SessionVars {
            sql_mode: self.sql_mode.as_deref(),
        }
    }

    /// Apply a `SET ... sql_mode = ...`.
    ///
    /// The mode is recorded and read back; litewire enforces none of the
    /// modes (see [`DEFAULT_SQL_MODE`]), so setting a checking mode logs a
    /// warning once per change. `SET GLOBAL` changes nothing observable on
    /// this connection, as on MySQL. An expression value is evaluated with
    /// the current mode substituted for `@@sql_mode`.
    async fn set_sql_mode(
        &mut self,
        set: &SetSqlMode,
        params: &[Value],
    ) -> Result<SessionResult, SessionError> {
        let value = match &set.value {
            SqlModeValue::Literal(s) => Some(s.clone()),
            SqlModeValue::Default => None,
            SqlModeValue::Expression(_) => {
                let Some(select) = set.evaluation_sql(self.sql_mode()) else {
                    return Err(SessionError::Translate(TranslateError::Unsupported(
                        "unsupported sql_mode expression".into(),
                    )));
                };
                let result = Box::pin(self.query(&select, params)).await?;
                let SessionResult::Rows(rs) = result else {
                    return Err(SessionError::Translate(TranslateError::Unsupported(
                        "sql_mode expression produced no value".into(),
                    )));
                };
                match rs.rows.first().and_then(|r| r.first()) {
                    Some(Value::Text(s)) => Some(
                        s.split(',')
                            .map(|m| m.trim().to_ascii_uppercase())
                            .filter(|m| !m.is_empty())
                            .collect::<Vec<_>>()
                            .join(","),
                    ),
                    Some(Value::Null) | None => {
                        return Err(SessionError::Translate(TranslateError::Unsupported(
                            "sql_mode cannot be set to NULL".into(),
                        )));
                    }
                    Some(other) => Some(other.to_string().to_ascii_uppercase()),
                }
            }
        };
        if set.global {
            tracing::debug!("SET GLOBAL sql_mode: no-op (litewire's default sql_mode is fixed)");
        } else {
            if let Some(mode) = &value
                && !mode.is_empty()
            {
                tracing::warn!(
                    sql_mode = %mode,
                    "sql_mode recorded for @@sql_mode but not enforced by litewire"
                );
            }
            self.sql_mode = value;
        }
        Ok(SessionResult::Ok(self.ok(0, 0, true)))
    }

    /// Build the one-row result set for `SELECT FOUND_ROWS()` and update
    /// the stored value to 1 (the `FOUND_ROWS` query itself returns one
    /// row, which is what a subsequent call reports on MySQL too).
    fn take_found_rows(&mut self, column: String) -> ResultSet {
        let n = self.found_rows;
        self.found_rows = 1;
        ResultSet {
            columns: vec![Column {
                name: column,
                decltype: Some("INTEGER".to_string()),
            }],
            rows: vec![vec![Value::Integer(i64::try_from(n).unwrap_or(i64::MAX))]],
        }
    }

    /// Build the one-row result set for `SELECT CONNECTION_ID()`.
    ///
    /// The id is the connection's lock-session id, fetched through the same
    /// path `IS_USED_LOCK()` uses ([`UserLockOp::ConnectionId`]), so the two
    /// agree — including when the backend forwards lock operations to the
    /// session's real home on another node (issue ephpm#657).
    ///
    /// When the connection has no lock scope (or the backend refuses, as a
    /// clustered replica does), there is no stable per-connection id, so this
    /// reports `0` — the value the stateless `CONNECTION_ID()` rewrite has
    /// always produced, and the value `IS_USED_LOCK()` is likewise unable to
    /// report there. It never fails the query: `CONNECTION_ID()` is a
    /// diagnostic the client expects always to answer.
    async fn connection_id_row(&mut self, column: String) -> ResultSet {
        let id = match self.conn.user_lock(&UserLockOp::ConnectionId).await {
            Ok(reply) => reply.unwrap_or(0),
            Err(e) => {
                tracing::debug!("CONNECTION_ID has no stable id on this connection: {e}");
                0
            }
        };
        ResultSet {
            columns: vec![Column {
                name: column,
                decltype: Some("INTEGER".to_string()),
            }],
            rows: vec![vec![Value::Integer(id)]],
        }
    }

    /// Run the derived `COUNT(*)` statement for a `SQL_CALC_FOUND_ROWS`
    /// query and store the total. Best-effort: the main statement already
    /// succeeded, so a failure here logs and keeps the fallback value (the
    /// returned-row count) rather than failing the whole query.
    async fn store_calc_found_rows(&mut self, count_sql: &str, params: &[Value]) {
        match self.conn.query(count_sql, params).await {
            Ok(rs) => {
                if let Some(Value::Integer(n)) = rs.rows.first().and_then(|row| row.first()) {
                    self.found_rows = u64::try_from(*n).unwrap_or(0);
                }
            }
            Err(e) => {
                tracing::warn!(sql = %count_sql, "SQL_CALC_FOUND_ROWS count query failed: {e}");
            }
        }
    }

    /// Create the type-fidelity overlay tables (`_litewire_columns`,
    /// `_litewire_tables`) on this session's connection if they do not already
    /// exist. Idempotent and once-per-session: a guard flag makes every call
    /// after the first a no-op, and the DDL itself is `CREATE TABLE IF NOT
    /// EXISTS`.
    ///
    /// The catalog views every frontend substitutes for a client's schema
    /// introspection (`information_schema.*`, `SHOW [FULL] COLUMNS`,
    /// `DESCRIBE`, and the Postgres/TDS equivalents) LEFT JOIN the overlay so a
    /// declared type survives a backend pragma that drops it (Turso reports
    /// `char` for `char(36)`). The join target must therefore exist even on a
    /// database that never captured a width-bearing column — a fresh database,
    /// or one that predates the overlay. Not scoped to a dialect: the
    /// substitution runs for every frontend, so a Postgres or TDS client's
    /// catalog query references the overlay too and must find it. The overlay
    /// DDL is plain SQLite.
    ///
    /// Wire frontends that reach the backend through a path *other* than
    /// [`Session::run_translated`] — e.g. describing a prepared statement via
    /// the public [`Session::conn`] escape hatch — must call this first so the
    /// backend can parse a catalog query that joins the overlay.
    ///
    /// # Errors
    ///
    /// Returns [`SessionError::Db`] if the backend rejects the overlay DDL.
    pub async fn ensure_overlay(&mut self) -> Result<(), SessionError> {
        if self.overlay_ready {
            return Ok(());
        }
        for ddl in litewire_translate::overlay::create_overlay_tables() {
            self.conn
                .execute(&ddl, &[])
                .await
                .map_err(map_backend_err)?;
        }
        self.overlay_ready = true;
        Ok(())
    }

    /// Execute one already-translated SQLite statement of a known
    /// [`StatementKind`], updating transaction state for
    /// [`StatementKind::Transaction`] statements.
    ///
    /// This is the prepared-statement execution path: the MySQL frontend
    /// translates at `COM_STMT_PREPARE` time via [`Session::translate_sql`]
    /// and replays the cached SQL here on every `COM_STMT_EXECUTE`.
    ///
    /// Transaction-control statements execute without parameters (they
    /// take none), matching the wire frontend's historical behavior.
    ///
    /// # Errors
    ///
    /// Returns [`SessionError::Db`] with the mapped MySQL error triple when
    /// the backend rejects the statement.
    pub async fn run_translated(
        &mut self,
        sql: &str,
        kind: StatementKind,
        params: &[Value],
    ) -> Result<SessionResult, SessionError> {
        match kind {
            StatementKind::Query => {
                // A catalog view that LEFT JOINs the type-fidelity overlay
                // (`information_schema.*`, `SHOW [FULL] COLUMNS`, `SHOW
                // CREATE`, and the Postgres/TDS equivalents) needs the overlay
                // tables to exist even on a database that never captured a
                // width-bearing column. Create them lazily, only when the
                // translated statement actually names the overlay, so an
                // ordinary query (and anything that perturbs the backend by
                // writing, e.g. `ATTACH`/DDL) is untouched. Not scoped to a
                // dialect: the substitution runs for every frontend.
                if litewire_translate::overlay::references_overlay(sql) {
                    self.ensure_overlay().await?;
                }
                let rs = self
                    .conn
                    .query(sql, params)
                    .await
                    .map_err(map_backend_err)?;
                // MySQL's FOUND_ROWS() reports the most recent SELECT's
                // returned-row count when it carried no
                // SQL_CALC_FOUND_ROWS hint; callers handling the hint
                // (query / execute_prepared) overwrite this afterwards.
                self.found_rows = u64::try_from(rs.rows.len()).unwrap_or(u64::MAX);
                Ok(SessionResult::Rows(rs))
            }
            StatementKind::Transaction => {
                let upper = sql.trim().to_ascii_uppercase();
                if let Err(e) = self.conn.execute(sql, &[]).await {
                    // MySQL answers COMMIT / ROLLBACK outside a transaction
                    // with OK (`mysqli_rollback()` after a failed statement
                    // is a common error path); SQLite errors. Only that
                    // exact case is absorbed.
                    let bare_end = self.dialect == Dialect::MySQL
                        && (upper == "COMMIT" || upper == "ROLLBACK");
                    if bare_end && e.to_string().contains("no transaction is active") {
                        self.in_transaction = false;
                        return Ok(SessionResult::Ok(self.ok(0, 0, false)));
                    }
                    return Err(map_backend_err(e));
                }
                // Update state only after the backend accepted the
                // statement -- a failed COMMIT must not clear the flag.
                if upper.starts_with("BEGIN") || upper.starts_with("START") {
                    self.in_transaction = true;
                } else if upper.starts_with("COMMIT") || upper.starts_with("ROLLBACK") {
                    self.in_transaction = false;
                    // A rebuild inside this transaction could not restore
                    // foreign keys; now that it has ended, try again (a failure
                    // resurfaces on the next statement).
                    let _ = self.try_restore_fks().await;
                }
                Ok(SessionResult::Ok(self.ok(0, 0, false)))
            }
            _ => {
                let r = self
                    .conn
                    .execute(sql, params)
                    .await
                    .map_err(map_backend_err)?;
                // last_insert_rowid comes back as i64 -- clamp negatives
                // (should never happen; SQLite rowids are always >= 1 for a
                // real insert) to 0 rather than reinterpret via `as u64`.
                let last_id: u64 = r
                    .last_insert_rowid
                    .and_then(|v| u64::try_from(v.max(0)).ok())
                    .unwrap_or(0);
                Ok(SessionResult::Ok(self.ok(r.affected_rows, last_id, false)))
            }
        }
    }

    /// Prepare `query` for repeated execution via
    /// [`Session::execute_prepared`].
    ///
    /// This is [`Session::translate_sql`] plus detection of the
    /// `FOUND_ROWS` specials, so prepared `SELECT FOUND_ROWS()` and
    /// `SELECT SQL_CALC_FOUND_ROWS ...` statements behave exactly like
    /// their text-protocol counterparts. Wire frontends should prefer this
    /// pair over the raw translate/run methods.
    ///
    /// # Errors
    ///
    /// Returns [`SessionError::Translate`] if the SQL cannot be parsed or
    /// contains unsupported constructs.
    pub fn prepare(&self, query: &str) -> Result<Prepared, SessionError> {
        if let Some(plan) = litewire_translate::user_locks::detect(query, self.dialect) {
            let plan = plan?;
            // A shim with every call answered `0`, good enough to describe
            // the result columns; execution re-evaluates the original text
            // with the parameters bound at that time.
            let shim = vec![LockValue::Int(0); plan.calls.len()];
            let sqlite_sql = plan.to_sqlite(&shim)?;
            let kind = if plan.is_do {
                StatementKind::Other
            } else {
                StatementKind::Query
            };
            return Ok(Prepared {
                sqlite_sql,
                kind,
                special: Some(PreparedSpecial::UserLocks {
                    mysql_sql: query.to_string(),
                    placeholder_count: plan.placeholder_count,
                }),
            });
        }

        if self.dialect == Dialect::MySQL
            && let Some(set) = detect_set_sql_mode(query)
        {
            let placeholder_count = match &set.value {
                SqlModeValue::Expression(e) => litewire_translate::metadata::count_placeholders(e),
                _ => 0,
            };
            return Ok(Prepared {
                sqlite_sql: String::new(),
                kind: StatementKind::Other,
                special: Some(PreparedSpecial::Requery {
                    mysql_sql: query.to_string(),
                    placeholder_count,
                }),
            });
        }

        if let Some(column) = found_rows_select_column(query, self.dialect) {
            // A valid SQLite equivalent so callers can describe columns
            // and count placeholders; execute_prepared never runs it.
            let sqlite_sql = format!("SELECT abs(0) AS \"{}\"", column.replace('"', "\"\""));
            return Ok(Prepared {
                sqlite_sql,
                kind: StatementKind::Query,
                special: Some(PreparedSpecial::FoundRows { column }),
            });
        }

        if let Some(column) = connection_id_select_column(query, self.dialect) {
            // Describable shim, never executed — the real id comes from the
            // connection at execute time (see execute_prepared).
            let sqlite_sql = format!("SELECT abs(0) AS \"{}\"", column.replace('"', "\"\""));
            return Ok(Prepared {
                sqlite_sql,
                kind: StatementKind::Query,
                special: Some(PreparedSpecial::ConnectionId { column }),
            });
        }

        // An ALTER that rebuilds a table runs through the session.
        let translated = translate_cached(&self.cache, query, self.dialect)?;
        if translated
            .iter()
            .any(|r| matches!(r, TranslateResult::RebuildTable(_)))
        {
            return Ok(Prepared {
                sqlite_sql: String::new(),
                kind: StatementKind::Ddl,
                special: Some(PreparedSpecial::Requery {
                    mysql_sql: query.to_string(),
                    placeholder_count: litewire_translate::metadata::count_placeholders(query),
                }),
            });
        }

        let (sqlite_sql, kind) = self.translate_sql(query)?;
        let special = calc_found_rows_count_sql(query, self.dialect)
            .map(|count_sql| PreparedSpecial::CalcFoundRows { count_sql });
        Ok(Prepared {
            sqlite_sql,
            kind,
            special,
        })
    }

    /// Run a [`ColumnRebuild`]: read the table's definition and dependents
    /// from `sqlite_master`, then create-copy-drop-rename inside one
    /// transaction (a savepoint when the client already has one open, as
    /// MySQL's implicit commit would otherwise end it).
    async fn rebuild_table(&mut self, plan: &ColumnRebuild) -> Result<SessionResult, SessionError> {
        let table = Value::Text(plan.table.clone());
        let rs = self
            .conn
            .query(
                "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?1 COLLATE NOCASE",
                std::slice::from_ref(&table),
            )
            .await
            .map_err(map_backend_err)?;
        let Some(Value::Text(table_sql)) = rs.rows.first().and_then(|r| r.first()).cloned() else {
            let mapped = error_map::classify(&format!("no such table: {}", plan.table));
            return Err(SessionError::Db {
                code: mapped.code,
                sqlstate: mapped.sqlstate,
                message: format!("Table '{}' doesn't exist", plan.table),
            });
        };
        let deps = self
            .conn
            .query(
                "SELECT sql FROM sqlite_master WHERE type IN ('index', 'trigger') \
                 AND tbl_name = ?1 COLLATE NOCASE AND sql IS NOT NULL ORDER BY rowid",
                &[table],
            )
            .await
            .map_err(map_backend_err)?;
        let dependents: Vec<String> = deps
            .rows
            .iter()
            .filter_map(|r| match r.first() {
                Some(Value::Text(s)) => Some(s.clone()),
                _ => None,
            })
            .collect();
        let stmts = plan.statements(&table_sql, &dependents)?;

        // A savepoint when a transaction is already live — the client's own, or
        // the `litewire_ddl` one `run_batch_atomically` opened around this
        // rebuild and its overlay writes — since `BEGIN` cannot nest; otherwise
        // a plain transaction.
        let nested = self.in_transaction || self.in_managed_savepoint;
        let (open, commit, rollback) = if nested {
            (
                "SAVEPOINT litewire_rebuild",
                "RELEASE SAVEPOINT litewire_rebuild",
                "ROLLBACK TO SAVEPOINT litewire_rebuild",
            )
        } else {
            ("BEGIN", "COMMIT", "ROLLBACK")
        };
        self.conn
            .execute(open, &[])
            .await
            .map_err(map_backend_err)?;
        for s in &stmts {
            if let Err(e) = self.conn.execute(s, &[]).await {
                self.abort_rebuild(rollback, nested).await;
                return Err(map_backend_err(e));
            }
        }
        // Enforcement was off for the rebuild: re-check the rebuilt table's own
        // foreign keys (as SQLite's rebuild procedure prescribes) so an
        // `ADD CONSTRAINT` over orphaned rows still fails instead of landing.
        if self.fks_suspended {
            let quoted = plan.table.replace('"', "\"\"");
            let violated = match self
                .conn
                .query(&format!("PRAGMA foreign_key_check(\"{quoted}\")"), &[])
                .await
            {
                Ok(rs) => !rs.rows.is_empty(),
                Err(e) => {
                    self.abort_rebuild(rollback, nested).await;
                    return Err(map_backend_err(e));
                }
            };
            if violated {
                self.abort_rebuild(rollback, nested).await;
                let mapped = error_map::classify("FOREIGN KEY constraint failed");
                return Err(SessionError::Db {
                    code: mapped.code,
                    sqlstate: mapped.sqlstate,
                    message: format!(
                        "Cannot rebuild table '{}': existing rows violate a foreign key constraint",
                        plan.table
                    ),
                });
            }
        }
        if let Err(e) = self.conn.execute(commit, &[]).await {
            self.abort_rebuild(rollback, nested).await;
            return Err(map_backend_err(e));
        }
        tracing::debug!(table = %plan.table, statements = stmts.len(), "ALTER TABLE: table rebuilt");
        Ok(SessionResult::Ok(self.ok(0, 0, false)))
    }

    /// Undo a failed rebuild: roll back, and release the savepoint when the
    /// rebuild ran inside one.
    async fn abort_rebuild(&self, rollback: &str, nested: bool) {
        let _ = self.conn.execute(rollback, &[]).await;
        if nested {
            let _ = self
                .conn
                .execute("RELEASE SAVEPOINT litewire_rebuild", &[])
                .await;
        }
    }

    /// Execute a [`Prepared`] statement.
    ///
    /// Semantics match the text-protocol path statement-for-statement:
    /// no-ops return OK without touching the backend, `SELECT
    /// FOUND_ROWS()` is answered from session state, and a statement
    /// prepared with `SQL_CALC_FOUND_ROWS` triggers the extra `COUNT(*)`
    /// round trip that feeds [`Session::found_rows`].
    ///
    /// # Errors
    ///
    /// Returns [`SessionError::Db`] with the mapped MySQL error triple when
    /// the backend rejects the statement.
    pub async fn execute_prepared(
        &mut self,
        stmt: &Prepared,
        params: &[Value],
    ) -> Result<SessionResult, SessionError> {
        self.try_restore_fks().await?;
        match &stmt.special {
            Some(PreparedSpecial::FoundRows { column }) => {
                let column = column.clone();
                return Ok(SessionResult::Rows(self.take_found_rows(column)));
            }
            Some(PreparedSpecial::ConnectionId { column }) => {
                let column = column.clone();
                return Ok(SessionResult::Rows(self.connection_id_row(column).await));
            }
            // Re-evaluated from the original text: the lock calls' results
            // depend on the parameters bound to *this* execution.
            Some(
                PreparedSpecial::UserLocks { mysql_sql, .. }
                | PreparedSpecial::Requery { mysql_sql, .. },
            ) => {
                let sql = mysql_sql.clone();
                return self.query(&sql, params).await;
            }
            Some(PreparedSpecial::CalcFoundRows { .. }) | None => {}
        }

        // Noop statements (empty SQL from SET NAMES etc.).
        if stmt.sqlite_sql.is_empty() {
            return Ok(SessionResult::Ok(self.ok(0, 0, true)));
        }

        let result = self
            .run_translated(&stmt.sqlite_sql, stmt.kind, params)
            .await?;

        if let (Some(PreparedSpecial::CalcFoundRows { count_sql }), SessionResult::Rows(_)) =
            (&stmt.special, &result)
        {
            self.store_calc_found_rows(count_sql, params).await;
        }

        Ok(result)
    }

    /// Run `op` on this session's lock scope, tracking the held state.
    ///
    /// Embedders that drive a `Session` directly use this for the same
    /// operations the SQL functions perform, without composing a statement.
    ///
    /// # Errors
    ///
    /// Returns [`SessionError::Db`] when the connection has no lock scope or
    /// cannot reach it.
    pub async fn user_lock(&mut self, op: &UserLockOp) -> Result<UserLockReply, SessionError> {
        let reply = self.conn.user_lock(op).await.map_err(map_backend_err)?;
        self.note_user_lock(op, reply);
        Ok(reply)
    }

    /// Execute a single [`TranslateResult`].
    ///
    /// Takes the result by reference: it is borrowed straight out of the
    /// shared [`TranslateCache`] entry, so nothing on this path copies the
    /// translated SQL.
    async fn dispatch(
        &mut self,
        result: &TranslateResult,
        params: &[Value],
    ) -> Result<SessionResult, SessionError> {
        match result {
            TranslateResult::Noop => Ok(SessionResult::Ok(self.ok(0, 0, true))),
            TranslateResult::Metadata(meta) => {
                // Metadata emulation SQL never contains placeholders; the
                // wire frontend has always executed it with no parameters.
                let sql = meta.to_sqlite_sql_with(&self.session_vars());
                self.run_translated(&sql, StatementKind::Query, &[]).await
            }
            TranslateResult::RebuildTable(plan) => {
                // Plain (non-overlay) rebuild: suspend FKs for exactly this
                // rebuild. Inside a `run_batch_atomically` savepoint or the
                // client's transaction this is a no-op (the batch handles it).
                let suspended = self.suspend_foreign_keys().await?;
                let outcome = self.rebuild_table(plan).await;
                self.finish_fk_suspend(suspended, outcome).await
            }
            TranslateResult::Sql(sql) => {
                let kind = classify(sql);
                match (
                    self.run_translated(sql, kind, params).await,
                    dropped_index_name(sql),
                ) {
                    (Err(SessionError::Db { message, .. }), Some(mangled))
                        if message.to_ascii_lowercase().contains("no such index") =>
                    {
                        self.drop_legacy_index(mangled, message).await
                    }
                    (other, _) => other,
                }
            }
        }
    }

    /// Run a translated batch of a DDL statement plus the overlay writes
    /// generated for it as one atomic unit, inside the `litewire_ddl`
    /// savepoint (like [`Session::rebuild_table`]). A savepoint is used rather
    /// than `BEGIN` so it nests whether or not the client already has an
    /// explicit transaction open; SQLite starts a transaction for a top-level
    /// savepoint and the matching `RELEASE` commits it.
    ///
    /// Returns the result of the last non-overlay statement — the DDL — so the
    /// caller sees the DDL's affected-row count (0), not an overlay INSERT's.
    /// On any failure the savepoint is rolled back and released, leaving the
    /// schema and overlay both unchanged.
    async fn run_batch_atomically(
        &mut self,
        results: &[TranslateResult],
        params: &[Value],
    ) -> Result<SessionResult, SessionError> {
        // Suspend FKs for a rebuild in this batch *before* the savepoint opens
        // (the pragma is ignored once it is), judged against the transaction
        // state at this moment. Hrana's `set_foreign_keys` is still the trait's
        // no-op default, so the cascade data-loss bug remains on that backend
        // pending a follow-up.
        let suspended = if results
            .iter()
            .any(|r| matches!(r, TranslateResult::RebuildTable(_)))
        {
            self.suspend_foreign_keys().await?
        } else {
            false
        };
        let outcome = self.run_batch_in_savepoint(results, params).await;
        self.finish_fk_suspend(suspended, outcome).await
    }

    /// The savepoint-wrapped body of [`Session::run_batch_atomically`].
    async fn run_batch_in_savepoint(
        &mut self,
        results: &[TranslateResult],
        params: &[Value],
    ) -> Result<SessionResult, SessionError> {
        self.conn
            .execute("SAVEPOINT litewire_ddl", &[])
            .await
            .map_err(map_backend_err)?;
        self.in_managed_savepoint = true;

        let mut primary: Option<SessionResult> = None;
        for result in results {
            match self.dispatch(result, params).await {
                Ok(r) => {
                    if !is_overlay_write_result(result) {
                        primary = Some(r);
                    }
                }
                Err(e) => {
                    self.in_managed_savepoint = false;
                    let _ = self
                        .conn
                        .execute("ROLLBACK TO SAVEPOINT litewire_ddl", &[])
                        .await;
                    let _ = self
                        .conn
                        .execute("RELEASE SAVEPOINT litewire_ddl", &[])
                        .await;
                    return Err(e);
                }
            }
        }

        self.in_managed_savepoint = false;
        if let Err(e) = self
            .conn
            .execute("RELEASE SAVEPOINT litewire_ddl", &[])
            .await
        {
            // A failed commit leaves the transaction open; undo it so the
            // caller's foreign-key restore can actually apply.
            let _ = self
                .conn
                .execute("ROLLBACK TO SAVEPOINT litewire_ddl", &[])
                .await;
            let _ = self
                .conn
                .execute("RELEASE SAVEPOINT litewire_ddl", &[])
                .await;
            return Err(map_backend_err(e));
        }
        Ok(primary.unwrap_or_else(|| SessionResult::Ok(self.ok(0, 0, false))))
    }

    /// Fallback for `DROP INDEX` of an index created before litewire scoped
    /// MySQL index names to their table.
    ///
    /// MySQL DDL now names the SQLite index `<table>__<name>`, and
    /// `DROP INDEX name ON t` drops `t__name`. An index an older litewire
    /// created under the bare name `name` is then not found; when exactly
    /// one index of table `t` is called `name` (the catalog row whose
    /// `tbl_name || '__' || name` is the scoped name), that one is dropped
    /// instead. Otherwise the original "no such index" error stands.
    async fn drop_legacy_index(
        &mut self,
        mangled: &str,
        message: String,
    ) -> Result<SessionResult, SessionError> {
        let not_found = || {
            let mapped = error_map::classify(&message);
            SessionError::Db {
                code: mapped.code,
                sqlstate: mapped.sqlstate,
                message: message.clone(),
            }
        };
        let lookup = self
            .conn
            .query(
                "SELECT name FROM sqlite_master WHERE type = 'index' \
                 AND (tbl_name || '__' || name) = ?1 COLLATE NOCASE",
                &[Value::Text(mangled.to_string())],
            )
            .await
            .map_err(|_| not_found())?;
        let [row] = lookup.rows.as_slice() else {
            return Err(not_found());
        };
        let Some(Value::Text(legacy)) = row.first() else {
            return Err(not_found());
        };
        let sql = format!("DROP INDEX \"{}\"", legacy.replace('"', "\"\""));
        tracing::debug!(%mangled, %legacy, "DROP INDEX: dropping pre-scoping index name");
        self.run_translated(&sql, StatementKind::Ddl, &[]).await
    }

    /// Build a [`SessionOk`] snapshot of the current transaction state.
    fn ok(&self, affected_rows: u64, last_insert_id: u64, noop: bool) -> SessionOk {
        SessionOk {
            affected_rows,
            last_insert_id,
            in_transaction: self.in_transaction,
            noop,
        }
    }
}

/// Map a backend error to [`SessionError::Db`] via [`error_map::classify`].
///
/// The classified message is the error's Display output, exactly what the
/// MySQL wire frontend has always forwarded to clients.
/// The scoped index name in a translator-emitted ``DROP INDEX `t__k` ``
/// (see `litewire_translate::mysql::sqlite_index_name`), if `sql` is one.
fn dropped_index_name(sql: &str) -> Option<&str> {
    let name = sql.strip_prefix("DROP INDEX `")?.strip_suffix('`')?;
    (name.contains(litewire_translate::mysql::INDEX_NAME_SEPARATOR) && !name.contains('`'))
        .then_some(name)
}

/// Is this translated result a type-fidelity overlay write (see
/// [`litewire_translate::overlay::is_overlay_write`])? Only a plain `Sql`
/// result can be one; a rebuild/metadata/no-op never is.
fn is_overlay_write_result(result: &TranslateResult) -> bool {
    matches!(result, TranslateResult::Sql(s) if litewire_translate::overlay::is_overlay_write(s))
}

fn map_backend_err(e: BackendError) -> SessionError {
    let mapped = error_map::classify(&e.to_string());
    SessionError::Db {
        code: mapped.code,
        sqlstate: mapped.sqlstate,
        message: mapped.message,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use litewire_backend::{Column, ExecuteResult, Rusqlite, SharedBackend};

    use super::*;

    async fn memory_session() -> Session {
        let backend = Arc::new(Rusqlite::memory().unwrap()) as SharedBackend;
        let conn = backend.connect().await.unwrap();
        Session::new(conn, Dialect::MySQL)
    }

    fn rows(result: SessionResult) -> ResultSet {
        match result {
            SessionResult::Rows(rs) => rs,
            SessionResult::Ok(ok) => panic!("expected rows, got OK: {ok:?}"),
        }
    }

    fn ok(result: SessionResult) -> SessionOk {
        match result {
            SessionResult::Ok(ok) => ok,
            SessionResult::Rows(rs) => panic!("expected OK, got rows: {rs:?}"),
        }
    }

    // ── A counting backend conn: proves no-ops never reach the backend ────

    #[derive(Default)]
    struct CountingConn {
        queries: AtomicUsize,
        executes: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl BackendConn for CountingConn {
        async fn query(&self, _sql: &str, _params: &[Value]) -> Result<ResultSet, BackendError> {
            self.queries.fetch_add(1, Ordering::SeqCst);
            Ok(ResultSet {
                columns: vec![],
                rows: vec![],
            })
        }

        async fn execute(
            &self,
            _sql: &str,
            _params: &[Value],
        ) -> Result<ExecuteResult, BackendError> {
            self.executes.fetch_add(1, Ordering::SeqCst);
            Ok(ExecuteResult {
                affected_rows: 0,
                last_insert_rowid: None,
            })
        }

        async fn describe_columns(&self, _sql: &str) -> Result<Vec<Column>, BackendError> {
            Ok(vec![])
        }
    }

    // ── PostgreSQL parameters ──────────────────────────────────────────────

    async fn pg_session() -> Session {
        let backend = Arc::new(Rusqlite::memory().unwrap()) as SharedBackend;
        let conn = backend.connect().await.unwrap();
        Session::new(conn, Dialect::PostgreSQL)
    }

    #[tokio::test]
    async fn pg_set_is_recorded_and_show_reads_it_back() {
        let mut s = pg_session().await;
        assert_eq!(s.guc("TimeZone"), Some("UTC"), "built-in default");
        assert_eq!(s.guc("nope"), None);

        assert!(ok(s.query("SET TIME ZONE 'Asia/Tokyo'", &[]).await.unwrap()).noop);
        assert_eq!(s.guc("timezone"), Some("Asia/Tokyo"));
        let rs = rows(s.query("SHOW TIME ZONE", &[]).await.unwrap());
        assert_eq!(rs.columns[0].name, "TimeZone");
        assert_eq!(rs.rows, vec![vec![Value::Text("Asia/Tokyo".into())]]);

        // Custom (dotted) settings are kept too.
        ok(s.query("SET myapp.tenant = 'acme'", &[]).await.unwrap());
        assert_eq!(s.guc("myapp.tenant"), Some("acme"));

        // RESET / DEFAULT forget the value, RESET ALL forgets everything.
        ok(s.query("SET TIME ZONE DEFAULT", &[]).await.unwrap());
        assert_eq!(s.guc("timezone"), Some("UTC"));
        ok(s.query("SET application_name = 'a'", &[]).await.unwrap());
        ok(s.query("RESET ALL", &[]).await.unwrap());
        assert_eq!(s.guc("application_name"), Some(""));
        assert_eq!(s.guc("myapp.tenant"), None);
    }

    #[tokio::test]
    async fn pg_apply_guc_ignores_everything_else() {
        let mut s = pg_session().await;
        assert!(s.apply_guc("SELECT 1").is_none());
        assert!(s.apply_guc("SHOW TABLES").is_none());
        assert!(s.apply_guc("SET @x = 1").is_none());
        assert_eq!(
            s.apply_guc("SHOW server_version"),
            Some(GucEffect::Show(
                "SELECT '15.0 (litewire)' AS \"server_version\"".to_string()
            ))
        );
        assert_eq!(
            s.apply_guc("SET extra_float_digits = 3"),
            Some(GucEffect::Applied)
        );
    }

    #[tokio::test]
    async fn mysql_session_does_not_claim_postgres_parameters() {
        // `SET x = 1` on the MySQL dialect is MySQL's, not a PostgreSQL GUC.
        let mut s = memory_session().await;
        assert!(s.guc("timezone").is_some()); // the table is dialect-neutral...
        let _ = s.query("SET @a = 1", &[]).await;
        assert!(s.gucs.is_empty()); // ...but a MySQL session never records into it
    }

    // ── Noop path ──────────────────────────────────────────────────────────

    #[tokio::test]
    async fn set_names_is_ok_and_never_touches_backend() {
        let counter = Arc::new(CountingConn::default());
        // A second Arc handle so we can read the counters after Session
        // takes ownership of the Box.
        struct Shared(Arc<CountingConn>);
        #[async_trait::async_trait]
        impl BackendConn for Shared {
            async fn query(&self, sql: &str, params: &[Value]) -> Result<ResultSet, BackendError> {
                self.0.query(sql, params).await
            }
            async fn execute(
                &self,
                sql: &str,
                params: &[Value],
            ) -> Result<ExecuteResult, BackendError> {
                self.0.execute(sql, params).await
            }
        }
        let mut session = Session::new(Box::new(Shared(Arc::clone(&counter))), Dialect::MySQL);

        let result = ok(session.query("SET NAMES utf8mb4", &[]).await.unwrap());
        assert!(result.noop);
        assert_eq!(result.affected_rows, 0);
        assert_eq!(result.last_insert_id, 0);
        assert!(!result.in_transaction);
        assert_eq!(counter.queries.load(Ordering::SeqCst), 0);
        assert_eq!(counter.executes.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn empty_input_is_noop_ok() {
        let mut session = memory_session().await;
        let result = ok(session.query("", &[]).await.unwrap());
        assert!(result.noop);
    }

    // ── Basic CRUD ─────────────────────────────────────────────────────────

    #[tokio::test]
    async fn crud_with_params() {
        let mut session = memory_session().await;
        ok(session
            .query("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)", &[])
            .await
            .unwrap());

        let ins = ok(session
            .query(
                "INSERT INTO t (name) VALUES (?)",
                &[Value::Text("alice".into())],
            )
            .await
            .unwrap());
        assert_eq!(ins.affected_rows, 1);
        assert_eq!(ins.last_insert_id, 1);
        assert!(!ins.noop);

        let rs = rows(
            session
                .query("SELECT id, name FROM t WHERE id = ?", &[Value::Integer(1)])
                .await
                .unwrap(),
        );
        assert_eq!(rs.columns.len(), 2);
        assert_eq!(
            rs.rows,
            vec![vec![Value::Integer(1), Value::Text("alice".into())]]
        );
    }

    // ── exec_batch (#439) ────────────────────────────────────────────────────

    /// A batch runs its statements in source order on the one connection and
    /// returns one result per statement, with `last_insert_rowid` tracking each
    /// insert.
    #[tokio::test]
    async fn exec_batch_runs_in_order_and_reports_each_result() {
        let mut session = memory_session().await;
        ok(session
            .query("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)", &[])
            .await
            .unwrap());

        let results = session
            .exec_batch(&[
                "INSERT INTO t (v) VALUES ('a')".to_string(),
                "INSERT INTO t (v) VALUES ('b')".to_string(),
                "INSERT INTO t (v) VALUES ('c')".to_string(),
            ])
            .await
            .expect("a pure-write batch succeeds");

        assert_eq!(results.len(), 3, "one result per statement");
        for (i, r) in results.iter().enumerate() {
            assert_eq!(r.affected_rows, 1);
            assert_eq!(
                r.last_insert_rowid,
                Some(i as i64 + 1),
                "each statement's rowid, in order"
            );
        }

        // Source order preserved on disk.
        let rs = rows(
            session
                .query("SELECT v FROM t ORDER BY id", &[])
                .await
                .unwrap(),
        );
        assert_eq!(
            rs.rows,
            vec![
                vec![Value::Text("a".into())],
                vec![Value::Text("b".into())],
                vec![Value::Text("c".into())],
            ]
        );
    }

    /// The batch runs on the session's own connection, so a following
    /// `last_insert_rowid()` through the same session observes the batch's last
    /// insert — the coherence a throw-away per-batch connection would break.
    #[tokio::test]
    async fn exec_batch_last_insert_id_is_coherent_on_the_same_connection() {
        let mut session = memory_session().await;
        ok(session
            .query("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)", &[])
            .await
            .unwrap());

        session
            .exec_batch(&[
                "INSERT INTO t (v) VALUES ('a')".to_string(),
                "INSERT INTO t (v) VALUES ('b')".to_string(),
            ])
            .await
            .unwrap();

        // Straight through the pinned connection (bypassing dialect handling),
        // exactly how a forwarded LAST_INSERT_ID() reaches the owner.
        let rs = session
            .conn
            .query("SELECT last_insert_rowid()", &[])
            .await
            .unwrap();
        assert_eq!(rs.rows, vec![vec![Value::Integer(2)]]);
    }

    /// A failing statement stops the batch: statements before it committed, the
    /// one that failed and every statement after it did not run.
    #[tokio::test]
    async fn exec_batch_stops_at_the_first_error() {
        let mut session = memory_session().await;
        ok(session
            .query("CREATE TABLE t (id INTEGER PRIMARY KEY)", &[])
            .await
            .unwrap());

        let err = session
            .exec_batch(&[
                "INSERT INTO t (id) VALUES (1)".to_string(),
                // Duplicate primary key — fails.
                "INSERT INTO t (id) VALUES (1)".to_string(),
                // Never runs.
                "INSERT INTO t (id) VALUES (2)".to_string(),
            ])
            .await;
        assert!(err.is_err(), "a duplicate-key statement fails the batch");

        // Only the first insert committed; the third never ran.
        let rs = rows(
            session
                .query("SELECT id FROM t ORDER BY id", &[])
                .await
                .unwrap(),
        );
        assert_eq!(rs.rows, vec![vec![Value::Integer(1)]]);
    }

    // ── Metadata path ──────────────────────────────────────────────────────

    #[tokio::test]
    async fn show_tables_runs_metadata_emulation() {
        let mut session = memory_session().await;
        ok(session
            .query("CREATE TABLE alpha (id INTEGER PRIMARY KEY)", &[])
            .await
            .unwrap());
        ok(session
            .query("CREATE TABLE beta (id INTEGER PRIMARY KEY)", &[])
            .await
            .unwrap());

        let rs = rows(session.query("SHOW TABLES", &[]).await.unwrap());
        let names: Vec<String> = rs
            .rows
            .iter()
            .filter_map(|r| match r.first() {
                Some(Value::Text(s)) => Some(s.clone()),
                _ => None,
            })
            .collect();
        assert!(names.contains(&"alpha".to_string()), "got: {names:?}");
        assert!(names.contains(&"beta".to_string()), "got: {names:?}");
    }

    // ── Transaction state ──────────────────────────────────────────────────

    #[tokio::test]
    async fn transaction_state_tracks_begin_commit_rollback() {
        let mut session = memory_session().await;
        ok(session
            .query("CREATE TABLE t (id INTEGER PRIMARY KEY)", &[])
            .await
            .unwrap());
        assert!(!session.in_transaction);

        let begun = ok(session.query("BEGIN", &[]).await.unwrap());
        assert!(begun.in_transaction);
        assert!(session.in_transaction);

        // OKs issued inside the transaction carry the flag.
        let ins = ok(session
            .query("INSERT INTO t (id) VALUES (1)", &[])
            .await
            .unwrap());
        assert!(ins.in_transaction);

        let committed = ok(session.query("COMMIT", &[]).await.unwrap());
        assert!(!committed.in_transaction);
        assert!(!session.in_transaction);

        let started = ok(session.query("START TRANSACTION", &[]).await.unwrap());
        assert!(started.in_transaction);
        let rolled = ok(session.query("ROLLBACK", &[]).await.unwrap());
        assert!(!rolled.in_transaction);
        assert!(!session.in_transaction);
    }

    #[tokio::test]
    async fn failed_transaction_statement_does_not_change_state() {
        let mut session = memory_session().await;
        // COMMIT / ROLLBACK with no open transaction: SQLite rejects them,
        // MySQL answers OK, so the MySQL session does; the flag stays clear.
        ok(session.query("COMMIT", &[]).await.unwrap());
        ok(session.query("ROLLBACK", &[]).await.unwrap());
        assert!(!session.in_transaction);

        // And a failed BEGIN (nested) must not double-set anything odd.
        ok(session.query("BEGIN", &[]).await.unwrap());
        assert!(session.in_transaction);
        let err = session.query("BEGIN", &[]).await.unwrap_err();
        assert!(matches!(err, SessionError::Db { .. }));
        assert!(session.in_transaction, "flag must survive a failed BEGIN");
    }

    // ── Error mapping ──────────────────────────────────────────────────────

    #[tokio::test]
    async fn duplicate_key_maps_to_1062() {
        let mut session = memory_session().await;
        ok(session
            .query("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)", &[])
            .await
            .unwrap());
        ok(session
            .query("INSERT INTO t (id, v) VALUES (1, 'a')", &[])
            .await
            .unwrap());

        let err = session
            .query("INSERT INTO t (id, v) VALUES (1, 'b')", &[])
            .await
            .unwrap_err();
        assert_eq!(err.code(), error_map::ER_DUP_ENTRY);
        assert_eq!(err.sqlstate(), *b"23000");
        assert!(
            err.to_string().to_ascii_lowercase().contains("unique"),
            "got: {err}"
        );
    }

    #[tokio::test]
    async fn parse_error_maps_to_1064() {
        let mut session = memory_session().await;
        let err = session
            .query("NOT VALID SQL !!! @@@ {{{}}", &[])
            .await
            .unwrap_err();
        assert!(matches!(err, SessionError::Translate(_)));
        assert_eq!(err.code(), ER_PARSE_ERROR);
        assert_eq!(err.sqlstate(), *b"42000");
    }

    // ── Multi-result inputs (the Vec<TranslateResult> question) ────────────
    //
    // `translate()` returns Vec<TranslateResult> and the MySQL path really
    // does produce more than one element for (a) `ALTER TABLE ... ADD
    // KEY/INDEX/UNIQUE` (expanded to CREATE INDEX statements) and (b)
    // multi-statement input text. Session::query must execute all of them.

    #[tokio::test]
    async fn alter_table_add_keys_executes_every_expanded_statement() {
        let mut session = memory_session().await;
        ok(session
            .query(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT)",
                &[],
            )
            .await
            .unwrap());

        // Expands to two CREATE INDEX statements; both must execute.
        ok(session
            .query("ALTER TABLE t ADD KEY idx_a (a), ADD KEY idx_b (b)", &[])
            .await
            .unwrap());

        let rs = rows(
            session
                .query(
                    "SELECT name FROM sqlite_master WHERE type = 'index' ORDER BY name",
                    &[],
                )
                .await
                .unwrap(),
        );
        let names: Vec<String> = rs
            .rows
            .iter()
            .filter_map(|r| match r.first() {
                Some(Value::Text(s)) => Some(s.clone()),
                _ => None,
            })
            .collect();
        // MySQL index names are scoped to their table (`<table>__<name>`).
        assert!(
            names.iter().any(|n| n.ends_with("__idx_a")),
            "got: {names:?}"
        );
        assert!(
            names.iter().any(|n| n.ends_with("__idx_b")),
            "got: {names:?}"
        );
    }

    #[tokio::test]
    async fn multi_statement_input_executes_all_and_returns_last() {
        let mut session = memory_session().await;
        ok(session
            .query("CREATE TABLE t (id INTEGER PRIMARY KEY)", &[])
            .await
            .unwrap());

        let last = ok(session
            .query(
                "INSERT INTO t (id) VALUES (1); INSERT INTO t (id) VALUES (2)",
                &[],
            )
            .await
            .unwrap());
        // Result reflects the LAST statement.
        assert_eq!(last.affected_rows, 1);
        assert_eq!(last.last_insert_id, 2);

        let rs = rows(session.query("SELECT COUNT(*) FROM t", &[]).await.unwrap());
        assert_eq!(rs.rows, vec![vec![Value::Integer(2)]]);
    }

    #[tokio::test]
    async fn params_with_multi_statement_expansion_is_an_error() {
        let mut session = memory_session().await;
        let err = session
            .query(
                "INSERT INTO t (id) VALUES (?); INSERT INTO t (id) VALUES (?)",
                &[Value::Integer(1), Value::Integer(2)],
            )
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            SessionError::Translate(TranslateError::Unsupported(_))
        ));
    }

    #[tokio::test]
    async fn multi_statement_error_stops_execution() {
        let mut session = memory_session().await;
        ok(session
            .query("CREATE TABLE t (id INTEGER PRIMARY KEY)", &[])
            .await
            .unwrap());
        ok(session
            .query("INSERT INTO t (id) VALUES (1)", &[])
            .await
            .unwrap());

        // First statement fails (duplicate key); the second must not run.
        let err = session
            .query(
                "INSERT INTO t (id) VALUES (1); INSERT INTO t (id) VALUES (2)",
                &[],
            )
            .await
            .unwrap_err();
        assert!(matches!(err, SessionError::Db { .. }));

        let rs = rows(session.query("SELECT COUNT(*) FROM t", &[]).await.unwrap());
        assert_eq!(
            rs.rows,
            vec![vec![Value::Integer(1)]],
            "id=2 must not exist"
        );
    }

    // ── translate_sql (prepared path) ──────────────────────────────────────

    #[tokio::test]
    async fn translate_sql_first_result_semantics() {
        let session = memory_session().await;

        let (sql, kind) = session.translate_sql("SET NAMES utf8mb4").unwrap();
        assert!(sql.is_empty());
        assert_eq!(kind, StatementKind::Other);

        let (sql, kind) = session.translate_sql("SHOW TABLES").unwrap();
        assert!(sql.contains("sqlite_master"));
        assert_eq!(kind, StatementKind::Query);

        let (sql, kind) = session.translate_sql("SELECT 1").unwrap();
        assert!(!sql.is_empty());
        assert_eq!(kind, StatementKind::Query);

        assert!(session.translate_sql("!!! not sql").is_err());
    }
}
