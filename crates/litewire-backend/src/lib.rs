//! Backend trait and implementations for litewire.
//!
//! The backend abstracts over how SQL gets executed. litewire doesn't care
//! whether SQLite is in-process or remote -- it only needs `query` and
//! `execute`.
//!
//! # Session isolation
//!
//! [`Backend`] is a **factory** for [`BackendConn`] instances. Each wire
//! connection (one MySQL/Postgres/TDS client) obtains its own [`BackendConn`]
//! via [`Backend::connect`] at session start, and drops it on disconnect.
//!
//! This is the whole point of the trait split: transactions are per-session
//! state. Sharing one backend handle across many wire connections lets
//! client B's statements land inside client A's open transaction, and lets
//! either client's `COMMIT` finalize both. Per-`BackendConn` isolation makes
//! transaction boundaries match wire-connection boundaries -- the property
//! every SQL client already assumes.
//!
//! [`Backend::query`] and [`Backend::execute`] remain on the trait as a
//! stateless convenience API: they take out a fresh short-lived connection
//! per call. Callers that need transactions (i.e. all wire frontends) must
//! use [`Backend::connect`].

pub mod auth;
pub mod conn_limit;
pub mod tenant_screen;
pub mod user_lock;

#[cfg(feature = "rusqlite")]
pub mod rusqlite_backend;

#[cfg(feature = "hrana-client")]
pub mod hrana_client;

#[cfg(feature = "hrana-client")]
pub mod write_admission;

use std::fmt;
use std::sync::Arc;

/// A dynamically-typed SQL value.
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null,
    Integer(i64),
    Float(f64),
    Text(String),
    Blob(Vec<u8>),
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => write!(f, "NULL"),
            Self::Integer(v) => write!(f, "{v}"),
            Self::Float(v) => write!(f, "{v}"),
            Self::Text(v) => write!(f, "{v}"),
            Self::Blob(v) => write!(f, "<blob {} bytes>", v.len()),
        }
    }
}

/// Column metadata in a result set.
#[derive(Clone, Debug)]
pub struct Column {
    /// Column name (or alias).
    pub name: String,
    /// Declared type from the schema (e.g., `"INTEGER"`, `"TEXT"`).
    /// `None` for expressions without a declared type.
    pub decltype: Option<String>,
}

/// A set of rows returned from a query.
#[derive(Clone, Debug)]
pub struct ResultSet {
    pub columns: Vec<Column>,
    pub rows: Vec<Vec<Value>>,
}

/// Result of a non-query execution (INSERT, UPDATE, DELETE).
#[derive(Clone, Debug)]
pub struct ExecuteResult {
    pub affected_rows: u64,
    pub last_insert_rowid: Option<i64>,
}

/// Errors from backend operations.
#[derive(Debug, thiserror::Error)]
pub enum BackendError {
    #[error("SQLite error: {0}")]
    Sqlite(String),

    #[error("backend error: {0}")]
    Other(String),
}

/// A per-session backend handle.
///
/// A `BackendConn` corresponds to **one wire-protocol client connection**.
/// Its state (open transactions, session variables, prepared statements
/// cached inside the underlying driver) belongs to that client alone; a
/// second wire client gets its own `BackendConn` via [`Backend::connect`]
/// and cannot see or disturb the first one's transaction.
///
/// Dropping a `BackendConn` closes the underlying session (for `rusqlite`,
/// closes the SQLite `Connection`; for Hrana, sends a best-effort `close`
/// to release the sqld stream).
///
/// Implementations must be `Send + Sync` because wire frontends move them
/// across `.await` points and (in some frontends) hand them to spawned
/// tasks.
#[allow(
    clippy::double_must_use,
    reason = "async_trait emits a bare #[must_use] on methods returning a boxed Future (already must_use); clippy 1.99"
)]
#[async_trait::async_trait]
pub trait BackendConn: Send + Sync {
    /// Execute a query that returns rows.
    async fn query(&self, sql: &str, params: &[Value]) -> Result<ResultSet, BackendError>;

    /// Execute a statement that modifies data.
    async fn execute(&self, sql: &str, params: &[Value]) -> Result<ExecuteResult, BackendError>;

    /// Execute a sequence of parameter-free statements on **this** connection,
    /// in source order, stopping at the first error.
    ///
    /// Each statement autocommits on its own (there is no implicit transaction
    /// around the batch); a statement that fails neither runs nor commits any
    /// statement after it, exactly as running them one at a time would leave
    /// them. On full success the returned vector has one [`ExecuteResult`] per
    /// input statement, in order; on failure the error is that of the failing
    /// statement (statements before it have already executed).
    ///
    /// Because every statement runs on the same connection, a following
    /// `last_insert_rowid()` / `changes()` on this connection observes the
    /// batch's last statement — which is why a forwarding decorator overrides
    /// this to run the whole batch on one owner-side connection in one round
    /// trip, rather than opening a throw-away connection per batch.
    ///
    /// The statements are run **verbatim**: this is a connection-level
    /// primitive, so the caller is responsible for any dialect translation
    /// (unlike the [`Session`](../litewire_session/struct.Session.html) query
    /// path). It is meant for a burst of already-final, parameter-free
    /// mutations.
    ///
    /// # Errors
    ///
    /// Returns the failing statement's [`BackendError`] (SQL-vs-infrastructure
    /// distinction preserved), stopping the batch there.
    async fn exec_batch(&self, statements: &[String]) -> Result<Vec<ExecuteResult>, BackendError> {
        let mut results = Vec::with_capacity(statements.len());
        for sql in statements {
            results.push(self.execute(sql, &[]).await?);
        }
        Ok(results)
    }

    /// Switch this connection's foreign-key enforcement on or off, returning
    /// the enforcement state that was in effect **before** the call.
    ///
    /// This is a typed primitive rather than a `PRAGMA foreign_keys` sent
    /// through [`BackendConn::execute`] because SQLite silently ignores that
    /// pragma while a transaction (or savepoint) is open: the statement
    /// "succeeds" and nothing changes. Implementations must therefore read the
    /// state back and fail loudly if the requested value did not take effect.
    /// Callers must call it *outside* any transaction, and restore the prior
    /// value when done so enforcement never leaks into the rest of the session.
    ///
    /// `Ok(None)` means the backend does not enforce foreign keys (Turso) or
    /// cannot toggle them (a remote stream); there is then nothing to restore.
    /// The default implementation is that no-op.
    ///
    /// # Errors
    ///
    /// Returns an error when enforcement could not be changed (typically
    /// because a transaction is open).
    async fn set_foreign_keys(&self, enabled: bool) -> Result<Option<bool>, BackendError> {
        let _ = enabled;
        Ok(None)
    }

    /// Describe the columns a prepared SELECT would produce, *without*
    /// executing it. Used by wire frontends to answer `COM_STMT_PREPARE`
    /// (MySQL) / `Describe` (Postgres) without a `LIMIT 0` round trip
    /// through the query planner.
    ///
    /// Default implementation falls back to running the statement with a
    /// `LIMIT 0` wrapper (the previous behaviour). Backends that can
    /// inspect the prepared statement directly (rusqlite) override this.
    ///
    /// # Errors
    ///
    /// Returns the underlying [`BackendError`] on parse / prepare failure.
    async fn describe_columns(&self, sql: &str) -> Result<Vec<Column>, BackendError> {
        let probe = format!("{sql} LIMIT 0");
        let rs = self.query(&probe, &[]).await?;
        Ok(rs.columns)
    }

    /// Perform a MySQL named-lock operation (`GET_LOCK()` and friends) on
    /// behalf of this session. See [`user_lock`] for the semantics.
    ///
    /// The session layer calls this when a statement contains a lock
    /// function; the lock must belong to **this connection's** lifetime so
    /// that dropping the connection releases it. The default refuses with
    /// [`user_lock::USER_LOCKS_UNSUPPORTED`]: only a connection that was
    /// given a lock scope ([`user_lock::scoped_conn`],
    /// [`user_lock::UserLockScoped`]), or one that forwards the operation to
    /// the session that really holds the lock, may answer. Decorators that
    /// wrap another connection must forward this method, or the connection
    /// they wrap silently loses its locks.
    ///
    /// # Errors
    ///
    /// Returns an error when locks are unavailable on this connection, or
    /// when a forwarding backend cannot reach the holder.
    async fn user_lock(
        &self,
        op: &user_lock::UserLockOp,
    ) -> Result<user_lock::UserLockReply, BackendError> {
        let _ = op;
        Err(BackendError::Other(
            user_lock::USER_LOCKS_UNSUPPORTED.to_string(),
        ))
    }
}

/// The core backend trait -- a factory for per-session [`BackendConn`] handles.
///
/// Implementations execute SQL against a storage engine. `Backend` itself
/// carries no session state; call [`Backend::connect`] to open a session.
///
/// The stateless [`Backend::query`] / [`Backend::execute`] shortcuts remain
/// for callers that do not need transactions (metrics wrappers, one-off
/// probes). They open a fresh `BackendConn` per call and drop it -- do **not**
/// use them for BEGIN/COMMIT sequences.
#[allow(
    clippy::double_must_use,
    reason = "async_trait emits a bare #[must_use] on methods returning a boxed Future (already must_use); clippy 1.99"
)]
#[async_trait::async_trait]
pub trait Backend: Send + Sync + 'static {
    /// Open a new session against the underlying storage.
    ///
    /// Each returned [`BackendConn`] has its own transaction state.
    ///
    /// # Errors
    ///
    /// Returns an error if opening a new session fails (e.g., the SQLite
    /// file is unreachable, or the remote sqld is unhealthy).
    async fn connect(&self) -> Result<Box<dyn BackendConn>, BackendError>;

    /// Execute a query using a fresh, throw-away session.
    ///
    /// Convenience shim over [`Backend::connect`] for stateless callers.
    /// Do not use this inside a transaction -- there is no cross-call
    /// session state.
    ///
    /// # Errors
    ///
    /// Returns any error from opening the session or executing the query.
    async fn query(&self, sql: &str, params: &[Value]) -> Result<ResultSet, BackendError> {
        self.connect().await?.query(sql, params).await
    }

    /// Execute a mutation using a fresh, throw-away session.
    ///
    /// Convenience shim over [`Backend::connect`]. See [`Backend::query`].
    ///
    /// # Errors
    ///
    /// Returns any error from opening the session or executing the statement.
    async fn execute(&self, sql: &str, params: &[Value]) -> Result<ExecuteResult, BackendError> {
        self.connect().await?.execute(sql, params).await
    }

    /// Describe the columns of a prepared SELECT via a throw-away session.
    ///
    /// Convenience shim over [`Backend::connect`] + [`BackendConn::describe_columns`].
    ///
    /// # Errors
    ///
    /// Returns any error from opening the session or describing the statement.
    async fn describe_columns(&self, sql: &str) -> Result<Vec<Column>, BackendError> {
        self.connect().await?.describe_columns(sql).await
    }
}

/// Type alias for a shared backend reference.
pub type SharedBackend = Arc<dyn Backend>;

/// Re-exported so implementors of the async traits here ([`Backend`],
/// [`BackendConn`], [`ConnectionAuthenticator`]) do not have to add
/// `async-trait` to their own manifest and keep its version in step with
/// litewire's.
pub use async_trait::async_trait;
pub use auth::{AuthOutcome, AuthRequest, ConnectionAuthenticator, SharedAuthenticator};
pub use conn_limit::{ConnectionLimiter, ConnectionSlot};
pub use tenant_screen::TenantScreened;
pub use user_lock::{LockTimeout, UserLockOp, UserLockRegistry, UserLockReply, UserLockScoped};

#[cfg(feature = "rusqlite")]
pub use rusqlite_backend::Rusqlite;

#[cfg(feature = "hrana-client")]
pub use hrana_client::HranaClient;

#[cfg(feature = "hrana-client")]
pub use write_admission::{DEFAULT_ACQUIRE_TIMEOUT, SessionAdmission, WriteAdmission, WriteIntent};

#[cfg(test)]
mod tests {
    use super::*;

    // -- Value Display ---------------------------------------------------

    #[test]
    fn display_null() {
        assert_eq!(format!("{}", Value::Null), "NULL");
    }

    #[test]
    fn display_integer() {
        assert_eq!(format!("{}", Value::Integer(42)), "42");
        assert_eq!(format!("{}", Value::Integer(-1)), "-1");
        assert_eq!(format!("{}", Value::Integer(0)), "0");
    }

    #[test]
    fn display_float() {
        let s = format!("{}", Value::Float(2.72));
        assert!(s.starts_with("2.72"));
    }

    #[test]
    fn display_text() {
        assert_eq!(format!("{}", Value::Text("hello".into())), "hello");
        assert_eq!(format!("{}", Value::Text(String::new())), "");
    }

    #[test]
    fn display_blob() {
        assert_eq!(
            format!("{}", Value::Blob(vec![0xDE, 0xAD])),
            "<blob 2 bytes>"
        );
        assert_eq!(format!("{}", Value::Blob(vec![])), "<blob 0 bytes>");
    }

    // -- Value PartialEq -------------------------------------------------

    #[test]
    fn value_equality() {
        assert_eq!(Value::Null, Value::Null);
        assert_eq!(Value::Integer(1), Value::Integer(1));
        assert_ne!(Value::Integer(1), Value::Integer(2));
        assert_ne!(Value::Integer(1), Value::Text("1".into()));
        assert_eq!(Value::Text("a".into()), Value::Text("a".into()));
        assert_ne!(Value::Text("a".into()), Value::Text("b".into()));
        assert_eq!(Value::Blob(vec![1, 2]), Value::Blob(vec![1, 2]));
        assert_ne!(Value::Blob(vec![1]), Value::Blob(vec![2]));
    }

    // -- BackendError Display --------------------------------------------

    #[test]
    fn backend_error_display() {
        let e = BackendError::Sqlite("table not found".into());
        assert!(e.to_string().contains("table not found"));

        let e = BackendError::Other("connection failed".into());
        assert!(e.to_string().contains("connection failed"));
    }

    // -- Column ----------------------------------------------------------

    #[test]
    fn column_with_decltype() {
        let c = Column {
            name: "id".into(),
            decltype: Some("INTEGER".into()),
        };
        assert_eq!(c.name, "id");
        assert_eq!(c.decltype.as_deref(), Some("INTEGER"));
    }

    #[test]
    fn column_without_decltype() {
        let c = Column {
            name: "expr".into(),
            decltype: None,
        };
        assert!(c.decltype.is_none());
    }

    // -- ExecuteResult ---------------------------------------------------

    #[test]
    fn execute_result_no_insert() {
        let r = ExecuteResult {
            affected_rows: 3,
            last_insert_rowid: None,
        };
        assert_eq!(r.affected_rows, 3);
        assert!(r.last_insert_rowid.is_none());
    }

    // -- ResultSet -------------------------------------------------------

    #[test]
    fn empty_result_set() {
        let rs = ResultSet {
            columns: vec![
                Column {
                    name: "a".into(),
                    decltype: None,
                },
                Column {
                    name: "b".into(),
                    decltype: None,
                },
            ],
            rows: vec![],
        };
        assert_eq!(rs.columns.len(), 2);
        assert!(rs.rows.is_empty());
    }
}
