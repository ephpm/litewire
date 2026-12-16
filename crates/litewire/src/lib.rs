//! litewire -- MySQL, PostgreSQL, TDS, and Hrana protocol proxy for SQLite.
//!
//! # Quick Start (as a library)
//!
//! ```rust,no_run
//! use litewire::{LiteWire, backend::Rusqlite};
//!
//! #[tokio::main]
//! async fn main() -> anyhow::Result<()> {
//!     let backend = Rusqlite::open("app.db")?;
//!
//!     LiteWire::new(backend)
//!         .mysql("127.0.0.1:3306")
//!         .hrana("127.0.0.1:8080")
//!         .serve()
//!         .await
//! }
//! ```

pub use litewire_backend as backend;
/// Per-connection backend selection, for embedders putting one litewire
/// listener in front of many databases. See the [`backend::auth`] module docs
/// for the security contract before implementing
/// [`ConnectionAuthenticator`](backend::ConnectionAuthenticator).
pub use litewire_backend::{
    AuthOutcome, AuthRequest, ConnectionAuthenticator, SharedAuthenticator, async_trait,
};
pub use litewire_session as session;
/// The dialect-aware session layer -- translation, transaction-state
/// tracking, and error mapping over one [`backend::BackendConn`] -- for
/// embedders that execute SQL in-process instead of over a wire protocol.
pub use litewire_session::{Session, SessionError, SessionOk, SessionResult};
pub use litewire_translate as translate;

#[cfg(feature = "mysql")]
pub use litewire_mysql;

#[cfg(feature = "hrana")]
pub use litewire_hrana;

#[cfg(feature = "postgres")]
pub use litewire_postgres;

#[cfg(feature = "tds")]
pub use litewire_tds;

/// EXPERIMENTAL: Turso Database engine backend (feature `turso`, off by
/// default). The engine is Beta upstream — see the `litewire-turso` crate
/// docs for status and known-unsupported operations.
#[cfg(feature = "turso")]
pub use litewire_turso;

#[cfg(feature = "turso")]
pub use litewire_turso::Turso;

use std::net::SocketAddr;
use std::sync::Arc;

use litewire_backend::SharedBackend;

/// How the server picks the backend for an accepted connection.
enum BackendSource {
    /// One backend for every connection (the default, and every release
    /// before per-connection backends existed).
    Fixed(SharedBackend),
    /// Chosen per connection during the handshake by embedder policy. Only
    /// the MySQL frontend can do this; see [`LiteWire::with_authenticator`].
    PerConnection(SharedAuthenticator),
}

/// Builder for a litewire server instance.
pub struct LiteWire {
    source: BackendSource,
    max_connections: usize,
    log_failed_sql: bool,
    #[cfg(feature = "mysql")]
    mysql_listen: Option<SocketAddr>,
    #[cfg(feature = "hrana")]
    hrana_listen: Option<SocketAddr>,
    #[cfg(feature = "postgres")]
    postgres_listen: Option<SocketAddr>,
    #[cfg(feature = "tds")]
    tds_listen: Option<SocketAddr>,
}

impl LiteWire {
    /// Create a new litewire builder with the given backend.
    ///
    /// Every accepted connection talks to `backend`. This is the single-tenant
    /// shape and is unchanged.
    pub fn new(backend: impl litewire_backend::Backend) -> Self {
        Self::with_source(BackendSource::Fixed(Arc::new(backend)))
    }

    /// Create a builder with **no** fixed backend: each connection's backend is
    /// chosen during its handshake by `authenticator`.
    ///
    /// The multi-tenant shape — one listener in front of many databases. A
    /// connection the authenticator does not accept gets no backend at all and
    /// is refused, so there is nothing to fall back to and nothing to leak.
    ///
    /// Read
    /// [`ConnectionAuthenticator`](litewire_backend::ConnectionAuthenticator)'s
    /// module docs before implementing one: the handshake username is a claim,
    /// not an identity, and selecting a backend from it without verifying a
    /// secret (or without a per-tenant listener that the client genuinely
    /// cannot reach) is not isolation.
    ///
    /// # Frontend support
    ///
    /// Only the MySQL frontend can resolve a backend per connection.
    /// [`serve`](Self::serve) **refuses to start** if a Hrana, PostgreSQL, or
    /// TDS listener is also configured, rather than quietly serving them
    /// something. Enable only [`mysql`](Self::mysql) with this constructor.
    #[must_use]
    pub fn with_authenticator(authenticator: SharedAuthenticator) -> Self {
        Self::with_source(BackendSource::PerConnection(authenticator))
    }

    fn with_source(source: BackendSource) -> Self {
        Self {
            source,
            max_connections: 0,
            log_failed_sql: false,
            #[cfg(feature = "mysql")]
            mysql_listen: None,
            #[cfg(feature = "hrana")]
            hrana_listen: None,
            #[cfg(feature = "postgres")]
            postgres_listen: None,
            #[cfg(feature = "tds")]
            tds_listen: None,
        }
    }

    /// Cap the number of simultaneous client connections **per wire
    /// frontend**. `0` (the default) means unlimited, which preserves the
    /// historical behaviour exactly.
    ///
    /// # Why you probably want this
    ///
    /// A connection here is not free. Each accepted client holds a backend
    /// session for its entire lifetime, and the rusqlite backend gives
    /// every session **its own OS thread** plus its own open SQLite handle
    /// and statement cache. Connections are therefore the knob that bounds
    /// threads and file descriptors: with no cap, a client that opens
    /// connections faster than it closes them can grow this process's
    /// thread count without limit.
    ///
    /// Set it to something a little above the peak concurrency the
    /// application actually needs. Beyond the cap, clients are refused
    /// **immediately** rather than queued -- a refused client can back off
    /// or fail over, whereas one parked in an invisible accept queue only
    /// learns anything when it times out. The MySQL frontend answers with a
    /// proper `ER_CON_COUNT_ERROR (1040)` "Too many connections"; the
    /// PostgreSQL and TDS frontends close the connection (both protocols
    /// have the client speak first, so there is nothing safe to reply to
    /// yet).
    ///
    /// The cap applies per frontend, not in aggregate: enabling both MySQL
    /// and PostgreSQL with `max_connections(64)` allows 64 of each.
    ///
    /// The Hrana frontend is unaffected -- it is stateless HTTP that opens
    /// a throwaway session per statement rather than holding one per
    /// connection, so its connection count does not bound worker threads.
    #[must_use]
    pub fn max_connections(mut self, max: usize) -> Self {
        self.max_connections = max;
        self
    }

    /// Log the inbound statement (truncated to 2000 chars) alongside the parser
    /// error when a statement fails to translate. **Off by default.**
    ///
    /// When disabled (the default) a translation failure logs only the error,
    /// never the statement text, so no query data reaches the logs unless an
    /// operator opts in. When enabled the statement is logged **raw** — it is a
    /// deliberate operator choice for diagnostics, so no redaction is applied.
    /// This changes logging only; the client still receives the same wire error.
    ///
    /// Applies to every configured frontend (MySQL, PostgreSQL, TDS).
    #[must_use]
    pub fn log_failed_sql(mut self, enabled: bool) -> Self {
        self.log_failed_sql = enabled;
        self
    }

    /// Enable the MySQL wire protocol frontend on the given address.
    #[cfg(feature = "mysql")]
    #[must_use]
    pub fn mysql(mut self, addr: &str) -> Self {
        self.mysql_listen = addr.parse().ok();
        self
    }

    /// Enable the Hrana HTTP frontend on the given address.
    #[cfg(feature = "hrana")]
    #[must_use]
    pub fn hrana(mut self, addr: &str) -> Self {
        self.hrana_listen = addr.parse().ok();
        self
    }

    /// Enable the PostgreSQL wire protocol frontend on the given address.
    #[cfg(feature = "postgres")]
    #[must_use]
    pub fn postgres(mut self, addr: &str) -> Self {
        self.postgres_listen = addr.parse().ok();
        self
    }

    /// Enable the TDS wire protocol frontend on the given address.
    #[cfg(feature = "tds")]
    #[must_use]
    pub fn tds(mut self, addr: &str) -> Self {
        self.tds_listen = addr.parse().ok();
        self
    }

    /// Start all configured frontends and serve until shutdown.
    ///
    /// # Errors
    ///
    /// Returns an error if any frontend fails to bind.
    pub async fn serve(self) -> anyhow::Result<()> {
        let mut handles: Vec<tokio::task::JoinHandle<Result<(), anyhow::Error>>> = Vec::new();

        // Fail closed before binding anything. Only the MySQL frontend can
        // resolve a backend per connection; the others would need a single
        // shared backend, which in a multi-tenant deployment is precisely the
        // hole `with_authenticator` exists to close. Refuse to start rather
        // than serve one tenant's database on a port the operator believed
        // was isolated.
        if let BackendSource::PerConnection(_) = &self.source {
            let mut unsupported: Vec<&str> = Vec::new();
            #[cfg(feature = "hrana")]
            if self.hrana_listen.is_some() {
                unsupported.push("hrana");
            }
            #[cfg(feature = "postgres")]
            if self.postgres_listen.is_some() {
                unsupported.push("postgres");
            }
            #[cfg(feature = "tds")]
            if self.tds_listen.is_some() {
                unsupported.push("tds");
            }
            anyhow::ensure!(
                unsupported.is_empty(),
                "per-connection backend resolution (with_authenticator) is supported only by the \
                 MySQL frontend; refusing to start with {} also configured, because those \
                 frontends would need one shared backend for every client",
                unsupported.join(", "),
            );
        }

        #[cfg(feature = "mysql")]
        if let Some(addr) = self.mysql_listen {
            let config = litewire_mysql::MysqlFrontendConfig {
                listen: addr,
                max_connections: self.max_connections,
                log_failed_sql: self.log_failed_sql,
            };
            let frontend = match &self.source {
                BackendSource::Fixed(backend) => {
                    litewire_mysql::MysqlFrontend::new(config, Arc::clone(backend))
                }
                BackendSource::PerConnection(auth) => {
                    litewire_mysql::MysqlFrontend::new_authenticating(config, Arc::clone(auth))
                }
            };
            handles.push(tokio::spawn(async move {
                frontend.serve().await.map_err(Into::into)
            }));
        }

        // The remaining frontends need one backend for every client, so they
        // only start on the `Fixed` source. The `ensure!` above already
        // rejected the other combination; matching here keeps that a
        // type-level fact rather than an assumption.
        #[cfg(any(feature = "hrana", feature = "postgres", feature = "tds"))]
        let fixed_backend = match &self.source {
            BackendSource::Fixed(backend) => Some(backend),
            BackendSource::PerConnection(_) => None,
        };

        #[cfg(feature = "hrana")]
        if let (Some(addr), Some(backend)) = (self.hrana_listen, fixed_backend) {
            let config = litewire_hrana::HranaFrontendConfig { listen: addr };
            let frontend = litewire_hrana::HranaFrontend::new(config, Arc::clone(backend));
            handles.push(tokio::spawn(async move {
                frontend.serve().await.map_err(Into::into)
            }));
        }

        #[cfg(feature = "postgres")]
        if let (Some(addr), Some(backend)) = (self.postgres_listen, fixed_backend) {
            let config = litewire_postgres::PostgresFrontendConfig {
                listen: addr,
                max_connections: self.max_connections,
                log_failed_sql: self.log_failed_sql,
                semantic_type_inference: false,
            };
            let frontend = litewire_postgres::PostgresFrontend::new(config, Arc::clone(backend));
            handles.push(tokio::spawn(async move {
                frontend.serve().await.map_err(Into::into)
            }));
        }

        #[cfg(feature = "tds")]
        if let (Some(addr), Some(backend)) = (self.tds_listen, fixed_backend) {
            let config = litewire_tds::TdsFrontendConfig {
                listen: addr,
                max_connections: self.max_connections,
                log_failed_sql: self.log_failed_sql,
            };
            let frontend = litewire_tds::TdsFrontend::new(config, Arc::clone(backend));
            handles.push(tokio::spawn(async move {
                frontend.serve().await.map_err(Into::into)
            }));
        }

        if handles.is_empty() {
            anyhow::bail!("no frontends configured -- enable at least one listener");
        }

        // Wait for any frontend to exit (which means an error occurred).
        let (result, _index, _remaining) = futures::future::select_all(handles).await;
        match result {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(e),
            Err(e) => Err(anyhow::anyhow!("frontend task panicked: {e}")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn memory_backend() -> backend::Rusqlite {
        backend::Rusqlite::memory().unwrap()
    }

    // ── Builder construction ───────────────────────────────────────────────

    #[test]
    fn new_does_not_panic() {
        let _lw = LiteWire::new(memory_backend());
    }

    #[test]
    fn log_failed_sql_defaults_off_and_is_settable() {
        // The whole point of the knob: a caller that sets nothing logs nothing.
        let lw = LiteWire::new(memory_backend());
        assert!(!lw.log_failed_sql, "log_failed_sql must default to false");
        let lw = lw.log_failed_sql(true);
        assert!(lw.log_failed_sql, "log_failed_sql(true) must enable it");
        let lw = lw.log_failed_sql(false);
        assert!(!lw.log_failed_sql, "log_failed_sql(false) must disable it");
    }

    #[cfg(feature = "mysql")]
    #[test]
    fn mysql_builder_returns_self() {
        let _lw = LiteWire::new(memory_backend()).mysql("127.0.0.1:3306");
    }

    #[cfg(feature = "postgres")]
    #[test]
    fn postgres_builder_returns_self() {
        let _lw = LiteWire::new(memory_backend()).postgres("127.0.0.1:5432");
    }

    #[cfg(feature = "tds")]
    #[test]
    fn tds_builder_returns_self() {
        let _lw = LiteWire::new(memory_backend()).tds("127.0.0.1:1433");
    }

    #[cfg(feature = "hrana")]
    #[test]
    fn hrana_builder_returns_self() {
        let _lw = LiteWire::new(memory_backend()).hrana("127.0.0.1:8080");
    }

    #[cfg(all(feature = "mysql", feature = "hrana"))]
    #[test]
    fn builder_chaining_mysql_and_hrana() {
        let _lw = LiteWire::new(memory_backend())
            .mysql("127.0.0.1:3306")
            .hrana("127.0.0.1:8080");
    }

    #[cfg(all(
        feature = "mysql",
        feature = "hrana",
        feature = "postgres",
        feature = "tds"
    ))]
    #[test]
    fn builder_chaining_all_frontends() {
        let _lw = LiteWire::new(memory_backend())
            .mysql("127.0.0.1:3306")
            .postgres("127.0.0.1:5432")
            .tds("127.0.0.1:1433")
            .hrana("127.0.0.1:8080");
    }

    // ── Invalid address handling ───────────────────────────────────────────

    #[cfg(feature = "mysql")]
    #[test]
    fn mysql_invalid_address_does_not_panic() {
        let _lw = LiteWire::new(memory_backend()).mysql("not-an-address");
    }

    #[cfg(feature = "mysql")]
    #[test]
    fn mysql_empty_address_does_not_panic() {
        let _lw = LiteWire::new(memory_backend()).mysql("");
    }

    #[cfg(feature = "postgres")]
    #[test]
    fn postgres_invalid_address_does_not_panic() {
        let _lw = LiteWire::new(memory_backend()).postgres("not-an-address");
    }

    #[cfg(feature = "hrana")]
    #[test]
    fn hrana_invalid_address_does_not_panic() {
        let _lw = LiteWire::new(memory_backend()).hrana("garbage!!!");
    }

    #[cfg(feature = "tds")]
    #[test]
    fn tds_invalid_address_does_not_panic() {
        let _lw = LiteWire::new(memory_backend()).tds("");
    }

    /// An invalid address should result in the listener field remaining `None`,
    /// so `serve()` should treat it as if no frontend was configured.
    #[cfg(feature = "mysql")]
    #[tokio::test]
    async fn invalid_address_means_no_frontend() {
        let server = LiteWire::new(memory_backend()).mysql("not-an-address");
        let result = server.serve().await;
        let err = result.unwrap_err();
        assert!(
            err.to_string().contains("no frontends configured"),
            "expected 'no frontends configured' error, got: {err}",
        );
    }

    // ── serve() with no frontends ──────────────────────────────────────────

    #[tokio::test]
    async fn serve_no_frontends_returns_error() {
        let server = LiteWire::new(memory_backend());
        let result = server.serve().await;
        let err = result.unwrap_err();
        assert!(
            err.to_string().contains("no frontends configured"),
            "expected 'no frontends configured' error, got: {err}",
        );
    }

    // ── serve() smoke tests (server starts and runs) ───────────────────────

    #[cfg(feature = "mysql")]
    #[tokio::test]
    async fn serve_starts_mysql() {
        let backend = memory_backend();
        let server = LiteWire::new(backend).mysql("127.0.0.1:0");
        // serve() should start without immediately erroring.
        // A timeout means the server is running (it blocks until shutdown).
        let result =
            tokio::time::timeout(std::time::Duration::from_millis(100), server.serve()).await;
        assert!(result.is_err(), "should timeout, meaning server is running");
    }

    #[cfg(feature = "hrana")]
    #[tokio::test]
    async fn serve_starts_hrana() {
        let backend = memory_backend();
        let server = LiteWire::new(backend).hrana("127.0.0.1:0");
        let result =
            tokio::time::timeout(std::time::Duration::from_millis(100), server.serve()).await;
        assert!(result.is_err(), "should timeout, meaning server is running");
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    async fn serve_starts_postgres() {
        let backend = memory_backend();
        let server = LiteWire::new(backend).postgres("127.0.0.1:0");
        let result =
            tokio::time::timeout(std::time::Duration::from_millis(100), server.serve()).await;
        assert!(result.is_err(), "should timeout, meaning server is running");
    }

    #[cfg(feature = "tds")]
    #[tokio::test]
    async fn serve_starts_tds() {
        let backend = memory_backend();
        let server = LiteWire::new(backend).tds("127.0.0.1:0");
        let result =
            tokio::time::timeout(std::time::Duration::from_millis(100), server.serve()).await;
        assert!(result.is_err(), "should timeout, meaning server is running");
    }

    #[cfg(all(feature = "mysql", feature = "hrana"))]
    #[tokio::test]
    async fn serve_starts_multiple_frontends() {
        let backend = memory_backend();
        let server = LiteWire::new(backend)
            .mysql("127.0.0.1:0")
            .hrana("127.0.0.1:0");
        let result =
            tokio::time::timeout(std::time::Duration::from_millis(100), server.serve()).await;
        assert!(result.is_err(), "should timeout, meaning server is running");
    }
}
