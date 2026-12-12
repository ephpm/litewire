//! Startup / `ParameterStatus` handling.
//!
//! litewire accepts every PostgreSQL connection without authentication, but it
//! must still complete the startup exchange the way a real server does — in
//! particular, it must report its server parameters via `ParameterStatus`
//! before `ReadyForQuery`. The previous implementation used pgwire's
//! `NoopStartupHandler`, whose default parameter provider reports
//! `server_version` as pgwire's *own* crate version (`env!("CARGO_PKG_VERSION")`,
//! e.g. `0.28.0`) and omits `standard_conforming_strings`. Real clients read
//! `server_version` (libpq's `PQserverVersion`, `tokio-postgres`) and parse it
//! as a PostgreSQL version; a value like `0.28.0` is nonsensical and some
//! tooling refuses it.
//!
//! This handler sends a coherent parameter set: a plausible PostgreSQL version,
//! UTF8 encodings, an ISO `DateStyle`, and `standard_conforming_strings=on`
//! (litewire does not special-case backslashes in string literals, so standard
//! conforming strings is the truthful report). It still performs no
//! authentication.

use std::collections::HashMap;
use std::fmt::Debug;

use async_trait::async_trait;
use futures::Sink;
use pgwire::api::ClientInfo;
use pgwire::api::auth::{
    ServerParameterProvider, StartupHandler, finish_authentication,
    save_startup_parameters_to_metadata,
};
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::{PgWireBackendMessage, PgWireFrontendMessage};

/// The PostgreSQL server version litewire reports. Major version 15 is recent
/// enough for every modern client's feature gate, and the suffix identifies the
/// implementation (mirrors how real distributions annotate the version).
pub(crate) const PG_SERVER_VERSION: &str = "15.0 (litewire)";

/// Serves litewire's `ParameterStatus` set to connecting clients.
struct LiteWireParameterProvider;

impl ServerParameterProvider for LiteWireParameterProvider {
    fn server_parameters<C>(&self, _client: &C) -> Option<HashMap<String, String>>
    where
        C: ClientInfo,
    {
        Some(litewire_server_parameters())
    }
}

/// Build litewire's `ParameterStatus` parameter set. Extracted from the
/// provider so it can be asserted in a unit test without a live connection.
fn litewire_server_parameters() -> HashMap<String, String> {
    let mut params = HashMap::with_capacity(8);
    params.insert("server_version".to_owned(), PG_SERVER_VERSION.to_owned());
    params.insert("server_encoding".to_owned(), "UTF8".to_owned());
    params.insert("client_encoding".to_owned(), "UTF8".to_owned());
    params.insert("DateStyle".to_owned(), "ISO, MDY".to_owned());
    params.insert("TimeZone".to_owned(), "UTC".to_owned());
    params.insert("integer_datetimes".to_owned(), "on".to_owned());
    // litewire does not interpret backslash escapes in string literals, so
    // standard-conforming strings is the accurate report.
    params.insert("standard_conforming_strings".to_owned(), "on".to_owned());
    params
}

/// Startup handler that accepts all connections without authentication and
/// reports litewire's server parameters (see the module docs).
pub(crate) struct LiteWireStartupHandler;

#[async_trait]
impl StartupHandler for LiteWireStartupHandler {
    async fn on_startup<C>(
        &self,
        client: &mut C,
        message: PgWireFrontendMessage,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if let PgWireFrontendMessage::Startup(ref startup) = message {
            save_startup_parameters_to_metadata(client, startup);
            // Sends AuthenticationOk, the ParameterStatus set, BackendKeyData
            // and ReadyForQuery, then marks the connection ready.
            finish_authentication(client, &LiteWireParameterProvider).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_version_is_a_plausible_pg_version() {
        // libpq's PQserverVersion parses the leading numeric major version; a
        // value like pgwire's own `0.28.0` is nonsensical to a PG client.
        assert!(
            PG_SERVER_VERSION.starts_with("15"),
            "server_version must lead with a real PG major: {PG_SERVER_VERSION}"
        );
    }

    #[test]
    fn parameter_set_is_complete_and_utf8() {
        let p = litewire_server_parameters();
        // The parameters real clients (libpq, tokio-postgres) read on startup.
        assert_eq!(p.get("server_version").map(String::as_str), Some(PG_SERVER_VERSION));
        assert_eq!(p.get("server_encoding").map(String::as_str), Some("UTF8"));
        assert_eq!(p.get("client_encoding").map(String::as_str), Some("UTF8"));
        assert_eq!(p.get("DateStyle").map(String::as_str), Some("ISO, MDY"));
        assert_eq!(
            p.get("standard_conforming_strings").map(String::as_str),
            Some("on")
        );
        // integer_datetimes governs how tokio-postgres decodes temporal binary
        // values; it must be present and `on`.
        assert_eq!(p.get("integer_datetimes").map(String::as_str), Some("on"));
    }
}

