//! Connection startup: what the server tells a PostgreSQL client at connect.
//!
//! pgwire's stock no-auth handler reports its own crate version as
//! `server_version`. Drivers parse that (Npgsql, pgjdbc and `SQLAlchemy` all
//! gate features on it) and read the other `ParameterStatus` values for text
//! encoding, so it must look like a real PostgreSQL: [`PG_SERVER_VERSION`]
//! (`15.0 (litewire)`), the same string `SHOW server_version` and
//! `SELECT version()` answer with (see [`litewire_translate::pg_guc`]).

use std::collections::HashMap;
use std::fmt::Debug;

use async_trait::async_trait;
use futures::sink::Sink;
use pgwire::api::auth::{
    ServerParameterProvider, StartupHandler, finish_authentication,
    save_startup_parameters_to_metadata,
};
use pgwire::api::{ClientInfo, PgWireConnectionState};
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::{PgWireBackendMessage, PgWireFrontendMessage};

use litewire_translate::pg_guc::{self, PG_SERVER_VERSION};

/// `ParameterStatus` values sent right after authentication: the parameters
/// PostgreSQL reports to every client, taken from the same table `SHOW` reads.
pub(crate) struct LiteWireParameters;

/// Parameters PostgreSQL sends as `ParameterStatus`, by their `pg_guc` name.
const REPORTED: &[&str] = &[
    "server_version",
    "server_encoding",
    "client_encoding",
    "DateStyle",
    "integer_datetimes",
    "IntervalStyle",
    "TimeZone",
    "standard_conforming_strings",
    "application_name",
    "is_superuser",
    "session_authorization",
];

impl LiteWireParameters {
    /// The parameter map, as `ParameterStatus` messages.
    fn parameters() -> HashMap<String, String> {
        let mut params = HashMap::with_capacity(REPORTED.len());
        for name in REPORTED {
            if let Some(g) = pg_guc::lookup(name) {
                params.insert(g.name.to_string(), g.default.to_string());
            }
        }
        // pgwire serialises dates as `YMD`; say so, or a driver parsing
        // `DateStyle` would guess the wrong field order.
        params.insert("DateStyle".to_string(), "ISO, YMD".to_string());
        debug_assert_eq!(
            params.get("server_version").map(String::as_str),
            Some(PG_SERVER_VERSION)
        );
        params
    }
}

impl ServerParameterProvider for LiteWireParameters {
    fn server_parameters<C>(&self, _client: &C) -> Option<HashMap<String, String>>
    where
        C: ClientInfo,
    {
        Some(Self::parameters())
    }
}

/// No-auth startup that reports PostgreSQL-shaped server parameters.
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
            finish_authentication(client, &LiteWireParameters).await?;
        }
        // `finish_authentication` moved the connection to `ReadyForQuery`.
        debug_assert!(matches!(
            client.state(),
            PgWireConnectionState::ReadyForQuery
        ));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_version_matches_show_and_version() {
        let params = LiteWireParameters::parameters();
        assert_eq!(params["server_version"], PG_SERVER_VERSION);
        assert!(
            pg_guc::PG_VERSION_STRING.contains(PG_SERVER_VERSION),
            "version() and ParameterStatus must agree"
        );
    }

    #[test]
    fn standard_parameters_are_reported() {
        let params = LiteWireParameters::parameters();
        for key in [
            "server_encoding",
            "client_encoding",
            "DateStyle",
            "integer_datetimes",
            "standard_conforming_strings",
            "TimeZone",
            "IntervalStyle",
        ] {
            assert!(params.contains_key(key), "missing {key}");
        }
        assert_eq!(params["standard_conforming_strings"], "on");
    }
}
