//! End-to-end test: Hrana HTTP client -> litewire -> SQLite, focused on
//! column `decltype` fidelity.
//!
//! Type-fidelity core stores an *anchored* declared type in `sqlite_master`
//! for the affinity-anchor cases (e.g. `BLOB binary(16)`, `TEXT datetime`) so
//! SQLite keeps litewire's chosen storage affinity. SQLite's `decl_type()` then
//! hands that anchored text straight back, and the Hrana frontend used to leak
//! it to clients verbatim. Prisma's libSQL adapter does an exact-match
//! `mapDeclType`, so a leaked anchor (`TEXT datetime` instead of `datetime`)
//! breaks its type mapping.
//!
//! These tests boot the real Hrana HTTP pipeline server on a random port and
//! drive it with an HTTP client, asserting the returned `decltype` is the
//! faithful, anchor-stripped declared type.

#![cfg(feature = "hrana")]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use litewire::backend::Rusqlite;
use litewire::litewire_hrana::{HranaFrontend, HranaFrontendConfig};
use litewire::translate::{self, Dialect, TranslateResult};
use serde_json::{Value, json};
use tokio::net::TcpListener;

/// The schema both scenarios use, in MySQL declared-type spelling. These cover
/// one non-anchored type (`char(36)`, already TEXT affinity) and four
/// affinity-anchor cases (`binary(16)` -> BLOB, `decimal(10,2)` -> REAL,
/// `datetime` -> TEXT, `json` -> TEXT).
const COLUMNS: &[(&str, &str)] = &[
    ("id", "char(36)"),
    ("bin", "binary(16)"),
    ("price", "decimal(10,2)"),
    ("created", "datetime"),
    ("payload", "json"),
];

/// A running Hrana server bound to a loopback port.
struct Server {
    base: String,
    client: reqwest::Client,
    _handle: tokio::task::JoinHandle<()>,
}

/// Find a free port by binding to :0 and releasing it.
async fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap().port()
}

/// Start a Hrana frontend on a random port, backed by in-memory SQLite, and
/// wait until it answers `/health`.
async fn start() -> Server {
    let port = free_port().await;
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let backend = Rusqlite::memory().unwrap();
    let frontend = HranaFrontend::new(HranaFrontendConfig { listen: addr }, Arc::new(backend));
    let handle = tokio::spawn(async move {
        frontend.serve().await.unwrap();
    });

    let base = format!("http://127.0.0.1:{port}");
    let client = reqwest::Client::new();
    for _ in 0..40 {
        if let Ok(resp) = client.get(format!("{base}/health")).send().await
            && resp.status().is_success()
        {
            return Server {
                base,
                client,
                _handle: handle,
            };
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("Hrana server did not become ready");
}

/// POST a Hrana pipeline of `CREATE TABLE <create_sql>` then `SELECT * FROM t`
/// and return the `(name, decltype)` pairs the SELECT reports.
async fn create_then_select_decltypes(
    server: &Server,
    table: &str,
    create_sql: &str,
) -> Vec<(String, Option<String>)> {
    let body = json!({
        "baton": null,
        "requests": [
            { "type": "execute", "stmt": { "sql": create_sql, "args": [] } },
            { "type": "execute", "stmt": { "sql": format!("SELECT * FROM {table}"), "args": [] } }
        ]
    });

    let resp: Value = server
        .client
        .post(format!("{}/v2/pipeline", server.base))
        .json(&body)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let results = resp["results"].as_array().unwrap();
    assert_eq!(results.len(), 2, "two results expected: {resp}");
    assert_eq!(results[0]["type"], "ok", "CREATE failed: {}", results[0]);
    assert_eq!(results[1]["type"], "ok", "SELECT failed: {}", results[1]);

    results[1]["response"]["result"]["cols"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| {
            (
                c["name"].as_str().unwrap().to_string(),
                c["decltype"].as_str().map(str::to_string),
            )
        })
        .collect()
}

/// The faithful declared type every column must report to the client: the
/// anchor-stripped, MySQL-spelled type.
fn expected_faithful() -> Vec<(String, Option<String>)> {
    COLUMNS
        .iter()
        .map(|(name, ty)| ((*name).to_string(), Some((*ty).to_string())))
        .collect()
}

/// A table created over the MySQL wire is stored with affinity anchors by
/// type-fidelity core. Reading it back over Hrana must return the faithful,
/// anchor-stripped declared type -- never the internal anchor word.
#[tokio::test]
async fn mysql_captured_table_reports_anchor_stripped_decltype_over_hrana() {
    let server = start().await;

    // Drive the real core capture half: translate the MySQL DDL to the SQLite
    // DDL litewire stores. This is exactly what the MySQL/PG/TDS wires persist.
    let create_mysql = format!(
        "CREATE TABLE caps ({})",
        COLUMNS
            .iter()
            .map(|(name, ty)| format!("{name} {ty}"))
            .collect::<Vec<_>>()
            .join(", ")
    );
    let results = translate::translate(&create_mysql, Dialect::MySQL).expect("translate MySQL DDL");
    let create_sqlite = results
        .iter()
        .find_map(|r| match r {
            TranslateResult::Sql(s) if s.to_ascii_uppercase().contains("CREATE TABLE") => {
                Some(s.clone())
            }
            _ => None,
        })
        .expect("a CREATE TABLE statement from translation");

    // Sanity: the stored DDL really is anchored, so the strip below is doing
    // real work rather than passing an already-faithful type through.
    assert!(
        create_sqlite.contains("BLOB binary(16)"),
        "expected a BLOB anchor on binary(16) in stored DDL: {create_sqlite}"
    );
    assert!(
        create_sqlite.contains("TEXT datetime"),
        "expected a TEXT anchor on datetime in stored DDL: {create_sqlite}"
    );

    let got = create_then_select_decltypes(&server, "caps", &create_sqlite).await;
    assert_eq!(
        got,
        expected_faithful(),
        "Hrana must report anchor-stripped faithful decltypes"
    );

    // Belt and suspenders: the anchor words must never reach the client.
    for (_, decl) in &got {
        let d = decl.as_deref().unwrap_or("");
        assert!(
            !d.eq_ignore_ascii_case("BLOB binary(16)") && !d.eq_ignore_ascii_case("TEXT datetime"),
            "leaked an affinity anchor to the client: {d}"
        );
    }
}

/// A table created directly over Hrana (no DDL rewrite on ingest) keeps its
/// declared text in SQLite. The non-anchored types must round-trip unchanged,
/// and the whole set must still come back as the faithful declared type.
#[tokio::test]
async fn hrana_created_table_roundtrips_declared_type() {
    let server = start().await;

    let create_sql = format!(
        "CREATE TABLE rt ({})",
        COLUMNS
            .iter()
            .map(|(name, ty)| format!("{name} {ty}"))
            .collect::<Vec<_>>()
            .join(", ")
    );

    let got = create_then_select_decltypes(&server, "rt", &create_sql).await;
    assert_eq!(
        got,
        expected_faithful(),
        "Hrana-created table must round-trip its declared type"
    );
}
