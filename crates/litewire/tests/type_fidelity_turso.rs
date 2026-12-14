//! The type-fidelity gate on the **Turso** backend (`--features turso`).
//!
//! ePHPm serves Turso only (rusqlite was removed in v0.7.0), and Turso's
//! `pragma_table_info` normalizes a declared type — `char(36)` is stored as
//! `char (36)` and the pragma reports bare `char`, dropping the `(36)` width.
//! The verbatim-in-`sqlite_master` round-trip that the rusqlite-backed
//! `type_fidelity.rs` relies on therefore does **not** hold here, and the
//! lossy pragma fallback reported `char` instead of `char(36)` — which left
//! CakePHP seeing `char` rather than a UUID and not generating the key (the
//! NOT NULL bug this feature exists to fix).
//!
//! The fix makes reflection backend-independent: type fidelity writes the full
//! declared type of every faithfully-captured column into the
//! `_litewire_columns` overlay, and the catalog resolver reads the overlay
//! first. This test proves it end-to-end on Turso — a table created *through*
//! litewire (so capture runs) reflects `char(36)`, `varchar(255)`,
//! `decimal(10,2)`, `binary(16)` and `tinyint(1)` faithfully through
//! `information_schema.columns`, `SHOW FULL COLUMNS` and `DESCRIBE`, while
//! `typeof()` proves the storage affinity is unchanged.

#![cfg(feature = "turso")]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use mysql_async::prelude::*;
use mysql_async::{Conn, Opts, OptsBuilder, Row};
use tokio::net::TcpListener;

async fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap().port()
}

/// Start litewire's MySQL frontend on `port`, backed by an in-memory Turso
/// engine database.
async fn start_litewire_turso(port: u16) -> tokio::task::JoinHandle<()> {
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let backend = litewire::litewire_turso::Turso::memory().await.unwrap();
    let config = litewire::litewire_mysql::MysqlFrontendConfig {
        listen: addr,
        max_connections: 0,
        log_failed_sql: false,
    };
    let frontend = litewire::litewire_mysql::MysqlFrontend::new(config, Arc::new(backend));
    tokio::spawn(async move {
        frontend.serve().await.unwrap();
    })
}

async fn connect(port: u16) -> Conn {
    let opts: Opts = OptsBuilder::default()
        .ip_or_hostname("127.0.0.1")
        .tcp_port(port)
        .user(Some("root"))
        .pass(Some(""))
        .db_name(Some("shop"))
        .into();
    for i in 0..40 {
        match Conn::new(opts.clone()).await {
            Ok(conn) => return conn,
            Err(_) if i < 39 => tokio::time::sleep(std::time::Duration::from_millis(50)).await,
            Err(e) => panic!("failed to connect after retries: {e}"),
        }
    }
    unreachable!()
}

async fn rows(conn: &mut Conn, sql: &str) -> Vec<Row> {
    conn.query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

async fn one_string(conn: &mut Conn, sql: &str) -> String {
    let r = rows(conn, sql).await;
    assert_eq!(r.len(), 1, "{sql}: expected 1 row, got {}", r.len());
    r[0].get_opt::<String, _>(0)
        .unwrap()
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// The gate: declared types reflect faithfully on Turso, where the bare pragma
/// would have returned `char` for `char(36)`.
#[tokio::test]
async fn declared_types_are_faithful_on_turso() {
    let port = free_port().await;
    let _server = start_litewire_turso(port).await;
    let mut c = connect(port).await;

    // Created THROUGH litewire, so type-fidelity capture runs and writes the
    // `_litewire_columns` overlay rows the resolver reads back.
    c.query_drop(
        "CREATE TABLE widgets (\
         id char(36) NOT NULL, \
         name varchar(255) NOT NULL, \
         price decimal(10,2), \
         qty decimal(10), \
         created datetime(6), \
         bin binary(16), \
         flag tinyint(1), \
         PRIMARY KEY (id))",
    )
    .await
    .unwrap();

    // Prove the premise: Turso's own pragma has dropped the `(36)` width, so a
    // pragma-only resolver (the pre-fix behaviour) could not report `char(36)`.
    let pragma_id = one_string(
        &mut c,
        "SELECT type FROM pragma_table_info('widgets') WHERE name = 'id'",
    )
    .await;
    assert_ne!(
        pragma_id.to_ascii_lowercase().replace(' ', ""),
        "char(36)",
        "expected Turso to normalize char(36) and drop the width in the pragma; got {pragma_id:?} \
         — if the pragma ever carries the width, the overlay path is no longer the thing under test"
    );

    let expect = [
        ("id", "char", "char(36)"),
        ("name", "varchar", "varchar(255)"),
        ("price", "decimal", "decimal(10,2)"),
        // Single-argument precision survives on Turso too: the width is read
        // from the overlay, never from the lossy pragma.
        ("qty", "decimal", "decimal(10)"),
        ("created", "datetime", "datetime(6)"),
        ("bin", "binary", "binary(16)"),
        ("flag", "tinyint", "tinyint(1)"),
    ];

    // 1. information_schema.columns: DATA_TYPE (bare) and COLUMN_TYPE (full).
    let is_cols: HashMap<String, (String, String)> = rows(
        &mut c,
        "SELECT COLUMN_NAME AS n, DATA_TYPE AS d, COLUMN_TYPE AS ct \
         FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'widgets'",
    )
    .await
    .iter()
    .map(|r| {
        (
            r.get::<String, _>("n").unwrap(),
            (
                r.get::<String, _>("d").unwrap(),
                r.get::<String, _>("ct").unwrap(),
            ),
        )
    })
    .collect();
    for (col, data_type, column_type) in expect {
        assert_eq!(
            is_cols.get(col),
            Some(&(data_type.to_string(), column_type.to_string())),
            "information_schema.columns for {col}"
        );
    }

    // 2. SHOW FULL COLUMNS reads the same resolver path.
    let show: HashMap<String, String> = rows(&mut c, "SHOW FULL COLUMNS FROM widgets")
        .await
        .iter()
        .map(|r| {
            (
                r.get::<String, _>("Field").unwrap(),
                r.get::<String, _>("Type").unwrap(),
            )
        })
        .collect();
    for (col, _data_type, column_type) in expect {
        assert_eq!(
            show.get(col).map(String::as_str),
            Some(column_type),
            "SHOW FULL COLUMNS for {col}"
        );
    }

    // 3. DESCRIBE (the non-FULL SHOW COLUMNS path).
    let describe: HashMap<String, String> = rows(&mut c, "DESCRIBE widgets")
        .await
        .iter()
        .map(|r| {
            (
                r.get::<String, _>("Field").unwrap(),
                r.get::<String, _>("Type").unwrap(),
            )
        })
        .collect();
    for (col, _data_type, column_type) in expect {
        assert_eq!(
            describe.get(col).map(String::as_str),
            Some(column_type),
            "DESCRIBE for {col}"
        );
    }

    // Storage affinity is intact: char(36) stores text, binary(16) stores a
    // blob, decimal(10,2) keeps REAL affinity (an integer-valued insert comes
    // back `real`, not `integer`). typeof() is the authoritative probe.
    c.query_drop(
        "INSERT INTO widgets (id, name, price, bin, flag) \
         VALUES ('11111111-1111-1111-1111-111111111111', 'w', 12, x'00112233445566778899aabbccddeeff', 1)",
    )
    .await
    .unwrap();
    assert_eq!(
        one_string(&mut c, "SELECT typeof(id) FROM widgets LIMIT 1").await,
        "text",
        "char(36) must keep TEXT storage affinity"
    );
    assert_eq!(
        one_string(&mut c, "SELECT typeof(price) FROM widgets LIMIT 1").await,
        "real",
        "decimal(10,2) must keep REAL storage affinity"
    );
    assert_eq!(
        one_string(&mut c, "SELECT typeof(bin) FROM widgets LIMIT 1").await,
        "blob",
        "binary(16) must keep BLOB storage affinity"
    );

    drop(c);
}
