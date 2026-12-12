//! The MySQL faithful-type serving on the **Turso** backend (`--features turso`).
//!
//! `mysql_e2e.rs` exercises the same surfaces against rusqlite, where the
//! declared type round-trips verbatim through `sqlite_master`. ePHPm ships
//! Turso, whose `pragma_table_info` drops a declared width (`char(36)` ->
//! `char`), so the resolver must read the overlay. This test proves the MySQL
//! serving built on top of that — `SHOW CREATE TABLE` (rendered by
//! `catalog::create_table_sql`) and `information_schema.columns` — stays
//! faithful on Turso, including the three cases the first review caught:
//! enum/set member case, single-argument `decimal`/`datetime` precision, and
//! `DEFAULT NULL` / stable key order in the emitted DDL. The `create_table_sql`
//! SQL and its `group_concat ... ORDER BY` also run against Turso's parser here,
//! not just SQLite's.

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

#[tokio::test]
async fn mysql_show_create_and_columns_are_faithful_on_turso() {
    let port = free_port().await;
    let _server = start_litewire_turso(port).await;
    let mut conn = connect(port).await;

    // Created THROUGH litewire, so capture writes the overlay the resolver reads.
    conn.query_drop(
        "CREATE TABLE grid (\
         id char(36) NOT NULL, \
         name varchar(255) NOT NULL, \
         price decimal(10,2), \
         qty decimal(10), \
         created datetime(6), \
         status enum('Alpha','Beta'), \
         PRIMARY KEY (id))",
    )
    .await
    .unwrap();
    conn.query_drop("CREATE UNIQUE INDEX uq_name ON grid (name)")
        .await
        .unwrap();
    conn.query_drop("CREATE INDEX k_created ON grid (created)")
        .await
        .unwrap();

    // information_schema.columns (COLUMN_TYPE) resolves overlay-first, so the
    // Turso pragma dropping a width never reaches reflection.
    let is_cols: HashMap<String, String> = conn
        .query::<Row, _>(
            "SELECT COLUMN_NAME AS n, COLUMN_TYPE AS ct FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'grid'",
        )
        .await
        .unwrap()
        .iter()
        .map(|r| {
            (
                r.get::<String, _>("n").unwrap(),
                r.get::<String, _>("ct").unwrap(),
            )
        })
        .collect();
    for (col, ct) in [
        ("id", "char(36)"),
        ("name", "varchar(255)"),
        ("price", "decimal(10,2)"),
        ("qty", "decimal(10)"),
        ("created", "datetime(6)"),
        ("status", "enum('Alpha','Beta')"),
    ] {
        assert_eq!(
            is_cols.get(col).map(String::as_str),
            Some(ct),
            "COLUMN_TYPE for {col}"
        );
    }

    // SHOW CREATE TABLE — the create_table_sql builder and its group_concat
    // ORDER BY run against Turso's parser here.
    let create: Vec<Row> = conn.query("SHOW CREATE TABLE grid").await.unwrap();
    let ddl: String = create[0].get::<String, _>(1).unwrap();
    for needle in [
        "`id` char(36) NOT NULL",
        "`price` decimal(10,2) DEFAULT NULL",
        "`qty` decimal(10) DEFAULT NULL",
        "`created` datetime(6)",
        "`status` enum('Alpha','Beta')",
        "PRIMARY KEY (`id`)",
        "UNIQUE KEY `uq_name` (`name`)",
        "KEY `k_created` (`created`)",
    ] {
        assert!(
            ddl.contains(needle),
            "SHOW CREATE missing {needle:?} on Turso:\n{ddl}"
        );
    }
    assert!(
        ddl.find("UNIQUE KEY `uq_name`").unwrap() < ddl.find("KEY `k_created`").unwrap(),
        "key order (UNIQUE before KEY) on Turso:\n{ddl}"
    );

    drop(conn);
}

/// `select $$` (the mysql >= 8.1 CLI dollar-quoting probe) must produce a
/// server ERR packet — never a result set — and the connection must remain
/// usable afterwards. This guards the wire property that broke Oracle's
/// `mysql` CLI with CR 2014 "Commands out of sync" when the unbound `$$`
/// parameter made the server answer with a result set the CLI never reads.
#[tokio::test]
async fn dollar_probe_errors_and_connection_stays_in_sync() {
    let port = free_port().await;
    let _server = start_litewire_turso(port).await;
    let mut conn = connect(port).await;

    let probe = conn.query_iter("select $$").await;
    match probe {
        Err(mysql_async::Error::Server(e)) => {
            assert!(
                e.message.contains("Wrong number of parameters"),
                "expected bind-count error, got: {e}"
            );
        }
        Err(other) => panic!("expected a server ERR packet, got transport error: {other}"),
        Ok(_) => panic!("`select $$` must not return a result set"),
    }

    // The stream must still be in sync: same connection, next statement.
    let rows: Vec<(i64,)> = conn.query("SELECT 1").await.unwrap();
    assert_eq!(rows, vec![(1,)]);

    drop(conn);
}

/// Sanity: normal queries work over the wire against the Turso backend.
#[tokio::test]
async fn basic_crud_over_wire() {
    let port = free_port().await;
    let _server = start_litewire_turso(port).await;
    let mut conn = connect(port).await;

    conn.query_drop("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
        .await
        .unwrap();
    conn.exec_drop("INSERT INTO users (name) VALUES (?)", ("Alice",))
        .await
        .unwrap();
    let rows: Vec<(i64, String)> = conn.query("SELECT id, name FROM users").await.unwrap();
    assert_eq!(rows, vec![(1, "Alice".to_string())]);

    drop(conn);
}

/// `REGEXP` and the date-part functions work on the Turso backend too.
///
/// The two backends get `REGEXP` from different places — litewire registers
/// a `regexp` scalar on its rusqlite connections, while Turso's engine ships
/// one built in — so the claim that a translated statement means the same
/// thing on both is worth holding down with a test rather than a comment.
#[tokio::test]
async fn wordpress_functions_over_wire() {
    let port = free_port().await;
    let _server = start_litewire_turso(port).await;
    let mut conn = connect(port).await;

    conn.query_drop("CREATE TABLE wp_options (option_id INTEGER PRIMARY KEY, option_name TEXT)")
        .await
        .unwrap();
    for name in [
        "rss_0123456789abcdef0123456789abcdef",
        "rss_0123456789abcdef0123456789abcdef_ts",
        "rss_not_a_hash",
        "siteurl",
    ] {
        conn.exec_drop("INSERT INTO wp_options (option_name) VALUES (?)", (name,))
            .await
            .unwrap();
    }

    conn.query_drop("DELETE FROM wp_options WHERE option_name REGEXP '^rss_[0-9a-f]{32}(_ts)?$'")
        .await
        .unwrap();
    let names: Vec<(String,)> = conn
        .query("SELECT option_name FROM wp_options ORDER BY option_id")
        .await
        .unwrap();
    assert_eq!(
        names,
        vec![("rss_not_a_hash".to_string(),), ("siteurl".to_string(),)]
    );

    conn.query_drop("CREATE TABLE wp_posts (ID INTEGER PRIMARY KEY, post_date TEXT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO wp_posts (ID, post_date) VALUES (1, '2024-03-17 10:00:00')")
        .await
        .unwrap();
    let ids: Vec<(i64,)> = conn
        .query(
            "SELECT ID FROM wp_posts WHERE YEAR(post_date) = 2024 AND MONTH(post_date) = 3 \
             AND DAYOFMONTH(post_date) = 17",
        )
        .await
        .unwrap();
    assert_eq!(ids, vec![(1,)]);

    drop(conn);
}
