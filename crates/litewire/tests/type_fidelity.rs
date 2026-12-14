//! End-to-end: type fidelity (design "litewire type fidelity", §5–§7.1).
//!
//! A table created over the MySQL wire reflects the declared column type —
//! `char(36)` as `char(36)`, not `longtext` — through `information_schema`
//! and `SHOW FULL COLUMNS`, while the SQLite storage affinity is unchanged
//! (`typeof` proves it). The `_litewire_*` overlay carries what the type
//! grammar cannot (enum value lists, comments) and is hidden from every table
//! listing. Runs against the rusqlite backend, where the declared type is kept
//! verbatim in `sqlite_master`.

use std::collections::HashMap;
use std::net::SocketAddr;

use litewire::backend::SharedBackend;
use mysql_async::prelude::*;
use mysql_async::{Conn, Opts, OptsBuilder, Row};
use tokio::net::TcpListener;

async fn serve() -> Conn {
    let backend: SharedBackend =
        std::sync::Arc::new(litewire::backend::Rusqlite::memory().unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let config = litewire::litewire_mysql::MysqlFrontendConfig {
        listen: addr,
        max_connections: 0,
        log_failed_sql: false,
    };
    let frontend = litewire::litewire_mysql::MysqlFrontend::new(config, backend);
    tokio::spawn(async move {
        frontend.serve().await.unwrap();
    });
    let opts: Opts = OptsBuilder::default()
        .ip_or_hostname("127.0.0.1")
        .tcp_port(port)
        .user(Some("root"))
        .pass(Some(""))
        .db_name(Some("shop"))
        .into();
    for _ in 0..40 {
        if let Ok(c) = Conn::new(opts.clone()).await {
            return c;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("litewire did not come up");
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

/// The acceptance repro: the declared types come back faithfully from both
/// `information_schema.columns` and `SHOW FULL COLUMNS`.
#[tokio::test]
async fn declared_types_are_reflected() {
    let mut c = serve().await;
    c.query_drop(
        "CREATE TABLE posts (\
         id char(36) NOT NULL, \
         title varchar(255) NOT NULL, \
         created datetime, \
         amount decimal(10,2), \
         active tinyint(1), \
         raw binary(16), \
         doc json, \
         PRIMARY KEY (id))",
    )
    .await
    .unwrap();

    // information_schema.columns: DATA_TYPE (bare) and COLUMN_TYPE (full).
    let got: HashMap<String, (String, String)> = rows(
        &mut c,
        "SELECT COLUMN_NAME AS n, DATA_TYPE AS d, COLUMN_TYPE AS ct \
         FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'posts'",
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

    let expect = [
        ("id", "char", "char(36)"),
        ("title", "varchar", "varchar(255)"),
        ("created", "datetime", "datetime"),
        ("amount", "decimal", "decimal(10,2)"),
        ("active", "tinyint", "tinyint(1)"),
        ("raw", "binary", "binary(16)"),
        ("doc", "json", "json"),
    ];
    for (col, data_type, column_type) in expect {
        assert_eq!(
            got[col],
            (data_type.to_string(), column_type.to_string()),
            "information_schema.columns for {col}"
        );
    }

    // SHOW FULL COLUMNS reads the same resolver path.
    let types: HashMap<String, String> = rows(&mut c, "SHOW FULL COLUMNS FROM posts")
        .await
        .iter()
        .map(|r| {
            (
                r.get::<String, _>("Field").unwrap(),
                r.get::<String, _>("Type").unwrap(),
            )
        })
        .collect();
    assert_eq!(types["id"], "char(36)");
    assert_eq!(types["title"], "varchar(255)");
    assert_eq!(types["created"], "datetime");
    assert_eq!(types["amount"], "decimal(10,2)");
    assert_eq!(types["active"], "tinyint(1)");
    assert_eq!(types["raw"], "binary(16)");
    assert_eq!(types["doc"], "json");
}

/// Storage affinity is unchanged: the `char(36)` column stores text, and the
/// `decimal(10,2)` column keeps REAL affinity (an integer-valued insert comes
/// back as `real`, not `integer` as NUMERIC affinity would store it).
#[tokio::test]
async fn storage_affinity_is_unchanged() {
    let mut c = serve().await;
    c.query_drop("CREATE TABLE t (id char(36) NOT NULL, amount decimal(10,2), PRIMARY KEY (id))")
        .await
        .unwrap();
    c.query_drop("INSERT INTO t (id, amount) VALUES ('11111111-1111-1111-1111-111111111111', 12)")
        .await
        .unwrap();
    assert_eq!(
        one_string(&mut c, "SELECT typeof(id) FROM t LIMIT 1").await,
        "text"
    );
    // REAL affinity coerces the integer 12 to a float; NUMERIC would keep it an
    // integer. This is the high-severity affinity-invariance guarantee.
    assert_eq!(
        one_string(&mut c, "SELECT typeof(amount) FROM t LIMIT 1").await,
        "real"
    );
}

/// The overlay holds enum value lists and comments, is written on CREATE, and
/// is hidden from `SHOW TABLES` and `information_schema.tables`.
#[tokio::test]
async fn overlay_is_written_and_hidden() {
    let mut c = serve().await;
    c.query_drop("CREATE TABLE evt (id int, status enum('new','done'))")
        .await
        .unwrap();

    // The enum value list the type grammar cannot hold is in the overlay.
    assert_eq!(
        one_string(
            &mut c,
            "SELECT declared_type FROM _litewire_columns \
             WHERE table_name = 'evt' AND column_name = 'status'",
        )
        .await,
        "enum('new','done')",
    );
    // The table row records the source dialect.
    assert_eq!(
        one_string(
            &mut c,
            "SELECT source_dialect FROM _litewire_tables WHERE table_name = 'evt'",
        )
        .await,
        "mysql",
    );

    // The user table is listed; the overlay tables are not.
    let listed: Vec<String> = rows(&mut c, "SHOW TABLES")
        .await
        .iter()
        .map(|r| r.get::<String, _>(0).unwrap())
        .collect();
    assert!(listed.iter().any(|t| t == "evt"), "evt missing: {listed:?}");
    assert!(
        !listed.iter().any(|t| t.starts_with("_litewire_")),
        "overlay leaked into SHOW TABLES: {listed:?}"
    );
    // information_schema.tables hides them the same way.
    let r = rows(
        &mut c,
        "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_NAME LIKE '\\_litewire%'",
    )
    .await;
    assert!(
        r.is_empty(),
        "overlay leaked into information_schema.tables"
    );
}

/// DROP removes the table's overlay rows; RENAME moves them.
#[tokio::test]
async fn overlay_lifecycle_drop_and_rename() {
    let mut c = serve().await;
    c.query_drop("CREATE TABLE a (id int, kind enum('x','y'))")
        .await
        .unwrap();
    // Present after CREATE.
    let n: Vec<Row> = rows(
        &mut c,
        "SELECT count(*) AS n FROM _litewire_columns WHERE table_name = 'a'",
    )
    .await;
    assert_eq!(
        n[0].get::<i64, _>("n").unwrap(),
        1,
        "no overlay row after CREATE"
    );

    // RENAME moves the rows.
    c.query_drop("ALTER TABLE a RENAME TO b").await.unwrap();
    let under_a: Vec<Row> = rows(
        &mut c,
        "SELECT count(*) AS n FROM _litewire_columns WHERE table_name = 'a'",
    )
    .await;
    assert_eq!(
        under_a[0].get::<i64, _>("n").unwrap(),
        0,
        "rows left under old name"
    );
    let under_b: Vec<Row> = rows(
        &mut c,
        "SELECT count(*) AS n FROM _litewire_columns WHERE table_name = 'b'",
    )
    .await;
    assert_eq!(
        under_b[0].get::<i64, _>("n").unwrap(),
        1,
        "rows not moved by RENAME"
    );

    // DROP removes them.
    c.query_drop("DROP TABLE b").await.unwrap();
    let after_drop: Vec<Row> = rows(
        &mut c,
        "SELECT count(*) AS n FROM _litewire_columns WHERE table_name = 'b'",
    )
    .await;
    assert_eq!(
        after_drop[0].get::<i64, _>("n").unwrap(),
        0,
        "rows not removed by DROP"
    );
}
