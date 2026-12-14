//! End-to-end test: MySQL client -> litewire -> SQLite.
//!
//! Starts a litewire MySQL frontend on a random port, connects with
//! `mysql_async`, and exercises basic SQL operations through the full stack.

use std::collections::HashMap;
use std::net::SocketAddr;

use mysql_async::prelude::*;
use mysql_async::{Conn, Opts, OptsBuilder};
use tokio::net::TcpListener;

/// Find a free port by binding to :0.
async fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap().port()
}

/// Start litewire with a MySQL frontend on the given port, backed by in-memory SQLite.
async fn start_litewire(port: u16) -> tokio::task::JoinHandle<()> {
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let backend = litewire::backend::Rusqlite::memory().unwrap();
    let config = litewire::litewire_mysql::MysqlFrontendConfig {
        listen: addr,
        max_connections: 0,
        log_failed_sql: false,
    };
    let frontend =
        litewire::litewire_mysql::MysqlFrontend::new(config, std::sync::Arc::new(backend));

    tokio::spawn(async move {
        frontend.serve().await.unwrap();
    })
}

/// Connect to litewire's MySQL frontend.
async fn connect(port: u16) -> Conn {
    let opts: Opts = OptsBuilder::default()
        .ip_or_hostname("127.0.0.1")
        .tcp_port(port)
        .user(Some("root"))
        .pass(Some(""))
        .db_name(Some("test"))
        .into();

    // Retry briefly to let the server start.
    for i in 0..20 {
        match Conn::new(opts.clone()).await {
            Ok(conn) => return conn,
            Err(_) if i < 19 => tokio::time::sleep(std::time::Duration::from_millis(50)).await,
            Err(e) => panic!("failed to connect after retries: {e}"),
        }
    }
    unreachable!()
}

fn init_tracing() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("debug")
        .with_test_writer()
        .try_init();
}

#[tokio::test]
async fn select_literal() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    let result: Vec<(i64,)> = conn.query("SELECT 1 + 2").await.unwrap();
    assert_eq!(result, vec![(3,)]);

    drop(conn);
}

#[tokio::test]
async fn create_table_insert_select() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    conn.query_drop("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
        .await
        .unwrap();

    conn.query_drop("INSERT INTO users (id, name) VALUES (1, 'Alice')")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO users (id, name) VALUES (2, 'Bob')")
        .await
        .unwrap();

    let rows: Vec<(i64, String)> = conn
        .query("SELECT id, name FROM users ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![(1, "Alice".into()), (2, "Bob".into())]);

    drop(conn);
}

#[tokio::test]
async fn now_function_translates() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    // NOW() should be translated to datetime('now') and return a timestamp string.
    let result: Vec<(String,)> = conn.query("SELECT NOW()").await.unwrap();
    assert_eq!(result.len(), 1);
    // Should look like "2024-01-15 12:34:56".
    assert!(
        result[0].0.contains('-'),
        "expected datetime string, got: {}",
        result[0].0
    );

    drop(conn);
}

#[tokio::test]
async fn boolean_literals() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    let result: Vec<(i64, i64)> = conn.query("SELECT TRUE, FALSE").await.unwrap();
    assert_eq!(result, vec![(1, 0)]);

    drop(conn);
}

#[tokio::test]
async fn show_tables() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    conn.query_drop("CREATE TABLE alpha (id INTEGER PRIMARY KEY)")
        .await
        .unwrap();
    conn.query_drop("CREATE TABLE beta (id INTEGER PRIMARY KEY)")
        .await
        .unwrap();

    let result: Vec<(String,)> = conn.query("SHOW TABLES").await.unwrap();
    let names: Vec<&str> = result.iter().map(|r| r.0.as_str()).collect();
    assert!(names.contains(&"alpha"), "got: {names:?}");
    assert!(names.contains(&"beta"), "got: {names:?}");

    drop(conn);
}

#[tokio::test]
async fn set_names_noop() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    // Should succeed without error (no-op).
    conn.query_drop("SET NAMES utf8mb4").await.unwrap();

    // Verify connection still works after.
    let result: Vec<(i64,)> = conn.query("SELECT 42").await.unwrap();
    assert_eq!(result, vec![(42,)]);

    drop(conn);
}

#[tokio::test]
async fn use_database_noop() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    // USE should succeed (SQLite has one database).
    conn.query_drop("SELECT 1").await.unwrap();
    // COM_INIT_DB is sent during connection setup via db_name("test").
    // If we got this far, it worked.

    drop(conn);
}

#[tokio::test]
async fn update_and_delete() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    conn.query_drop("CREATE TABLE items (id INTEGER PRIMARY KEY, qty INTEGER)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO items VALUES (1, 10)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO items VALUES (2, 20)")
        .await
        .unwrap();

    conn.query_drop("UPDATE items SET qty = 15 WHERE id = 1")
        .await
        .unwrap();

    let rows: Vec<(i64, i64)> = conn
        .query("SELECT id, qty FROM items ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![(1, 15), (2, 20)]);

    conn.query_drop("DELETE FROM items WHERE id = 2")
        .await
        .unwrap();

    let rows: Vec<(i64, i64)> = conn.query("SELECT id, qty FROM items").await.unwrap();
    assert_eq!(rows, vec![(1, 15)]);

    drop(conn);
}

#[tokio::test]
async fn multiple_connections() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;

    let mut conn1 = connect(port).await;
    conn1
        .query_drop("CREATE TABLE shared (id INTEGER PRIMARY KEY, val TEXT)")
        .await
        .unwrap();
    conn1
        .query_drop("INSERT INTO shared VALUES (1, 'from_conn1')")
        .await
        .unwrap();
    drop(conn1);

    // Second connection should see the data (same in-memory SQLite).
    let mut conn2 = connect(port).await;
    let rows: Vec<(i64, String)> = conn2.query("SELECT id, val FROM shared").await.unwrap();
    assert_eq!(rows, vec![(1, "from_conn1".into())]);

    drop(conn2);
}

// ── Prepared statement tests ────────────────────────────────────────────────

#[tokio::test]
async fn prepared_select_with_param() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    conn.query_drop("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO users VALUES (1, 'Alice')")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO users VALUES (2, 'Bob')")
        .await
        .unwrap();

    // Prepared SELECT with parameter binding.
    let rows: Vec<(i64, String)> = conn
        .exec("SELECT id, name FROM users WHERE id = ?", (1_i64,))
        .await
        .unwrap();
    assert_eq!(rows, vec![(1, "Alice".into())]);

    let rows: Vec<(i64, String)> = conn
        .exec("SELECT id, name FROM users WHERE id = ?", (2_i64,))
        .await
        .unwrap();
    assert_eq!(rows, vec![(2, "Bob".into())]);

    drop(conn);
}

#[tokio::test]
async fn prepared_select_expression_no_table() {
    // A prepared SELECT of a bare expression (no FROM clause) — e.g. the
    // `SELECT 1` liveness check some ORMs issue with prepare-emulation off.
    // Regressed with "2006 server has gone away": the frontend dropped the
    // connection because on_prepare and on_execute disagreed on column count
    // for a table-less expression column.
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    let rows: Vec<i64> = conn.exec("SELECT 1", ()).await.unwrap();
    assert_eq!(rows, vec![1]);

    // Also exercise a multi-column expression select and an aliased one.
    let rows: Vec<(i64, i64)> = conn.exec("SELECT 1 + 1, 40 + 2", ()).await.unwrap();
    assert_eq!(rows, vec![(2, 42)]);

    let rows: Vec<i64> = conn.exec("SELECT 7 AS answer", ()).await.unwrap();
    assert_eq!(rows, vec![7]);

    drop(conn);
}

#[tokio::test]
async fn prepared_insert() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    conn.query_drop("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, qty INTEGER)")
        .await
        .unwrap();

    // Prepared INSERT with parameters.
    conn.exec_drop(
        "INSERT INTO items (id, name, qty) VALUES (?, ?, ?)",
        (1_i64, "Widget", 10_i64),
    )
    .await
    .unwrap();

    conn.exec_drop(
        "INSERT INTO items (id, name, qty) VALUES (?, ?, ?)",
        (2_i64, "Gadget", 20_i64),
    )
    .await
    .unwrap();

    let rows: Vec<(i64, String, i64)> = conn
        .query("SELECT id, name, qty FROM items ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![(1, "Widget".into(), 10), (2, "Gadget".into(), 20),]
    );

    drop(conn);
}

#[tokio::test]
async fn prepared_update_and_delete() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    conn.query_drop("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO t VALUES (1, 'old')")
        .await
        .unwrap();

    conn.exec_drop("UPDATE t SET val = ? WHERE id = ?", ("new", 1_i64))
        .await
        .unwrap();

    let rows: Vec<(i64, String)> = conn.query("SELECT id, val FROM t").await.unwrap();
    assert_eq!(rows, vec![(1, "new".into())]);

    conn.exec_drop("DELETE FROM t WHERE id = ?", (1_i64,))
        .await
        .unwrap();

    let rows: Vec<(i64, String)> = conn.query("SELECT id, val FROM t").await.unwrap();
    assert!(rows.is_empty());

    drop(conn);
}

#[tokio::test]
async fn prepared_with_null_param() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    conn.query_drop("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
        .await
        .unwrap();

    conn.exec_drop(
        "INSERT INTO t (id, val) VALUES (?, ?)",
        (1_i64, Option::<String>::None),
    )
    .await
    .unwrap();

    let rows: Vec<(i64, Option<String>)> = conn.query("SELECT id, val FROM t").await.unwrap();
    assert_eq!(rows, vec![(1, None)]);

    drop(conn);
}

#[tokio::test]
async fn prepared_reuse_same_statement() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    conn.query_drop("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .await
        .unwrap();

    // Execute the same prepared statement multiple times.
    let stmt = conn.prep("INSERT INTO t (id) VALUES (?)").await.unwrap();

    conn.exec_drop(&stmt, (1_i64,)).await.unwrap();
    conn.exec_drop(&stmt, (2_i64,)).await.unwrap();
    conn.exec_drop(&stmt, (3_i64,)).await.unwrap();

    // Drop the prepared statement (sends COM_STMT_CLOSE).
    drop(stmt);

    let rows: Vec<(i64,)> = conn.query("SELECT id FROM t ORDER BY id").await.unwrap();
    assert_eq!(rows, vec![(1,), (2,), (3,)]);

    drop(conn);
}

// ── Translation gap tests ───────────────────────────────────────────────────

#[tokio::test]
async fn on_duplicate_key_update() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    conn.query_drop("CREATE TABLE kv (k TEXT PRIMARY KEY, v INTEGER)")
        .await
        .unwrap();

    conn.query_drop("INSERT INTO kv (k, v) VALUES ('a', 1)")
        .await
        .unwrap();

    // MySQL ON DUPLICATE KEY UPDATE -> SQLite ON CONFLICT DO UPDATE
    conn.query_drop("INSERT INTO kv (k, v) VALUES ('a', 99) ON DUPLICATE KEY UPDATE v = 99")
        .await
        .unwrap();

    let rows: Vec<(String, i64)> = conn
        .query("SELECT k, v FROM kv WHERE k = 'a'")
        .await
        .unwrap();
    assert_eq!(rows, vec![("a".into(), 99)]);

    // Insert new row (no conflict).
    conn.query_drop("INSERT INTO kv (k, v) VALUES ('b', 2) ON DUPLICATE KEY UPDATE v = 2")
        .await
        .unwrap();

    let rows: Vec<(String, i64)> = conn.query("SELECT k, v FROM kv ORDER BY k").await.unwrap();
    assert_eq!(rows, vec![("a".into(), 99), ("b".into(), 2)]);

    drop(conn);
}

// ── Transaction tests ──────────────────────────────────────────────────────

#[tokio::test]
async fn transaction_commit() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    conn.query_drop("CREATE TABLE txn_t (id INTEGER PRIMARY KEY, val TEXT)")
        .await
        .unwrap();

    conn.query_drop("BEGIN").await.unwrap();
    conn.query_drop("INSERT INTO txn_t VALUES (1, 'inside_txn')")
        .await
        .unwrap();
    conn.query_drop("COMMIT").await.unwrap();

    // Data should be visible after commit.
    let rows: Vec<(i64, String)> = conn.query("SELECT id, val FROM txn_t").await.unwrap();
    assert_eq!(rows, vec![(1, "inside_txn".into())]);

    drop(conn);
}

#[tokio::test]
async fn transaction_rollback() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    conn.query_drop("CREATE TABLE txn_rb (id INTEGER PRIMARY KEY, val TEXT)")
        .await
        .unwrap();

    conn.query_drop("INSERT INTO txn_rb VALUES (1, 'before')")
        .await
        .unwrap();

    conn.query_drop("BEGIN").await.unwrap();
    conn.query_drop("INSERT INTO txn_rb VALUES (2, 'rolled_back')")
        .await
        .unwrap();
    conn.query_drop("ROLLBACK").await.unwrap();

    // Only the row inserted before the transaction should exist.
    let rows: Vec<(i64, String)> = conn
        .query("SELECT id, val FROM txn_rb ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![(1, "before".into())]);

    drop(conn);
}

#[tokio::test]
async fn transaction_atomicity() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    conn.query_drop("CREATE TABLE txn_atom (id INTEGER PRIMARY KEY, val INTEGER)")
        .await
        .unwrap();

    conn.query_drop("INSERT INTO txn_atom VALUES (1, 100)")
        .await
        .unwrap();

    // Begin a transaction, update, then rollback — value should remain 100.
    conn.query_drop("BEGIN").await.unwrap();
    conn.query_drop("UPDATE txn_atom SET val = 200 WHERE id = 1")
        .await
        .unwrap();
    conn.query_drop("ROLLBACK").await.unwrap();

    let rows: Vec<(i64, i64)> = conn.query("SELECT id, val FROM txn_atom").await.unwrap();
    assert_eq!(rows, vec![(1, 100)]);

    drop(conn);
}

#[tokio::test]
async fn information_schema_tables() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    conn.query_drop("CREATE TABLE users (id INTEGER PRIMARY KEY)")
        .await
        .unwrap();
    conn.query_drop("CREATE TABLE posts (id INTEGER PRIMARY KEY)")
        .await
        .unwrap();

    // The client's own projection applies: one TABLE_NAME column.
    let rows: Vec<(String,)> = conn
        .query("SELECT TABLE_NAME FROM information_schema.tables")
        .await
        .unwrap();
    let names: Vec<&str> = rows.iter().map(|r| r.0.as_str()).collect();
    assert!(names.contains(&"users"), "got: {names:?}");
    assert!(names.contains(&"posts"), "got: {names:?}");

    drop(conn);
}

#[tokio::test]
async fn information_schema_columns() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    conn.query_drop("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, email TEXT)")
        .await
        .unwrap();

    // Returns TABLE_NAME, COLUMN_NAME, IS_NULLABLE, DATA_TYPE, COLUMN_DEFAULT, ORDINAL_POSITION.
    let rows: Vec<mysql_async::Row> = conn
        .query("SELECT TABLE_NAME, COLUMN_NAME FROM information_schema.columns WHERE TABLE_NAME = 'users'")
        .await
        .unwrap();
    assert!(
        rows.len() >= 3,
        "expected at least 3 columns, got {}",
        rows.len()
    );
    // Check that column names are present in the result.
    let col_names: Vec<String> = rows
        .iter()
        .map(|r| r.get::<String, _>(1).unwrap_or_default())
        .collect();
    assert!(col_names.contains(&"id".to_string()), "got: {col_names:?}");
    assert!(
        col_names.contains(&"name".to_string()),
        "got: {col_names:?}"
    );
    assert!(
        col_names.contains(&"email".to_string()),
        "got: {col_names:?}"
    );

    drop(conn);
}

#[tokio::test]
async fn describe_table() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    conn.query_drop("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, qty INTEGER)")
        .await
        .unwrap();

    // DESCRIBE should return column info via PRAGMA table_info.
    let rows: Vec<mysql_async::Row> = conn.query("DESCRIBE items").await.unwrap();
    assert!(
        rows.len() >= 3,
        "expected at least 3 columns, got {}",
        rows.len()
    );

    drop(conn);
}

/// Regression test for the "one shared rusqlite Connection" bug.
///
/// Two MySQL clients on the same litewire instance. Client A opens a
/// transaction and inserts a row; client B must NOT see that row until
/// A commits, and B's own COMMIT (which SQLite rejects because B has no
/// open tx) must not affect A. Before this PR the two clients shared one
/// backend `Connection`, so B saw the uncommitted row and either client's
/// COMMIT could finalize A's tx.
#[tokio::test]
async fn two_client_transaction_isolation() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut a = connect(port).await;
    let mut b = connect(port).await;

    a.query_drop("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
        .await
        .unwrap();

    a.query_drop("BEGIN").await.unwrap();
    a.query_drop("INSERT INTO t VALUES (1, 'from-a')")
        .await
        .unwrap();

    // B must not see A's uncommitted row.
    let count: Vec<(i64,)> = b.query("SELECT COUNT(*) FROM t").await.unwrap();
    assert_eq!(
        count[0].0, 0,
        "B saw A's uncommitted row -- isolation broken"
    );

    // B's rogue COMMIT (there is no open tx on B) must not touch A's tx.
    // SQLite returns an error; we don't care about the error, only that A
    // can still commit afterwards.
    let _ = b.query_drop("COMMIT").await;

    a.query_drop("COMMIT").await.unwrap();

    // Now both clients see the committed row.
    let count: Vec<(i64,)> = b.query("SELECT COUNT(*) FROM t").await.unwrap();
    assert_eq!(count[0].0, 1);
    let rows: Vec<(i64, String)> = a.query("SELECT id, v FROM t").await.unwrap();
    assert_eq!(rows, vec![(1, "from-a".into())]);

    drop(a);
    drop(b);
}

/// Regression test: BEGIN on client A must not leak transaction state
/// into client B. Verifies that B can immediately open its OWN
/// transaction without inheriting A's.
///
/// Under the shared-`Mutex<Connection>` bug B's `BEGIN` would fail with
/// "cannot start a transaction within a transaction" because rusqlite
/// would see BEGIN twice on the same handle. The specifics of which
/// writer wins the SQLite write lock are secondary; the essential
/// property is that both `BEGIN`s succeed and are seen as *distinct*
/// transactions.
#[tokio::test]
async fn two_client_independent_transactions() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut a = connect(port).await;
    let mut b = connect(port).await;

    a.query_drop("CREATE TABLE t (id INTEGER PRIMARY KEY, who TEXT)")
        .await
        .unwrap();

    // Both clients open their own transactions. Under the old shared-
    // conn bug, B's BEGIN would either fail with a nested-txn error or
    // (worse) silently no-op inside A's txn.
    a.query_drop("BEGIN").await.unwrap();
    b.query_drop("BEGIN").await.unwrap();

    // A writes inside its tx. B stays read-only for this test to avoid
    // SQLite's single-writer lock -- the goal is to prove txn state is
    // isolated, not to test concurrent writers (which SQLite serializes
    // by design).
    a.query_drop("INSERT INTO t VALUES (1, 'A')").await.unwrap();

    // B, on its own txn, must not see A's uncommitted write. This is
    // the READ side of the same isolation guarantee.
    let count: Vec<(i64,)> = b.query("SELECT COUNT(*) FROM t").await.unwrap();
    assert_eq!(
        count[0].0, 0,
        "B saw A's uncommitted row from within its own txn"
    );

    // B ends its own tx (nothing to commit or rollback -- but this
    // proves the txn actually exists and is B's own).
    b.query_drop("ROLLBACK").await.unwrap();

    // A commits.
    a.query_drop("COMMIT").await.unwrap();

    let rows: Vec<(i64, String)> = a.query("SELECT id, who FROM t").await.unwrap();
    assert_eq!(rows, vec![(1, "A".into())]);

    drop(a);
    drop(b);
}

/// `ALTER TABLE ... ADD CONSTRAINT FOREIGN KEY` (and its `DROP FOREIGN KEY`
/// down-migration) have no in-place SQLite form, so litewire rebuilds the
/// table. The migration-ORM pattern — add the FK as its own statement after
/// the table exists — must preserve existing rows and leave the FK in the
/// stored schema. (SHOW CREATE still omits FKs — a separate gap — so this
/// reads `sqlite_master` to check the real definition.)
#[tokio::test]
async fn alter_table_add_and_drop_foreign_key_rebuilds_and_preserves_rows() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    conn.query_drop("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
        .await
        .unwrap();
    conn.query_drop("CREATE TABLE posts (id INTEGER PRIMARY KEY, user_id INTEGER, title TEXT)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO users (id, name) VALUES (1, 'Alice')")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO posts (id, user_id, title) VALUES (10, 1, 'hello')")
        .await
        .unwrap();

    conn.query_drop(
        "ALTER TABLE posts ADD CONSTRAINT fk_posts_user \
         FOREIGN KEY (user_id) REFERENCES users (id) ON DELETE CASCADE",
    )
    .await
    .expect("ADD CONSTRAINT FOREIGN KEY must translate to a table rebuild, not fail on SQLite");

    // The row written before the rebuild survived it.
    let rows: Vec<(i64, i64, String)> = conn
        .query("SELECT id, user_id, title FROM posts ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![(10, 1, "hello".into())]);

    // The FK is now in the stored table definition.
    let master: Vec<(String,)> = conn
        .query("SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'posts'")
        .await
        .unwrap();
    let ddl = master[0].0.to_ascii_uppercase();
    assert!(
        ddl.contains("FOREIGN KEY"),
        "stored schema missing FK:\n{}",
        master[0].0
    );
    assert!(ddl.contains("REFERENCES USERS"), "{}", master[0].0);
    assert!(ddl.contains("ON DELETE CASCADE"), "{}", master[0].0);

    // Down-migration: drop it by name, another rebuild.
    conn.query_drop("ALTER TABLE posts DROP FOREIGN KEY fk_posts_user")
        .await
        .expect("DROP FOREIGN KEY must translate to a table rebuild");

    let master2: Vec<(String,)> = conn
        .query("SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'posts'")
        .await
        .unwrap();
    assert!(
        !master2[0].0.to_ascii_uppercase().contains("FOREIGN KEY"),
        "FK should be gone after DROP:\n{}",
        master2[0].0
    );

    // Rows still present after the second rebuild.
    let rows2: Vec<(i64,)> = conn
        .query("SELECT id FROM posts ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows2, vec![(10,)]);

    drop(conn);
}

/// Rebuilding a *referenced* (parent) table must not touch its children.
///
/// The rebuild drops the old table, and with foreign keys enforced a `DROP
/// TABLE` of a parent performs an implicit `DELETE` that fires `ON DELETE
/// CASCADE` -- silently wiping the child rows. SQLite's documented
/// table-rebuild procedure turns enforcement off around the rebuild.
#[tokio::test]
async fn rebuilding_a_parent_table_does_not_cascade_delete_children() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    conn.query_drop("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
        .await
        .unwrap();
    conn.query_drop("CREATE TABLE posts (id INTEGER PRIMARY KEY, user_id INTEGER, title TEXT)")
        .await
        .unwrap();
    conn.query_drop(
        "ALTER TABLE posts ADD CONSTRAINT fk \
         FOREIGN KEY (user_id) REFERENCES users (id) ON DELETE CASCADE",
    )
    .await
    .unwrap();
    conn.query_drop("INSERT INTO users (id, name) VALUES (1, 'Alice')")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO posts (id, user_id, title) VALUES (10, 1, 'hello')")
        .await
        .unwrap();

    // The FK is really there (and enforced on this backend).
    let master: Vec<(String,)> = conn
        .query("SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'posts'")
        .await
        .unwrap();
    assert!(
        master[0]
            .0
            .to_ascii_uppercase()
            .contains("ON DELETE CASCADE")
    );

    // Rebuild the PARENT.
    conn.query_drop("ALTER TABLE users MODIFY name VARCHAR(255) NOT NULL")
        .await
        .unwrap();

    let users: Vec<(i64, String)> = conn.query("SELECT id, name FROM users").await.unwrap();
    assert_eq!(users, vec![(1, "Alice".into())]);
    let posts: Vec<(i64, i64, String)> = conn
        .query("SELECT id, user_id, title FROM posts")
        .await
        .unwrap();
    assert_eq!(
        posts,
        vec![(10, 1, "hello".into())],
        "child row was cascade-deleted by the parent rebuild"
    );

    // Enforcement is back on afterwards: deleting the parent cascades.
    conn.query_drop("DELETE FROM users WHERE id = 1")
        .await
        .unwrap();
    let left: Vec<(i64,)> = conn.query("SELECT COUNT(*) FROM posts").await.unwrap();
    assert_eq!(left, vec![(0,)], "FK enforcement was not restored");

    drop(conn);
}

/// With enforcement suspended for the rebuild, `ADD CONSTRAINT FOREIGN KEY`
/// over rows that already violate it must still be refused (as MySQL does),
/// leaving the table untouched and enforcement restored.
#[tokio::test]
async fn add_foreign_key_over_orphan_rows_is_refused() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    conn.query_drop("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
        .await
        .unwrap();
    conn.query_drop("CREATE TABLE posts (id INTEGER PRIMARY KEY, user_id INTEGER)")
        .await
        .unwrap();
    // FKs are not yet declared, so an orphan row is accepted.
    conn.query_drop("INSERT INTO posts (id, user_id) VALUES (10, 99)")
        .await
        .unwrap();

    let res = conn
        .query_drop(
            "ALTER TABLE posts ADD CONSTRAINT fk \
             FOREIGN KEY (user_id) REFERENCES users (id)",
        )
        .await;
    match res {
        Err(mysql_async::Error::Server(e)) => {
            assert_eq!(e.code, 1452, "expected ER_NO_REFERENCED_ROW_2, got {e:?}")
        }
        other => panic!("orphan rows must block ADD CONSTRAINT with 1452, got {other:?}"),
    }
    // Enforcement was restored: a fresh orphan insert is still checked later.
    let fk: Vec<(i64,)> = conn.query("PRAGMA foreign_keys").await.unwrap();
    assert_eq!(fk, vec![(1,)], "FK enforcement not restored after refusal");

    let master: Vec<(String,)> = conn
        .query("SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'posts'")
        .await
        .unwrap();
    assert!(!master[0].0.to_ascii_uppercase().contains("FOREIGN KEY"));
    let rows: Vec<(i64,)> = conn.query("SELECT id FROM posts").await.unwrap();
    assert_eq!(rows, vec![(10,)]);

    drop(conn);
}

/// A multi-statement packet `BEGIN; ALTER TABLE ... ADD CONSTRAINT ...` flips
/// the session into a transaction part-way through the packet. Foreign-key
/// enforcement must neither be suspended for the in-transaction rebuild nor
/// silently left off afterwards: after COMMIT it is on, orphan inserts are
/// rejected and a parent delete still cascades.
#[tokio::test]
async fn begin_then_add_foreign_key_packet_keeps_enforcement() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    conn.query_drop("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
        .await
        .unwrap();
    conn.query_drop("CREATE TABLE posts (id INTEGER PRIMARY KEY, user_id INTEGER)")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO users (id, name) VALUES (1, 'Alice')")
        .await
        .unwrap();
    conn.query_drop("INSERT INTO posts (id, user_id) VALUES (10, 1)")
        .await
        .unwrap();

    conn.query_drop(
        "BEGIN; ALTER TABLE posts ADD CONSTRAINT fk \
         FOREIGN KEY (user_id) REFERENCES users (id) ON DELETE CASCADE",
    )
    .await
    .expect("multi-statement BEGIN; ALTER ... ADD CONSTRAINT");
    conn.query_drop("COMMIT").await.unwrap();

    let fk: Vec<(i64,)> = conn.query("PRAGMA foreign_keys").await.unwrap();
    assert_eq!(fk, vec![(1,)], "FK enforcement leaked off after the packet");

    // An orphan insert is rejected.
    assert!(
        conn.query_drop("INSERT INTO posts (id, user_id) VALUES (11, 99)")
            .await
            .is_err(),
        "orphan insert accepted: enforcement is off"
    );

    // A parent delete still cascades.
    conn.query_drop("DELETE FROM users WHERE id = 1")
        .await
        .unwrap();
    let left: Vec<(i64,)> = conn.query("SELECT COUNT(*) FROM posts").await.unwrap();
    assert_eq!(left, vec![(0,)], "parent delete did not cascade");

    drop(conn);
}

/// Faithful column-type reflection across every MySQL surface a client (and
/// `mysqldump`) reads: `DESCRIBE`, `SHOW FULL COLUMNS`, `SHOW CREATE TABLE`
/// and `information_schema.columns`. This is the CakePHP-UUID case and the
/// wider type-fidelity matrix end to end over the real wire.
///
/// The storage affinity is proven unchanged (`typeof`) so the fidelity is a
/// reflection-only overlay, never a change to how values are stored.
#[tokio::test]
async fn faithful_column_types_across_all_surfaces() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut conn = connect(port).await;

    conn.query_drop(
        "CREATE TABLE grid (\
         id char(36) NOT NULL, \
         name varchar(255) NOT NULL, \
         price decimal(10,2), \
         qty decimal(10), \
         flag tinyint(1), \
         created datetime(6), \
         payload json, \
         bin binary(16), \
         status enum('Alpha','Beta'), \
         PRIMARY KEY (id))",
    )
    .await
    .unwrap();
    // Two secondary keys, created UNIQUE-then-plain, to pin SHOW CREATE key
    // ordering (UNIQUE before KEY, stable across a replay).
    conn.query_drop("CREATE UNIQUE INDEX uq_name ON grid (name)")
        .await
        .unwrap();
    conn.query_drop("CREATE INDEX k_created ON grid (created)")
        .await
        .unwrap();

    // The full-type (COLUMN_TYPE) a client should see per column. Note the
    // mixed-case enum members (`'Alpha'`, not `'alpha'`) — the member list is
    // case-sensitive data and must not be folded. The single-argument
    // `decimal(10)` and fractional `datetime(6)` carry their precision.
    let cols = [
        "id", "name", "price", "qty", "flag", "created", "payload", "bin", "status",
    ];
    let expect_type = |col: &str| -> &'static str {
        match col {
            "id" => "char(36)",
            "name" => "varchar(255)",
            "price" => "decimal(10,2)",
            "qty" => "decimal(10)",
            "flag" => "tinyint(1)",
            "created" => "datetime(6)",
            "payload" => "json",
            "bin" => "binary(16)",
            "status" => "enum('Alpha','Beta')",
            other => panic!("unexpected column {other}"),
        }
    };

    // ── DESCRIBE grid (Field, Type) ────────────────────────────────────────
    let described: HashMap<String, String> = conn
        .query::<mysql_async::Row, _>("DESCRIBE grid")
        .await
        .unwrap()
        .iter()
        .map(|r| {
            (
                r.get::<String, _>("Field").unwrap(),
                r.get::<String, _>("Type").unwrap(),
            )
        })
        .collect();
    for col in cols {
        assert_eq!(described[col], expect_type(col), "DESCRIBE Type for {col}");
    }

    // ── SHOW FULL COLUMNS FROM grid (Field, Type) ──────────────────────────
    let full_cols: HashMap<String, String> = conn
        .query::<mysql_async::Row, _>("SHOW FULL COLUMNS FROM grid")
        .await
        .unwrap()
        .iter()
        .map(|r| {
            (
                r.get::<String, _>("Field").unwrap(),
                r.get::<String, _>("Type").unwrap(),
            )
        })
        .collect();
    for col in cols {
        assert_eq!(
            full_cols[col],
            expect_type(col),
            "SHOW FULL COLUMNS Type for {col}"
        );
    }

    // ── information_schema.columns (DATA_TYPE, COLUMN_TYPE, and the numeric /
    //    character detail fields) ─────────────────────────────────────────
    let is_rows: Vec<mysql_async::Row> = conn
        .query(
            "SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, CHARACTER_MAXIMUM_LENGTH, \
             NUMERIC_PRECISION, NUMERIC_SCALE \
             FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'grid'",
        )
        .await
        .unwrap();
    let mut seen = std::collections::HashSet::new();
    for r in &is_rows {
        let name: String = r.get("COLUMN_NAME").unwrap();
        let data_type: String = r.get("DATA_TYPE").unwrap();
        let column_type: String = r.get("COLUMN_TYPE").unwrap();
        let char_max: Option<i64> = r.get("CHARACTER_MAXIMUM_LENGTH").unwrap();
        let precision: Option<i64> = r.get("NUMERIC_PRECISION").unwrap();
        let scale: Option<i64> = r.get("NUMERIC_SCALE").unwrap();
        seen.insert(name.clone());

        assert_eq!(column_type, expect_type(&name), "COLUMN_TYPE for {name}");
        let expect_bare = match name.as_str() {
            "id" => "char",
            "name" => "varchar",
            "price" | "qty" => "decimal",
            "flag" => "tinyint",
            "created" => "datetime",
            "payload" => "json",
            "bin" => "binary",
            "status" => "enum",
            _ => unreachable!(),
        };
        assert_eq!(data_type, expect_bare, "DATA_TYPE for {name}");

        match name.as_str() {
            "name" => assert_eq!(
                char_max,
                Some(255),
                "CHARACTER_MAXIMUM_LENGTH for varchar(255)"
            ),
            "id" => assert_eq!(char_max, Some(36), "CHARACTER_MAXIMUM_LENGTH for char(36)"),
            "price" => {
                assert_eq!(precision, Some(10), "NUMERIC_PRECISION for decimal(10,2)");
                assert_eq!(scale, Some(2), "NUMERIC_SCALE for decimal(10,2)");
            }
            // Single-argument decimal: precision from the overlay, scale 0.
            "qty" => {
                assert_eq!(precision, Some(10), "NUMERIC_PRECISION for decimal(10)");
                assert_eq!(scale, Some(0), "NUMERIC_SCALE for decimal(10)");
            }
            _ => {}
        }
    }
    for col in cols {
        assert!(
            seen.contains(col),
            "information_schema.columns missing {col}"
        );
    }

    // ── SHOW CREATE TABLE grid: valid MySQL DDL from the resolver ───────────
    let create: Vec<mysql_async::Row> = conn.query("SHOW CREATE TABLE grid").await.unwrap();
    let ddl: String = create[0].get::<String, _>(1).unwrap();
    for needle in [
        "CREATE TABLE `grid`",
        "`id` char(36) NOT NULL",
        "`name` varchar(255) NOT NULL",
        // Nullable, no explicit default -> MySQL emits `DEFAULT NULL`.
        "`price` decimal(10,2) DEFAULT NULL",
        "`qty` decimal(10) DEFAULT NULL",
        "`flag` tinyint(1)",
        "`created` datetime(6)",
        "`payload` json",
        "`bin` binary(16)",
        // Enum members keep their declared case.
        "`status` enum('Alpha','Beta')",
        "PRIMARY KEY (`id`)",
        "UNIQUE KEY `uq_name` (`name`)",
        "KEY `k_created` (`created`)",
        "ENGINE=",
        "DEFAULT CHARSET=",
    ] {
        assert!(
            ddl.contains(needle),
            "SHOW CREATE TABLE missing {needle:?}:\n{ddl}"
        );
    }
    // Key order is stable and MySQL-shaped: UNIQUE KEY before plain KEY.
    assert!(
        ddl.find("UNIQUE KEY `uq_name`").unwrap() < ddl.find("KEY `k_created`").unwrap(),
        "SHOW CREATE TABLE key order (UNIQUE before KEY):\n{ddl}"
    );

    // ── storage proof: the affinity is unchanged ──────────────────────────
    conn.query_drop(
        "INSERT INTO grid (id, name, price) \
         VALUES ('11111111-1111-1111-1111-111111111111', 'x', 12)",
    )
    .await
    .unwrap();
    let id_storage: Vec<String> = conn
        .query("SELECT typeof(id) FROM grid LIMIT 1")
        .await
        .unwrap();
    assert_eq!(
        id_storage,
        vec!["text".to_string()],
        "id must still store text"
    );
    // decimal keeps REAL affinity: an integer-valued insert reads back as real.
    let price_storage: Vec<String> = conn
        .query("SELECT typeof(price) FROM grid LIMIT 1")
        .await
        .unwrap();
    assert_eq!(
        price_storage,
        vec!["real".to_string()],
        "decimal must keep REAL affinity"
    );

    drop(conn);
}
