//! End-to-end test: TDS (SQL Server) client -> litewire -> SQLite.
//!
//! Starts a litewire TDS frontend on a random port, connects with
//! `tiberius`, and exercises basic SQL operations through the full stack.

#![cfg(feature = "tds")]

use std::net::SocketAddr;

use tiberius::{AuthMethod, Client, Config, EncryptionLevel};
use tokio::net::TcpListener;
use tokio_util::compat::TokioAsyncWriteCompatExt;

/// Find a free port by binding to :0.
async fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap().port()
}

/// Start litewire with a TDS frontend on the given port, backed by in-memory SQLite.
async fn start_litewire(port: u16) -> tokio::task::JoinHandle<()> {
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let backend = litewire::backend::Rusqlite::memory().unwrap();
    let config = litewire::litewire_tds::TdsFrontendConfig {
        listen: addr,
        max_connections: 0,
        log_failed_sql: false,
    };
    let frontend = litewire::litewire_tds::TdsFrontend::new(config, std::sync::Arc::new(backend));

    tokio::spawn(async move {
        frontend.serve().await.unwrap();
    })
}

/// Connect to litewire's TDS frontend with retry.
async fn connect(port: u16) -> Client<tokio_util::compat::Compat<tokio::net::TcpStream>> {
    let mut config = Config::new();
    config.host("127.0.0.1");
    config.port(port);
    config.authentication(AuthMethod::sql_server("sa", "password"));
    config.encryption(EncryptionLevel::NotSupported);
    config.trust_cert();

    for i in 0..20 {
        match tokio::net::TcpStream::connect(format!("127.0.0.1:{port}")).await {
            Ok(tcp) => {
                tcp.set_nodelay(true).unwrap();
                match Client::connect(config.clone(), tcp.compat_write()).await {
                    Ok(client) => return client,
                    Err(_) if i < 19 => {
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                        // Need a new config since we consumed it
                        config = Config::new();
                        config.host("127.0.0.1");
                        config.port(port);
                        config.authentication(AuthMethod::sql_server("sa", "password"));
                        config.encryption(EncryptionLevel::NotSupported);
                        config.trust_cert();
                    }
                    Err(e) => panic!("TDS connect failed after retries: {e}"),
                }
            }
            Err(_) if i < 19 => {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            Err(e) => panic!("TCP connect failed after retries: {e}"),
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

// ── Simple query tests ─────────────────────────────────────────────────────

#[tokio::test]
async fn select_literal() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut client = connect(port).await;

    let stream = client.simple_query("SELECT 1 + 2").await.unwrap();
    let row = stream.into_row().await.unwrap().unwrap();
    // Expression results infer type from value — i64 for integers.
    let val: i64 = row.get(0).unwrap();
    assert_eq!(val, 3);
}

#[tokio::test]
async fn create_table_insert_select() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut client = connect(port).await;

    client
        .simple_query("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    client
        .simple_query("INSERT INTO users (id, name) VALUES (1, 'Alice')")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
    client
        .simple_query("INSERT INTO users (id, name) VALUES (2, 'Bob')")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    let stream = client
        .simple_query("SELECT id, name FROM users ORDER BY id")
        .await
        .unwrap();
    let rows = stream.into_first_result().await.unwrap();
    assert_eq!(rows.len(), 2);

    let name: &str = rows[0].get(1).unwrap();
    assert_eq!(name, "Alice");

    let name: &str = rows[1].get(1).unwrap();
    assert_eq!(name, "Bob");
}

#[tokio::test]
async fn update_and_delete() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut client = connect(port).await;

    client
        .simple_query("CREATE TABLE items (id INTEGER PRIMARY KEY, qty INTEGER)")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
    client
        .simple_query("INSERT INTO items VALUES (1, 10)")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
    client
        .simple_query("INSERT INTO items VALUES (2, 20)")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    client
        .simple_query("UPDATE items SET qty = 15 WHERE id = 1")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    let stream = client
        .simple_query("SELECT id, qty FROM items ORDER BY id")
        .await
        .unwrap();
    let rows = stream.into_first_result().await.unwrap();
    assert_eq!(rows.len(), 2);

    let qty: i64 = rows[0].get(1).unwrap();
    assert_eq!(qty, 15);

    client
        .simple_query("DELETE FROM items WHERE id = 2")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    let stream = client
        .simple_query("SELECT id, qty FROM items")
        .await
        .unwrap();
    let rows = stream.into_first_result().await.unwrap();
    assert_eq!(rows.len(), 1);
}

#[tokio::test]
async fn empty_table_query() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut client = connect(port).await;

    client
        .simple_query("CREATE TABLE empty_t (id INTEGER PRIMARY KEY, val TEXT)")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    let stream = client.simple_query("SELECT * FROM empty_t").await.unwrap();
    let rows = stream.into_first_result().await.unwrap();
    assert!(rows.is_empty());
}

#[tokio::test]
async fn drop_table() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut client = connect(port).await;

    client
        .simple_query("CREATE TABLE temp_t (id INTEGER PRIMARY KEY)")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    client
        .simple_query("DROP TABLE temp_t")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    // Selecting from dropped table should fail.
    let result = client.simple_query("SELECT * FROM temp_t").await;
    assert!(result.is_err());
}

#[tokio::test]
async fn null_handling() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut client = connect(port).await;

    client
        .simple_query("CREATE TABLE nullable (id INTEGER PRIMARY KEY, val TEXT)")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    client
        .simple_query("INSERT INTO nullable VALUES (1, NULL)")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
    client
        .simple_query("INSERT INTO nullable VALUES (2, 'present')")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    let stream = client
        .simple_query("SELECT id, val FROM nullable ORDER BY id")
        .await
        .unwrap();
    let rows = stream.into_first_result().await.unwrap();
    assert_eq!(rows.len(), 2);

    let val: Option<&str> = rows[0].get(1);
    assert!(val.is_none());

    let val: Option<&str> = rows[1].get(1);
    assert_eq!(val, Some("present"));
}

#[tokio::test]
async fn multiple_connections() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;

    {
        let mut client1 = connect(port).await;
        client1
            .simple_query("CREATE TABLE shared (id INTEGER PRIMARY KEY, val TEXT)")
            .await
            .unwrap()
            .into_results()
            .await
            .unwrap();
        client1
            .simple_query("INSERT INTO shared VALUES (1, 'from_conn1')")
            .await
            .unwrap()
            .into_results()
            .await
            .unwrap();
    }
    // client1 dropped

    let mut client2 = connect(port).await;
    let stream = client2
        .simple_query("SELECT id, val FROM shared")
        .await
        .unwrap();
    let rows = stream.into_first_result().await.unwrap();
    assert_eq!(rows.len(), 1);
    let val: &str = rows[0].get(1).unwrap();
    assert_eq!(val, "from_conn1");
}

#[tokio::test]
async fn large_result_set() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut client = connect(port).await;

    client
        .simple_query("CREATE TABLE big_t (id INTEGER PRIMARY KEY, val TEXT)")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    // Insert 100 rows.
    for i in 0..100 {
        client
            .simple_query(&format!("INSERT INTO big_t VALUES ({i}, 'row_{i}')"))
            .await
            .unwrap()
            .into_results()
            .await
            .unwrap();
    }

    let stream = client
        .simple_query("SELECT id, val FROM big_t ORDER BY id")
        .await
        .unwrap();
    let rows = stream.into_first_result().await.unwrap();
    assert_eq!(rows.len(), 100);
}

// ── Transaction tests ──────────────────────────────────────────────────────

#[tokio::test]
async fn transaction_commit() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut client = connect(port).await;

    client
        .simple_query("CREATE TABLE txn_t (id INTEGER PRIMARY KEY, val TEXT)")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    client
        .simple_query("BEGIN TRANSACTION")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
    client
        .simple_query("INSERT INTO txn_t VALUES (1, 'inside_txn')")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
    client
        .simple_query("COMMIT")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    // Data should be visible after commit.
    let stream = client
        .simple_query("SELECT id, val FROM txn_t")
        .await
        .unwrap();
    let rows = stream.into_first_result().await.unwrap();
    assert_eq!(rows.len(), 1);
    let val: &str = rows[0].get(1).unwrap();
    assert_eq!(val, "inside_txn");
}

#[tokio::test]
async fn transaction_rollback() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut client = connect(port).await;

    client
        .simple_query("CREATE TABLE txn_rb (id INTEGER PRIMARY KEY, val TEXT)")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    client
        .simple_query("INSERT INTO txn_rb VALUES (1, 'before')")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    client
        .simple_query("BEGIN TRANSACTION")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
    client
        .simple_query("INSERT INTO txn_rb VALUES (2, 'rolled_back')")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
    client
        .simple_query("ROLLBACK")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    // Only the row inserted before the transaction should exist.
    let stream = client
        .simple_query("SELECT id, val FROM txn_rb ORDER BY id")
        .await
        .unwrap();
    let rows = stream.into_first_result().await.unwrap();
    assert_eq!(rows.len(), 1);
    let val: &str = rows[0].get(1).unwrap();
    assert_eq!(val, "before");
}

#[tokio::test]
async fn transaction_atomicity() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut client = connect(port).await;

    client
        .simple_query("CREATE TABLE txn_atom (id INTEGER PRIMARY KEY, val INTEGER)")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    client
        .simple_query("INSERT INTO txn_atom VALUES (1, 100)")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    // Begin a transaction, update, then rollback — value should remain 100.
    client
        .simple_query("BEGIN TRANSACTION")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
    client
        .simple_query("UPDATE txn_atom SET val = 200 WHERE id = 1")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
    client
        .simple_query("ROLLBACK")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    let stream = client
        .simple_query("SELECT id, val FROM txn_atom")
        .await
        .unwrap();
    let rows = stream.into_first_result().await.unwrap();
    assert_eq!(rows.len(), 1);
    let val: i64 = rows[0].get(1).unwrap();
    assert_eq!(val, 100);
}

// ── T-SQL specific translation tests ───────────────────────────────────────

#[tokio::test]
async fn getdate_translates() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut client = connect(port).await;

    let stream = client.simple_query("SELECT GETDATE()").await.unwrap();
    let row = stream.into_row().await.unwrap().unwrap();
    let val: &str = row.get(0).unwrap();
    // Should look like a datetime string.
    assert!(val.contains('-'), "expected datetime string, got: {val}",);
}

#[tokio::test]
async fn integer_column_types() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut client = connect(port).await;

    client
        .simple_query("CREATE TABLE typed_ints (id INTEGER PRIMARY KEY, count INTEGER)")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    client
        .simple_query("INSERT INTO typed_ints VALUES (1, 42)")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    let stream = client
        .simple_query("SELECT id, count FROM typed_ints WHERE id = 1")
        .await
        .unwrap();
    let row = stream.into_row().await.unwrap().unwrap();
    let count: i64 = row.get(1).unwrap();
    assert_eq!(count, 42);
}

#[tokio::test]
async fn float_column_types() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut client = connect(port).await;

    client
        .simple_query("CREATE TABLE typed_floats (id INTEGER PRIMARY KEY, val REAL)")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    client
        .simple_query("INSERT INTO typed_floats VALUES (1, 2.75)")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    let stream = client
        .simple_query("SELECT val FROM typed_floats WHERE id = 1")
        .await
        .unwrap();
    let row = stream.into_row().await.unwrap().unwrap();
    let val: f64 = row.get(0).unwrap();
    assert!((val - 2.75).abs() < 0.001);
}

// ── Parameterized queries (sp_executesql) ──────────────────────────────────

#[tokio::test]
async fn parameterized_insert_and_select() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut client = connect(port).await;

    client
        .simple_query("CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT, score REAL)")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    // tiberius sends these as sp_executesql with `@P1 int,@P2 nvarchar(..)`.
    let res = client
        .execute(
            "INSERT INTO people (id, name, score) VALUES (@P1, @P2, @P3)",
            &[&7i32, &"Alice", &1.5f64],
        )
        .await
        .unwrap();
    assert_eq!(res.total(), 1);
    client
        .execute(
            "INSERT INTO people (id, name, score) VALUES (@P1, @P2, @P3)",
            &[&8i32, &"Zoe \u{00e9}", &2.5f64],
        )
        .await
        .unwrap();

    // The bound values must have landed -- not NULLs.
    let rows = client
        .query(
            "SELECT id, name, score FROM people WHERE id = @P1",
            &[&7i32],
        )
        .await
        .unwrap()
        .into_first_result()
        .await
        .unwrap();
    assert_eq!(rows.len(), 1, "WHERE id=@P1 must match the inserted row");
    let name: &str = rows[0].get(1).unwrap();
    assert_eq!(name, "Alice");
    let score: f64 = rows[0].get(2).unwrap();
    assert!((score - 1.5).abs() < 1e-9);

    // String parameter and an integer parameter in one statement.
    let rows = client
        .query(
            "SELECT id FROM people WHERE name = @P1 OR id = @P2 ORDER BY id",
            &[&"Zoe \u{00e9}", &7i32],
        )
        .await
        .unwrap()
        .into_first_result()
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);

    // Parameters used in a different order than they were declared.
    let rows = client
        .query(
            "SELECT id FROM people WHERE id = @P2 AND name = @P1",
            &[&"Alice", &7i32],
        )
        .await
        .unwrap()
        .into_first_result()
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);

    // UPDATE / DELETE with parameters report affected rows.
    let res = client
        .execute(
            "UPDATE people SET name = @P1 WHERE id = @P2",
            &[&"Al", &7i32],
        )
        .await
        .unwrap();
    assert_eq!(res.total(), 1);
    let res = client
        .execute("DELETE FROM people WHERE id = @P1", &[&8i32])
        .await
        .unwrap();
    assert_eq!(res.total(), 1);
}

#[tokio::test]
async fn parameterized_null_and_national_literal() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut client = connect(port).await;

    client
        .simple_query("CREATE TABLE n (id INTEGER PRIMARY KEY, v TEXT)")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    // EF Core style: N'...' string constants alongside parameters.
    client
        .execute("INSERT INTO n (id, v) VALUES (@P1, N'it''s')", &[&1i32])
        .await
        .unwrap();
    let none: Option<&str> = None;
    client
        .execute("INSERT INTO n (id, v) VALUES (@P1, @P2)", &[&2i32, &none])
        .await
        .unwrap();

    let rows = client
        .query("SELECT v FROM n WHERE v = N'it''s'", &[])
        .await
        .unwrap()
        .into_first_result()
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    let v: &str = rows[0].get(0).unwrap();
    assert_eq!(v, "it's");

    let rows = client
        .query("SELECT id FROM n WHERE v IS NULL", &[])
        .await
        .unwrap()
        .into_first_result()
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
}

// ── Transaction Manager packets (raw TDS) ──────────────────────────────────

/// Minimal raw TDS client: just enough framing to send TM requests, which
/// tiberius does not expose.
struct RawTds {
    tcp: tokio::net::TcpStream,
}

/// ALL_HEADERS block carrying a transaction-descriptor header.
const ALL_HEADERS: [u8; 22] = [
    22, 0, 0, 0, 18, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0,
];

impl RawTds {
    async fn send(&mut self, ty: u8, payload: &[u8]) {
        use tokio::io::AsyncWriteExt;
        let len = (payload.len() + 8) as u16;
        let mut pkt = vec![ty, 0x01];
        pkt.extend(len.to_be_bytes());
        pkt.extend([0, 0, 1, 0]);
        pkt.extend(payload);
        self.tcp.write_all(&pkt).await.unwrap();
    }

    /// Read one full response message (until the EOM packet).
    async fn recv(&mut self) -> Vec<u8> {
        use tokio::io::AsyncReadExt;
        let mut out = Vec::new();
        loop {
            let mut h = [0u8; 8];
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                self.tcp.read_exact(&mut h),
            )
            .await
            .expect("timed out waiting for the server (a real client would hang)")
            .unwrap();
            let len = u16::from_be_bytes([h[2], h[3]]) as usize;
            let mut body = vec![0u8; len - 8];
            self.tcp.read_exact(&mut body).await.unwrap();
            out.extend(body);
            if h[1] & 1 != 0 {
                return out;
            }
        }
    }

    async fn connect(port: u16) -> Self {
        let mut tcp = None;
        for _ in 0..20 {
            if let Ok(t) = tokio::net::TcpStream::connect(format!("127.0.0.1:{port}")).await {
                tcp = Some(t);
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        let mut c = Self { tcp: tcp.unwrap() };
        c.send(0x12, &[0xFF]).await; // PRELOGIN
        c.recv().await;
        c.send(0x10, &[0u8; 94]).await; // LOGIN7 (all-zero => default db)
        c.recv().await;
        c
    }

    async fn batch(&mut self, sql: &str) -> Vec<u8> {
        let mut p = ALL_HEADERS.to_vec();
        p.extend(sql.encode_utf16().flat_map(u16::to_le_bytes));
        self.send(0x01, &p).await;
        self.recv().await
    }

    /// Send a TM request: ALL_HEADERS + request type + body.
    async fn tm(&mut self, kind: u16, body: &[u8]) -> Vec<u8> {
        let mut p = ALL_HEADERS.to_vec();
        p.extend(kind.to_le_bytes());
        p.extend(body);
        self.send(0x0E, &p).await;
        self.recv().await
    }
}

/// ENVCHANGE subtype of the first token in a TM response (8 begin, 9 commit,
/// 10 rollback).
fn envchange_type(resp: &[u8]) -> u8 {
    assert_eq!(resp[0], 0xE3, "expected ENVCHANGE first, got {resp:02x?}");
    resp[3]
}

#[tokio::test]
async fn tm_begin_commit_rollback() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut c = RawTds::connect(port).await;

    c.batch("CREATE TABLE tm_t (id INTEGER PRIMARY KEY)").await;

    // TM_BEGIN_XACT: isolation level + empty name.
    let r = c.tm(5, &[0, 0]).await;
    assert_eq!(envchange_type(&r), 8);
    c.batch("INSERT INTO tm_t VALUES (1)").await;
    // TM_ROLLBACK_XACT: empty name, no chaining flag.
    let r = c.tm(8, &[0, 0]).await;
    assert_eq!(envchange_type(&r), 10);
    let r = c.batch("SELECT id FROM tm_t").await;
    assert!(!r.contains(&0xD1), "row survived a rolled-back transaction");

    let r = c.tm(5, &[0, 0]).await;
    assert_eq!(envchange_type(&r), 8);
    c.batch("INSERT INTO tm_t VALUES (2)").await;
    // TM_COMMIT_XACT.
    let r = c.tm(7, &[0, 0]).await;
    assert_eq!(envchange_type(&r), 9);
    let r = c.batch("SELECT id FROM tm_t").await;
    assert!(r.contains(&0xD1), "committed row missing");
}

#[tokio::test]
async fn tm_savepoint() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut c = RawTds::connect(port).await;

    c.batch("CREATE TABLE sp_t (id INTEGER PRIMARY KEY)").await;
    c.tm(5, &[0, 0]).await;
    c.batch("INSERT INTO sp_t VALUES (1)").await;
    let name: Vec<u8> = "sp1".encode_utf16().flat_map(u16::to_le_bytes).collect();
    let mut save = vec![3];
    save.extend(&name);
    let r = c.tm(9, &save).await; // TM_SAVE_XACT
    assert_ne!(r[0], 0xAA, "save failed: {r:02x?}");
    c.batch("INSERT INTO sp_t VALUES (2)").await;
    let mut rb = vec![3];
    rb.extend(&name);
    rb.push(0); // flags
    let r = c.tm(8, &rb).await; // rollback to sp1
    assert_ne!(r[0], 0xAA, "rollback to savepoint failed: {r:02x?}");
    let r = c.tm(7, &[0, 0]).await;
    assert_eq!(envchange_type(&r), 9, "transaction must still be open");

    // Only row 1 survived the savepoint rollback.
    let r = c.batch("SELECT id FROM sp_t").await;
    assert_eq!(r.iter().filter(|b| **b == 0xD1).count(), 1);
}

// ── sp_prepexec / sp_execute / sp_unprepare (raw RPC) ──────────────────────

fn rpc_param_nvarchar(name: &str, val: &str) -> Vec<u8> {
    let mut v = vec![name.encode_utf16().count() as u8];
    v.extend(name.encode_utf16().flat_map(u16::to_le_bytes));
    v.push(0);
    v.push(0xE7);
    v.extend(8000u16.to_le_bytes());
    v.extend([0x09, 0x04, 0xD0, 0x00, 0x34]);
    let data: Vec<u8> = val.encode_utf16().flat_map(u16::to_le_bytes).collect();
    v.extend((data.len() as u16).to_le_bytes());
    v.extend(data);
    v
}

fn rpc_param_int(name: &str, val: Option<i32>, by_ref: bool) -> Vec<u8> {
    let mut v = vec![name.encode_utf16().count() as u8];
    v.extend(name.encode_utf16().flat_map(u16::to_le_bytes));
    v.push(u8::from(by_ref));
    v.extend([0x26, 4]);
    match val {
        Some(i) => {
            v.push(4);
            v.extend(i.to_le_bytes());
        }
        None => v.push(0),
    }
    v
}

impl RawTds {
    async fn rpc(&mut self, proc_id: u16, params: &[Vec<u8>]) -> Vec<u8> {
        let mut p = ALL_HEADERS.to_vec();
        p.extend([0xFF, 0xFF]);
        p.extend(proc_id.to_le_bytes());
        p.extend([0, 0]);
        for param in params {
            p.extend(param);
        }
        self.send(0x03, &p).await;
        self.recv().await
    }
}

/// The OUTPUT int from the first RETURNVALUE token in an RPC response.
fn return_value_int(resp: &[u8]) -> i32 {
    let at = resp
        .iter()
        .position(|b| *b == 0xAC)
        .expect("no RETURNVALUE token");
    let name_len = resp[at + 3] as usize;
    // ordinal(2) + namelen(1) + name + status(1) + usertype(4) + flags(2) + type(2) + len(1)
    let v = at + 1 + 2 + 1 + name_len * 2 + 1 + 4 + 2 + 2 + 1;
    i32::from_le_bytes([resp[v], resp[v + 1], resp[v + 2], resp[v + 3]])
}

#[tokio::test]
async fn prepexec_execute_unprepare() {
    init_tracing();
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let mut c = RawTds::connect(port).await;
    c.batch("CREATE TABLE pe (id INTEGER PRIMARY KEY, v INTEGER)")
        .await;

    // sp_prepexec: @handle OUTPUT, @params, @stmt, then the bound values.
    let r = c
        .rpc(
            13,
            &[
                rpc_param_int("@handle", None, true),
                rpc_param_nvarchar("@params", "@id int, @v int"),
                rpc_param_nvarchar("@stmt", "INSERT INTO pe (id, v) VALUES (@id, @v)"),
                rpc_param_int("@id", Some(1), false),
                rpc_param_int("@v", Some(10), false),
            ],
        )
        .await;
    assert!(!r.contains(&0xAA), "prepexec errored: {r:02x?}");
    let handle = return_value_int(&r);
    assert!(handle > 0);

    // sp_execute by handle, with the same statement and new values.
    let r = c
        .rpc(
            12,
            &[
                rpc_param_int("", Some(handle), false),
                rpc_param_int("@id", Some(2), false),
                rpc_param_int("@v", Some(20), false),
            ],
        )
        .await;
    assert!(!r.contains(&0xAA), "execute errored: {r:02x?}");

    let r = c
        .rpc(
            10,
            &[
                rpc_param_nvarchar("", "SELECT v FROM pe WHERE id = @id"),
                rpc_param_nvarchar("", "@id int"),
                rpc_param_int("@id", Some(2), false),
            ],
        )
        .await;
    // Row token + INTN(8) value 20 somewhere in the stream.
    assert!(
        r.contains(&0xD1),
        "row inserted via sp_execute not found: {r:02x?}"
    );

    // sp_unprepare, after which the handle is unknown.
    let r = c.rpc(15, &[rpc_param_int("", Some(handle), false)]).await;
    assert!(!r.contains(&0xAA));
    let r = c.rpc(12, &[rpc_param_int("", Some(handle), false)]).await;
    assert!(
        r.contains(&0xAA),
        "executing an unprepared handle must error"
    );
}
