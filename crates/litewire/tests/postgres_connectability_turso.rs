//! `pg_catalog` introspection on the **Turso** backend (`--features turso,postgres`).
//!
//! Turso's `pragma_table_info` drops a declared width (`character varying(100)`
//! reports bare `character varying`), so a catalog that trusted the pragma would
//! lose it. The type-fidelity overlay carries the full declared text and the
//! resolver reads it first; this proves the PostgreSQL catalog does too, and
//! that the `sqlite_master.rowid`-derived oids work on this engine.

#![cfg(all(feature = "turso", feature = "postgres"))]

use std::net::SocketAddr;
use std::sync::Arc;

use tokio::net::TcpListener;
use tokio_postgres::{Client, NoTls};

async fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap().port()
}

async fn start_litewire_turso(port: u16) -> tokio::task::JoinHandle<()> {
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let backend = litewire::litewire_turso::Turso::memory().await.unwrap();
    let config = litewire::litewire_postgres::PostgresFrontendConfig {
        listen: addr,
        max_connections: 0,
        log_failed_sql: false,
    };
    let frontend = litewire::litewire_postgres::PostgresFrontend::new(config, Arc::new(backend));
    tokio::spawn(async move {
        frontend.serve().await.unwrap();
    })
}

async fn connect(port: u16) -> Client {
    let connstr = format!("host=127.0.0.1 port={port} user=test dbname=test");
    for i in 0..40 {
        match tokio_postgres::connect(&connstr, NoTls).await {
            Ok((client, connection)) => {
                tokio::spawn(async move {
                    let _ = connection.await;
                });
                return client;
            }
            Err(_) if i < 39 => tokio::time::sleep(std::time::Duration::from_millis(50)).await,
            Err(e) => panic!("failed to connect after retries: {e}"),
        }
    }
    unreachable!()
}

#[tokio::test]
async fn catalog_introspection_on_turso() {
    let port = free_port().await;
    let _server = start_litewire_turso(port).await;
    let client = connect(port).await;

    client
        .batch_execute(
            "CREATE TABLE authors (id INTEGER PRIMARY KEY, name VARCHAR(100) NOT NULL, \
             bio TEXT, rating NUMERIC(10,2))",
        )
        .await
        .unwrap();
    client
        .batch_execute(
            "CREATE TABLE books (id INTEGER PRIMARY KEY, \
             author_id INTEGER NOT NULL REFERENCES authors(id), title VARCHAR(255))",
        )
        .await
        .unwrap();

    // Connect-time statements.
    client
        .batch_execute("SET extra_float_digits = 3")
        .await
        .unwrap();
    let v: String = client
        .query_one("SELECT version()", &[])
        .await
        .unwrap()
        .get(0);
    assert!(v.starts_with("PostgreSQL 15.0"), "{v}");

    // Relations, with rowid-derived oids.
    let rows = client
        .query(
            "SELECT c.oid, c.relname FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'public' AND c.relkind = 'r' ORDER BY c.relname",
            &[],
        )
        .await
        .unwrap();
    let names: Vec<String> = rows.iter().map(|r| r.get(1)).collect();
    assert_eq!(names, ["authors", "books"]);
    // The oid is an integer on the wire even though Turso declares the derived
    // column as a blob.
    assert_ne!(rows[0].get::<_, i64>(0), rows[1].get::<_, i64>(0));

    // The PostgreSQL wire does not capture declared types into the overlay yet
    // (that is the type-fidelity PostgreSQL work), so write the rows the way
    // the MySQL wire's capture would. The catalog must then prefer them over
    // whatever Turso's pragma reports for the same columns.
    let describe = || async {
        let rows = client
            .query(
                "SELECT a.attname, format_type(a.atttypid, a.atttypmod) \
                 FROM pg_attribute a WHERE a.attrelid = 'authors'::regclass AND a.attnum > 0 \
                 ORDER BY a.attnum",
                &[],
            )
            .await
            .unwrap();
        rows.iter()
            .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
            .collect::<Vec<_>>()
    };
    // Creates the overlay tables on first catalog read.
    let before = describe().await;
    assert_eq!(before.len(), 4, "{before:?}");
    client
        .batch_execute(
            "INSERT INTO _litewire_columns (table_name, column_name, declared_type) VALUES \
             ('authors', 'name', 'character varying(100)'), \
             ('authors', 'rating', 'numeric(10,2)')",
        )
        .await
        .unwrap();
    let got = describe().await;
    assert_eq!(
        got,
        vec![
            ("id".to_string(), "bigint".to_string()),
            ("name".to_string(), "character varying(100)".to_string()),
            ("bio".to_string(), "text".to_string()),
            ("rating".to_string(), "numeric(10,2)".to_string()),
        ]
    );
}
