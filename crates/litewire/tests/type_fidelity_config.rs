//! The `type_fidelity` capture policy (design §8/§10): `affinity` restores the
//! pre-fidelity collapse for newly created DDL, `faithful` (the default)
//! preserves the declared type.
//!
//! This lives in its own test binary with a single test: the policy is a
//! process-wide default ([`litewire::translate::types::set_type_fidelity`]),
//! so toggling it must not race the capture assertions in other test binaries
//! (each of which runs in its own process at the faithful default).

use std::net::SocketAddr;

use litewire::backend::SharedBackend;
use litewire::translate::types::{TypeFidelity, set_type_fidelity};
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

async fn column_type(conn: &mut Conn, table: &str, column: &str) -> String {
    let sql = format!(
        "SELECT COLUMN_TYPE AS ct FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '{table}' AND COLUMN_NAME = '{column}'"
    );
    let r: Vec<Row> = conn
        .query(&sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(r.len(), 1, "{sql}: expected 1 row");
    r[0].get::<String, _>("ct").unwrap()
}

#[tokio::test]
async fn capture_policy_switches_behaviour() {
    let mut c = serve().await;

    // affinity: the pre-fidelity collapse — a varchar reflects as longtext.
    set_type_fidelity(TypeFidelity::Affinity);
    c.query_drop("CREATE TABLE aff (name varchar(100))")
        .await
        .unwrap();
    assert_eq!(column_type(&mut c, "aff", "name").await, "longtext");

    // faithful (the default): the declared length is preserved.
    set_type_fidelity(TypeFidelity::Faithful);
    c.query_drop("CREATE TABLE fth (name varchar(100))")
        .await
        .unwrap();
    assert_eq!(column_type(&mut c, "fth", "name").await, "varchar(100)");
}
