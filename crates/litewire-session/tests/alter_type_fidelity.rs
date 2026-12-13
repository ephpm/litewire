//! Regression (review #1 + #2): table-rebuilding `ALTER`s against a table
//! whose stored schema carries type-fidelity anchored types (`TEXT datetime`,
//! `REAL decimal(10,2)`, `BLOB binary(16)`) must succeed, and the storage
//! affinity of every column must be unchanged after the rebuild. Also checks
//! the overlay-write atomicity: a `CREATE`/`ALTER` reports the DDL's result,
//! not an overlay `INSERT`'s affected-row count.
//!
//! Runs through [`Session`] over an in-memory rusqlite backend, the same path
//! the MySQL wire frontend uses for the text protocol.

use std::sync::Arc;

use litewire_backend::{Rusqlite, SharedBackend, Value};
use litewire_session::{Session, SessionResult};
use litewire_translate::Dialect;

async fn session() -> Session {
    let backend = Arc::new(Rusqlite::memory().unwrap()) as SharedBackend;
    let conn = backend.connect().await.unwrap();
    Session::new(conn, Dialect::MySQL)
}

async fn ok_affected(session: &mut Session, sql: &str) -> u64 {
    match session
        .query(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
    {
        SessionResult::Ok(ok) => ok.affected_rows,
        SessionResult::Rows(rs) => panic!("{sql}: expected OK, got rows {rs:?}"),
    }
}

async fn one_text(session: &mut Session, sql: &str) -> String {
    match session
        .query(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
    {
        SessionResult::Rows(rs) => match rs.rows.first().and_then(|r| r.first()) {
            Some(Value::Text(s)) => s.clone(),
            other => panic!("{sql}: expected one text value, got {other:?}"),
        },
        SessionResult::Ok(ok) => panic!("{sql}: expected rows, got OK {ok:?}"),
    }
}

async fn count(session: &mut Session, sql: &str) -> i64 {
    match session
        .query(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
    {
        SessionResult::Rows(rs) => match rs.rows.first().and_then(|r| r.first()) {
            Some(Value::Integer(n)) => *n,
            other => panic!("{sql}: expected integer, got {other:?}"),
        },
        SessionResult::Ok(ok) => panic!("{sql}: expected rows, got OK {ok:?}"),
    }
}

#[tokio::test]
async fn rebuilding_alters_round_trip_anchored_types() {
    let mut s = session().await;
    s.query(
        "CREATE TABLE t (id int PRIMARY KEY, created datetime, amount decimal(10,2), raw binary(16))",
        &[],
    )
    .await
    .unwrap();
    s.query(
        "INSERT INTO t (id, created, amount, raw) \
         VALUES (1, '2024-01-01 00:00:00', 12, X'00112233445566778899aabbccddeeff')",
        &[],
    )
    .await
    .unwrap();

    // Baseline affinities: datetime stores text, decimal keeps REAL (the
    // integer 12 is coerced to a float), binary keeps BLOB.
    assert_eq!(
        one_text(&mut s, "SELECT typeof(created) FROM t").await,
        "text"
    );
    assert_eq!(
        one_text(&mut s, "SELECT typeof(amount) FROM t").await,
        "real"
    );
    assert_eq!(one_text(&mut s, "SELECT typeof(raw) FROM t").await, "blob");

    // Each of these re-parses the stored anchored CREATE TABLE in the rebuild
    // path; before the fix sqlparser errored on `created TEXT datetime`.
    ok_affected(&mut s, "ALTER TABLE t MODIFY created datetime NOT NULL").await;
    ok_affected(&mut s, "ALTER TABLE t ADD COLUMN x int AFTER id").await;
    ok_affected(&mut s, "ALTER TABLE t ALTER amount SET DEFAULT 0").await;

    // The new column landed in the requested position. Read PRAGMA straight
    // through the connection (it is not MySQL-dialect SQL).
    let info = s.conn.query("PRAGMA table_info(t)", &[]).await.unwrap();
    let cols: Vec<String> = info
        .rows
        .iter()
        .filter_map(|r| match r.get(1) {
            Some(Value::Text(s)) => Some(s.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        cols,
        vec!["id", "x", "created", "amount", "raw"],
        "column order"
    );

    // Affinity unchanged after all three rebuilds.
    assert_eq!(
        one_text(&mut s, "SELECT typeof(created) FROM t").await,
        "text"
    );
    assert_eq!(
        one_text(&mut s, "SELECT typeof(amount) FROM t").await,
        "real"
    );
    assert_eq!(one_text(&mut s, "SELECT typeof(raw) FROM t").await, "blob");
}

#[tokio::test]
async fn ddl_with_overlay_reports_ddl_result_not_overlay_insert() {
    let mut s = session().await;
    // An enum column writes an overlay row. The CREATE must report 0 affected
    // rows (the DDL's result), not 1 (the overlay INSERT's).
    let affected = ok_affected(
        &mut s,
        "CREATE TABLE evt (id int, status enum('new','done'))",
    )
    .await;
    assert_eq!(
        affected, 0,
        "CREATE reported the overlay INSERT's row count"
    );

    // The overlay row is present (the atomic batch committed).
    assert_eq!(
        count(
            &mut s,
            "SELECT count(*) FROM _litewire_columns WHERE table_name = 'evt' AND column_name = 'status'",
        )
        .await,
        1,
    );

    // MODIFY off enum replaces the stale enum overlay row with the new faithful
    // declared type (`varchar(50)` is a width-bearing type, so it carries its
    // own overlay row), atomically with the table rebuild. The column stops
    // reflecting as an enum and starts reflecting as varchar(50) — including on
    // a backend whose pragma would report the width away.
    ok_affected(&mut s, "ALTER TABLE evt MODIFY status varchar(50)").await;
    assert_eq!(
        one_text(
            &mut s,
            "SELECT declared_type FROM _litewire_columns \
             WHERE table_name = 'evt' AND column_name = 'status'",
        )
        .await,
        "varchar(50)",
        "MODIFY did not refresh the overlay to the new declared type",
    );

    // MODIFY to a plain integer collapses to a bare affinity and removes the
    // overlay row entirely.
    ok_affected(&mut s, "ALTER TABLE evt MODIFY status bigint").await;
    assert_eq!(
        count(
            &mut s,
            "SELECT count(*) FROM _litewire_columns WHERE table_name = 'evt' AND column_name = 'status'",
        )
        .await,
        0,
        "bigint should carry no overlay row",
    );
}
