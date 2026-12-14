//! End-to-end: what a stock PostgreSQL driver sends at connect time, and the
//! `pg_catalog` introspection an ORM runs next.
//!
//! Drives the PostgreSQL frontend with `tokio-postgres` over both the simple
//! and the extended protocol (Npgsql, pgjdbc and psycopg use the extended one
//! for everything), against in-memory SQLite.

#![cfg(feature = "postgres")]

use std::net::SocketAddr;

use tokio::net::TcpListener;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

async fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap().port()
}

async fn start_litewire(port: u16) -> tokio::task::JoinHandle<()> {
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let backend = litewire::backend::Rusqlite::memory().unwrap();
    let config = litewire::litewire_postgres::PostgresFrontendConfig {
        listen: addr,
        max_connections: 0,
        log_failed_sql: false,
    };
    let frontend =
        litewire::litewire_postgres::PostgresFrontend::new(config, std::sync::Arc::new(backend));
    tokio::spawn(async move {
        frontend.serve().await.unwrap();
    })
}

/// Connect, returning the client and the `server_version` the server
/// advertised in `ParameterStatus`.
async fn connect(port: u16) -> (Client, Option<String>) {
    let connstr = format!("host=127.0.0.1 port={port} user=test dbname=test");
    for i in 0..20 {
        match tokio_postgres::connect(&connstr, NoTls).await {
            Ok((client, connection)) => {
                let version = connection.parameter("server_version").map(str::to_string);
                tokio::spawn(async move {
                    let _ = connection.await;
                });
                return (client, version);
            }
            Err(_) if i < 19 => tokio::time::sleep(std::time::Duration::from_millis(50)).await,
            Err(e) => panic!("failed to connect after retries: {e}"),
        }
    }
    unreachable!()
}

async fn setup() -> (Client, tokio::task::JoinHandle<()>) {
    let port = free_port().await;
    let server = start_litewire(port).await;
    let (client, _) = connect(port).await;
    (client, server)
}

/// The text cells of the first result set of a simple-protocol query.
async fn simple_rows(client: &Client, sql: &str) -> Vec<Vec<Option<String>>> {
    let messages = client.simple_query(sql).await.unwrap();
    messages
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|i| row.get(i).map(str::to_string))
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

async fn show(client: &Client, sql: &str) -> String {
    let rows = simple_rows(client, sql).await;
    assert_eq!(rows.len(), 1, "{sql}: {rows:?}");
    rows[0][0].clone().unwrap_or_default()
}

// ── connect-time statements ────────────────────────────────────────────────

#[tokio::test]
async fn advertises_a_postgres_server_version() {
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let (_client, version) = connect(port).await;
    assert_eq!(version.as_deref(), Some("15.0 (litewire)"));
}

#[tokio::test]
async fn connect_time_set_statements_are_accepted() {
    let (client, _server) = setup().await;
    // Individually, as Npgsql / pgjdbc / psycopg send them (extended protocol).
    for stmt in [
        "SET extra_float_digits = 3",
        "SET application_name = 'litewire-test'",
        "SET client_min_messages TO warning",
        "SET standard_conforming_strings = on",
        "SET intervalstyle = iso_8601",
        "SET TIME ZONE 'UTC'",
        "SET search_path TO public",
        "SET search_path = \"$user\", public",
        "SET statement_timeout = 0",
        "SET client_encoding = 'UTF8'",
        "SET SESSION lock_timeout TO DEFAULT",
        "RESET statement_timeout",
    ] {
        client
            .execute(stmt, &[])
            .await
            .unwrap_or_else(|e| panic!("{stmt}: {e}"));
    }
    // And batched, as the simple protocol allows.
    client
        .batch_execute(
            "SET extra_float_digits = 3; SET application_name = 'x'; \
             SET client_min_messages TO warning; SELECT 1",
        )
        .await
        .unwrap();
    // The connection is still healthy.
    let row = client.query_one("SELECT 1 + 2", &[]).await.unwrap();
    assert_eq!(row.get::<_, i64>(0), 3);
}

#[tokio::test]
async fn show_reads_back_what_set_recorded() {
    let (client, _server) = setup().await;

    // Defaults.
    assert_eq!(
        show(&client, "SHOW standard_conforming_strings").await,
        "on"
    );
    assert_eq!(
        show(&client, "SHOW server_version").await,
        "15.0 (litewire)"
    );
    assert_eq!(show(&client, "SHOW TIME ZONE").await, "UTC");
    assert_eq!(show(&client, "SHOW search_path").await, "\"$user\", public");
    assert_eq!(show(&client, "SHOW server_version_num").await, "150000");
    assert_eq!(
        show(&client, "SHOW TRANSACTION ISOLATION LEVEL").await,
        "serializable"
    );

    // What SET recorded comes back.
    client
        .batch_execute("SET TIME ZONE 'Europe/Paris'")
        .await
        .unwrap();
    assert_eq!(show(&client, "SHOW TIME ZONE").await, "Europe/Paris");
    assert_eq!(show(&client, "SHOW timezone").await, "Europe/Paris");
    client
        .execute("SET application_name = 'my app'", &[])
        .await
        .unwrap();
    // Over the extended protocol too.
    let row = client
        .query_one("SHOW application_name", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, String>(0), "my app");
    // The result column carries the parameter's name, as PostgreSQL's does.
    assert_eq!(row.columns()[0].name(), "application_name");

    // RESET / DEFAULT forget it.
    client.batch_execute("RESET TIME ZONE").await.unwrap();
    client
        .batch_execute("SET TimeZone TO DEFAULT")
        .await
        .unwrap();
    assert_eq!(show(&client, "SHOW TIME ZONE").await, "UTC");
}

#[tokio::test]
async fn guc_state_is_per_connection() {
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let (a, _) = connect(port).await;
    let (b, _) = connect(port).await;
    a.batch_execute("SET application_name = 'a-only'")
        .await
        .unwrap();
    assert_eq!(show(&a, "SHOW application_name").await, "a-only");
    assert_eq!(show(&b, "SHOW application_name").await, "");
}

#[tokio::test]
async fn begin_with_modes_is_a_plain_begin() {
    let (client, _server) = setup().await;
    client
        .batch_execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
        .await
        .unwrap();
    for begin in [
        "BEGIN ISOLATION LEVEL SERIALIZABLE",
        "BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED",
        "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY",
        "BEGIN READ WRITE",
    ] {
        client
            .batch_execute(begin)
            .await
            .unwrap_or_else(|e| panic!("{begin}: {e}"));
        client
            .batch_execute("INSERT INTO t (v) VALUES ('x')")
            .await
            .unwrap();
        client.batch_execute("COMMIT").await.unwrap();
    }
    let row = client
        .query_one("SELECT count(*) FROM t", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), 4);
}

#[tokio::test]
async fn driver_transaction_builder_with_isolation_level() {
    use tokio_postgres::IsolationLevel;
    let port = free_port().await;
    let _server = start_litewire(port).await;
    let (mut client, _) = connect(port).await;
    client
        .batch_execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
        .await
        .unwrap();
    // `build_transaction()` sends `BEGIN ISOLATION LEVEL SERIALIZABLE`.
    let tx = client
        .build_transaction()
        .isolation_level(IsolationLevel::Serializable)
        .start()
        .await
        .unwrap();
    tx.batch_execute("INSERT INTO t (v) VALUES ('a')")
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let row = client
        .query_one("SELECT count(*) FROM t", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), 1);
}

#[tokio::test]
async fn version_function_is_postgres_shaped() {
    let (client, _server) = setup().await;
    let row = client.query_one("SELECT version()", &[]).await.unwrap();
    let v: String = row.get(0);
    // What SQLAlchemy parses at connect: r"PostgreSQL (\d+)\.(\d+)".
    assert!(v.starts_with("PostgreSQL 15.0"), "{v}");
    assert!(!v.contains("8.0"), "{v}");
}

#[tokio::test]
async fn session_identity_functions() {
    let (client, _server) = setup().await;
    let row = client
        .query_one(
            "SELECT current_schema(), current_database(), current_setting('server_version')",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, String>(0), "public");
    assert_eq!(row.get::<_, String>(1), "main");
    assert_eq!(row.get::<_, String>(2), "15.0 (litewire)");
}

// ── pg_catalog ─────────────────────────────────────────────────────────────

const SCHEMA: &[&str] = &[
    "CREATE TABLE authors (\
        id INTEGER PRIMARY KEY, \
        name VARCHAR(100) NOT NULL, \
        bio TEXT, \
        rating NUMERIC(10,2), \
        created TIMESTAMP, \
        active BOOLEAN DEFAULT 1)",
    "CREATE TABLE books (\
        id INTEGER PRIMARY KEY, \
        author_id INTEGER NOT NULL REFERENCES authors(id) ON DELETE CASCADE, \
        title VARCHAR(255) DEFAULT 'untitled', \
        isbn TEXT)",
    "CREATE UNIQUE INDEX books_isbn ON books (isbn)",
    "CREATE VIEW titles AS SELECT title FROM books",
];

async fn with_schema() -> (Client, tokio::task::JoinHandle<()>) {
    let (client, server) = setup().await;
    for ddl in SCHEMA {
        client
            .batch_execute(ddl)
            .await
            .unwrap_or_else(|e| panic!("{ddl}: {e}"));
    }
    (client, server)
}

#[tokio::test]
async fn pg_type_loads_the_way_npgsql_does() {
    let (client, _server) = setup().await;
    // Npgsql's `LoadBackendTypes` shape: a derived table over pg_type joined to
    // pg_namespace, with array/base classification by typcategory.
    let rows = client
        .query(
            "SELECT ns.nspname, t.oid, t.typname, t.typtype, t.typnotnull, t.elemtypoid \
             FROM ( \
               SELECT typname, typnamespace, oid, typrelid, typnotnull, typbasetype, \
                 CASE WHEN typcategory = 'A' THEN 'a' ELSE typtype END AS typtype, \
                 CASE WHEN typcategory = 'A' THEN typelem ELSE typbasetype END AS elemtypoid \
               FROM pg_type \
             ) AS t \
             JOIN pg_namespace AS ns ON (ns.oid = typnamespace) \
             WHERE typtype IN ('b', 'r', 'm', 'e', 'd') \
               OR (typtype = 'c' AND EXISTS (SELECT * FROM pg_class WHERE pg_class.oid = typrelid AND relkind = 'c')) \
               OR (typtype = 'p' AND typname IN ('record', 'void', 'unknown')) \
               OR (typtype = 'a' AND elemtypoid IN (SELECT oid FROM pg_type)) \
             ORDER BY t.oid",
            &[],
        )
        .await
        .unwrap();
    let find = |name: &str| {
        rows.iter()
            .find(|r| r.get::<_, String>("typname") == name)
            .unwrap_or_else(|| panic!("pg_type has no {name}"))
    };
    // Real PostgreSQL oids, which drivers hard-code.
    assert_eq!(find("bool").get::<_, i64>("oid"), 16);
    assert_eq!(find("int4").get::<_, i64>("oid"), 23);
    assert_eq!(find("text").get::<_, i64>("oid"), 25);
    assert_eq!(find("timestamptz").get::<_, i64>("oid"), 1184);
    assert_eq!(find("uuid").get::<_, i64>("oid"), 2950);
    assert_eq!(find("jsonb").get::<_, i64>("oid"), 3802);
    assert_eq!(find("record").get::<_, String>("typtype"), "p");
    // typnotnull is a boolean on the wire.
    assert!(!find("int4").get::<_, bool>("typnotnull"));
    // An array type points at its element.
    let int4_array = find("_int4");
    assert_eq!(int4_array.get::<_, String>("typtype"), "a");
    assert_eq!(int4_array.get::<_, i64>("elemtypoid"), 23);
    assert_eq!(int4_array.get::<_, i64>("oid"), 1007);
    assert_eq!(find("int4").get::<_, String>("nspname"), "pg_catalog");
}

#[tokio::test]
async fn pg_class_lists_user_relations_only() {
    let (client, _server) = with_schema().await;
    let rows = client
        .query(
            "SELECT c.relname, c.relkind \
             FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'public' AND c.relkind IN ('r', 'v') \
             ORDER BY c.relname",
            &[],
        )
        .await
        .unwrap();
    let got: Vec<(String, String)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
    assert_eq!(
        got,
        vec![
            ("authors".to_string(), "r".to_string()),
            ("books".to_string(), "r".to_string()),
            ("titles".to_string(), "v".to_string()),
        ],
        "no sqlite_* or _litewire_* internals"
    );

    // ANY (ARRAY[..]) and current_schemas() forms.
    let n = client
        .query(
            "SELECT c.relname FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE c.relkind = ANY (ARRAY['r']) AND n.nspname = ANY (current_schemas(false))",
            &[],
        )
        .await
        .unwrap()
        .len();
    assert_eq!(n, 2);

    // pg_tables.
    let rows = simple_rows(
        &client,
        "SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname = 'public' ORDER BY 1",
    )
    .await;
    assert_eq!(
        rows,
        vec![
            vec![Some("authors".to_string())],
            vec![Some("books".to_string())]
        ]
    );
}

#[tokio::test]
async fn pg_attribute_and_format_type() {
    let (client, _server) = with_schema().await;
    // The Rails / EF Core column query shape.
    let rows = client
        .query(
            "SELECT a.attname, format_type(a.atttypid, a.atttypmod) AS type, a.attnotnull, \
                    a.atthasdef, a.attnum \
             FROM pg_attribute a \
             WHERE a.attrelid = 'authors'::regclass AND a.attnum > 0 AND NOT a.attisdropped \
             ORDER BY a.attnum",
            &[],
        )
        .await
        .unwrap();
    let got: Vec<(String, String, bool, bool)> = rows
        .iter()
        .map(|r| {
            (
                r.get("attname"),
                r.get("type"),
                r.get("attnotnull"),
                r.get("atthasdef"),
            )
        })
        .collect();
    assert_eq!(
        got,
        vec![
            ("id".into(), "bigint".into(), true, false),
            ("name".into(), "character varying(100)".into(), true, false),
            ("bio".into(), "text".into(), false, false),
            ("rating".into(), "numeric(10,2)".into(), false, false),
            (
                "created".into(),
                "timestamp without time zone".into(),
                false,
                false
            ),
            ("active".into(), "boolean".into(), false, true),
        ]
    );
    // A schema-qualified, quoted name resolves the same.
    let n = client
        .query(
            "SELECT 1 FROM pg_attribute WHERE attrelid = 'public.\"books\"'::regclass AND attnum > 0",
            &[],
        )
        .await
        .unwrap()
        .len();
    assert_eq!(n, 4);
    // A bound parameter is a name too (`$1::regclass`). The parameter type is
    // declared in Parse, as Npgsql and pgjdbc do.
    let stmt = client
        .prepare_typed(
            "SELECT attname, format_type(atttypid, atttypmod) AS t FROM pg_attribute \
             WHERE attrelid = $1::regclass AND attnum > 0 ORDER BY attnum",
            &[tokio_postgres::types::Type::TEXT],
        )
        .await
        .unwrap();
    // Describe must report the columns even though the statement is
    // parameterised (the probe binds NULL), else the driver sees none.
    let described: Vec<&str> = stmt.columns().iter().map(|c| c.name()).collect();
    assert_eq!(described, ["attname", "t"]);
    let rows = client.query(&stmt, &[&"books"]).await.unwrap();
    let got: Vec<(String, String)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
    assert_eq!(
        got,
        vec![
            ("id".to_string(), "bigint".to_string()),
            ("author_id".to_string(), "bigint".to_string()),
            ("title".to_string(), "character varying(255)".to_string()),
            ("isbn".to_string(), "text".to_string()),
        ]
    );
}

/// A PostgreSQL cast must keep its value: SQLite picks a CAST's affinity from
/// the type's name, and most PG names fall to NUMERIC.
#[tokio::test]
async fn casts_preserve_values() {
    let (client, _server) = setup().await;
    let text = |sql: &'static str| {
        let client = &client;
        async move {
            client
                .query_one(sql, &[])
                .await
                .unwrap()
                .get::<_, String>(0)
        }
    };
    assert_eq!(
        text("SELECT '2024-01-01 10:00:00+00'::timestamptz").await,
        "2024-01-01 10:00:00+00"
    );
    assert_eq!(
        text("SELECT '2024-01-01 10:00:00'::timestamp").await,
        "2024-01-01 10:00:00"
    );
    assert_eq!(
        text("SELECT '550e8400-e29b-41d4-a716-446655440000'::uuid").await,
        "550e8400-e29b-41d4-a716-446655440000"
    );
    assert_eq!(text("SELECT '{\"a\":1}'::jsonb").await, "{\"a\":1}");
    assert_eq!(text("SELECT '2024-01-01'::date").await, "2024-01-01");
    assert_eq!(text("SELECT CAST('x' AS varchar(5))").await, "x");
    let one = |sql: &'static str| {
        let client = &client;
        async move {
            client
                .query_one(sql, &[])
                .await
                .unwrap()
                .get::<_, Option<i64>>(0)
        }
    };
    for (sql, want) in [
        ("SELECT 'true'::boolean", Some(1)),
        ("SELECT 't'::bool", Some(1)),
        ("SELECT 'on'::boolean", Some(1)),
        ("SELECT 'false'::boolean", Some(0)),
        ("SELECT 'f'::bool", Some(0)),
        ("SELECT '42'::int4", Some(42)),
    ] {
        assert_eq!(one(sql).await, want, "{sql}");
    }
    // Not a boolean literal: NULL, as PostgreSQL would reject it rather than guess.
    assert_eq!(
        simple_rows(&client, "SELECT 'maybe'::boolean").await,
        vec![vec![None]]
    );
    let blob: Vec<u8> = client
        .query_one("SELECT 'abc'::bytea", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(blob, b"abc");
    // No SQLite equivalent: an error, not a silently converted value.
    assert!(
        client
            .query_one("SELECT '(1,2)'::point", &[])
            .await
            .is_err()
    );
}

#[tokio::test]
async fn prepared_but_unexecuted_set_has_no_effect() {
    let (client, _server) = setup().await;
    let _stmt = client
        .prepare("SET application_name = 'prepared-only'")
        .await
        .unwrap();
    assert_eq!(show(&client, "SHOW application_name").await, "");
    client
        .execute("SET application_name = 'run'", &[])
        .await
        .unwrap();
    assert_eq!(show(&client, "SHOW application_name").await, "run");
    client.batch_execute("DISCARD TEMP").await.unwrap();
    assert_eq!(show(&client, "SHOW application_name").await, "run");
    client.batch_execute("DISCARD ALL").await.unwrap();
    assert_eq!(show(&client, "SHOW application_name").await, "");
    assert_eq!(show(&client, "SHOW DateStyle").await, "ISO, MDY");
}

#[tokio::test]
async fn declared_type_comes_from_the_overlay_first() {
    let (client, _server) = with_schema().await;
    async fn fmt(client: &Client) -> String {
        client
            .query_one(
                "SELECT format_type(atttypid, atttypmod) FROM pg_attribute \
                 WHERE attrelid = 'authors'::regclass AND attname = 'bio'",
                &[],
            )
            .await
            .unwrap()
            .get::<_, String>(0)
    }
    assert_eq!(fmt(&client).await, "text");
    // A backend whose pragma drops the declared width keeps it in the overlay;
    // the catalog must prefer the overlay row (design: overlay first).
    client
        .batch_execute(
            "INSERT INTO _litewire_columns (table_name, column_name, declared_type) \
             VALUES ('authors', 'bio', 'character varying(40)')",
        )
        .await
        .unwrap();
    assert_eq!(fmt(&client).await, "character varying(40)");
}

#[tokio::test]
async fn defaults_indexes_and_constraints() {
    let (client, _server) = with_schema().await;

    // Column defaults, in PostgreSQL's cast-suffixed spelling.
    let row = client
        .query_one(
            "SELECT pg_get_expr(d.adbin, d.adrelid) \
             FROM pg_attrdef d \
             JOIN pg_attribute a ON a.attrelid = d.adrelid AND a.attnum = d.adnum \
             WHERE a.attrelid = 'books'::regclass AND a.attname = 'title'",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, String>(0), "'untitled'::text");

    // Indexes: the unique index and the primary key SQLite keeps no index for.
    let rows = client
        .query(
            "SELECT i.indisprimary, i.indisunique, pg_get_indexdef(i.indexrelid) AS def, \
                    ic.relname \
             FROM pg_index i JOIN pg_class ic ON ic.oid = i.indexrelid \
             WHERE i.indrelid = 'books'::regclass \
             ORDER BY i.indisprimary DESC",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 2, "pk + unique index: {rows:?}");
    assert!(rows[0].get::<_, bool>("indisprimary"));
    assert_eq!(rows[0].get::<_, String>("relname"), "books_pkey");
    assert_eq!(
        rows[0].get::<_, String>("def"),
        "CREATE UNIQUE INDEX books_pkey ON public.books USING btree (id)"
    );
    assert!(!rows[1].get::<_, bool>("indisprimary"));
    assert!(rows[1].get::<_, bool>("indisunique"));
    assert_eq!(rows[1].get::<_, String>("relname"), "books_isbn");
    assert_eq!(
        rows[1].get::<_, String>("def"),
        "CREATE UNIQUE INDEX books_isbn ON public.books USING btree (isbn)"
    );

    // Constraints: primary and foreign key, with their definitions.
    let rows = client
        .query(
            "SELECT conname, contype, pg_get_constraintdef(oid) AS def, confdeltype \
             FROM pg_constraint WHERE conrelid = 'books'::regclass ORDER BY contype",
            &[],
        )
        .await
        .unwrap();
    let got: Vec<(String, String, String)> = rows
        .iter()
        .map(|r| (r.get("conname"), r.get("contype"), r.get("def")))
        .collect();
    assert_eq!(
        got,
        vec![
            (
                "books_author_id_fkey".to_string(),
                "f".to_string(),
                "FOREIGN KEY (author_id) REFERENCES authors(id) ON DELETE CASCADE".to_string()
            ),
            (
                "books_pkey".to_string(),
                "p".to_string(),
                "PRIMARY KEY (id)".to_string()
            ),
        ]
    );
    assert_eq!(rows[0].get::<_, String>("confdeltype"), "c");
}

#[tokio::test]
async fn pg_database_roles_namespace_and_empty_relations() {
    let (client, _server) = setup().await;
    let n = client
        .query("SELECT datname FROM pg_database", &[])
        .await
        .unwrap();
    assert_eq!(n[0].get::<_, String>(0), "main");
    let r = client
        .query_one("SELECT rolname, rolsuper FROM pg_roles", &[])
        .await
        .unwrap();
    assert_eq!(r.get::<_, String>(0), "litewire");
    assert!(r.get::<_, bool>(1));
    let names: Vec<String> = client
        .query("SELECT nspname FROM pg_namespace ORDER BY oid", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(
        names,
        ["pg_catalog", "information_schema", "pg_toast", "public"]
    );
    // Relations that exist but hold nothing.
    for rel in [
        "pg_enum",
        "pg_range",
        "pg_description",
        "pg_proc",
        "pg_extension",
    ] {
        let n = client
            .query(&format!("SELECT * FROM pg_catalog.{rel}"), &[])
            .await
            .unwrap_or_else(|e| panic!("{rel}: {e}"))
            .len();
        assert_eq!(n, 0, "{rel}");
    }
    // Rails' type-map query shape, including the regprocedure comparison.
    let rows = client
        .query(
            "SELECT t.oid, t.typname, t.typelem, t.typdelim, t.typinput, r.rngsubtype, \
                    t.typtype, t.typbasetype \
             FROM pg_type AS t LEFT JOIN pg_range AS r ON oid = r.rngtypid \
             WHERE t.typname IN ('int2', 'int4', 'int8', 'oid', 'float4', 'float8', 'text', \
                                 'varchar', 'bool', 'numeric', 'timestamp', 'uuid') \
                OR t.typtype IN ('r', 'e', 'd') \
                OR t.typinput = 'array_in(cstring,oid,integer)'::regprocedure \
                OR t.typelem != 0",
            &[],
        )
        .await
        .unwrap();
    assert!(rows.len() > 30, "got {}", rows.len());
}

#[tokio::test]
async fn unknown_pg_catalog_relation_is_a_clear_error() {
    let (client, _server) = setup().await;
    let err = client
        .query("SELECT * FROM pg_catalog.pg_not_a_thing", &[])
        .await
        .unwrap_err();
    let db = err.as_db_error().expect("a server error");
    assert!(db.message().contains("pg_not_a_thing"), "{db}");
    // The connection survives.
    client.query_one("SELECT 1", &[]).await.unwrap();
}

#[tokio::test]
async fn user_queries_and_mysql_show_still_work() {
    let (client, _server) = with_schema().await;
    client
        .execute("INSERT INTO authors (name) VALUES ('Le Guin')", &[])
        .await
        .unwrap();
    let row = client
        .query_one("SELECT name, '7'::int AS n FROM authors", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, String>(0), "Le Guin");
    assert_eq!(row.get::<_, i64>(1), 7);
    // `SHOW TABLES` is not a PostgreSQL parameter and keeps its old emulation.
    let rows = simple_rows(&client, "SHOW TABLES").await;
    assert!(rows.len() >= 3, "{rows:?}");
}
