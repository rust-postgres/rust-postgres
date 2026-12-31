use crate::connect;
use bytes::Bytes;
use futures_util::{SinkExt, TryStreamExt, try_join};
use std::pin::pin;
use tokio_postgres::Error;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::Type;

const SETTINGS: &str = "user=postgres unnamed_statements=true";

#[tokio::test]
async fn pipelined_queries() -> Result<(), Error> {
    let c = connect(SETTINGS).await;
    let (echo, number) = try_join!(
        c.prepare("SELECT $1::text"),
        c.prepare_typed("SELECT $1", &[Type::INT4])
    )?;
    // A simple query discards the unnamed statement on the server.
    c.batch_execute("SELECT 1").await?;
    let (x, y) = try_join!(
        c.query_one(&echo, &[&"a' b"]),
        c.query_one(&number, &[&42i32])
    )?;
    assert_eq!(x.get::<_, &str>(0), "a' b");
    assert_eq!(y.get::<_, i32>(0), 42);

    assert!(c.query(&echo, &[&1i32]).await.is_err());
    assert!(c.query(&echo, &[]).await.is_err());
    let row = c.query_one(&echo, &[&None::<&str>]).await?;
    assert_eq!(row.get::<_, Option<&str>>(0), None);
    Ok(())
}

#[tokio::test]
async fn catalog_queries_are_unnamed() -> Result<(), Error> {
    let c = connect(SETTINGS).await;
    c.batch_execute(
        "CREATE TYPE pg_temp.mood AS ENUM ('ok'); CREATE TYPE pg_temp.item AS (m mood)",
    )
    .await?;
    c.query_typed("SELECT NULL::item WHERE false", &[]).await?;
    let rows = c
        .query_typed("SELECT name FROM pg_prepared_statements", &[])
        .await?;
    assert!(rows.is_empty());
    Ok(())
}

#[tokio::test]
async fn portal_copy_and_rollback() -> Result<(), Error> {
    let mut c = connect(SETTINGS).await;
    c.batch_execute("CREATE TEMP TABLE items (id int)").await?;
    let tx = c.transaction().await?;
    assert_eq!(
        tx.execute("INSERT INTO items VALUES ($1)", &[&1i32])
            .await?,
        1
    );
    let mut sink = pin!(tx.copy_in("COPY items FROM STDIN").await?);
    sink.send(Bytes::from_static(b"2\n")).await?;
    assert_eq!(sink.as_mut().finish().await?, 1);
    let portal = tx.bind("SELECT id FROM items ORDER BY id", &[]).await?;
    assert_eq!(tx.query_portal(&portal, 1).await?[0].get::<_, i32>(0), 1);
    let bytes = tx
        .copy_out("COPY (SELECT id FROM items ORDER BY id) TO STDOUT")
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(bytes.concat(), b"1\n2\n");
    assert_eq!(tx.query_portal(&portal, 1).await?[0].get::<_, i32>(0), 2);
    drop(portal);
    tx.rollback().await?;
    assert!(c.query("SELECT * FROM items", &[]).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn changed_results_and_reparse_errors() -> Result<(), Error> {
    let mut c = connect(SETTINGS).await;
    c.batch_execute("CREATE TEMP TABLE t (i int)").await?;
    let s = c.prepare("SELECT * FROM t").await?;
    c.batch_execute("ALTER TABLE t ALTER i TYPE real").await?;
    assert!(c.query(&s, &[]).await.unwrap_err().is_statement_changed());

    let tx = c.transaction().await?;
    assert!(matches!(tx.bind(&s, &[]).await, Err(e) if e.is_statement_changed()));
    let cursors = tx
        .query("SELECT name FROM pg_cursors WHERE name <> ''", &[])
        .await?;
    assert!(cursors.is_empty());
    tx.rollback().await?;

    c.batch_execute("DROP TABLE t").await?;
    assert_eq!(
        c.query(&s, &[]).await.unwrap_err().code(),
        Some(&SqlState::UNDEFINED_TABLE)
    );
    c.query_one("SELECT 1", &[]).await?;
    Ok(())
}

#[tokio::test]
async fn statement_ownership() -> Result<(), Error> {
    let a = connect(SETTINGS).await;
    let b = connect("user=postgres").await;
    let s = a.prepare("SELECT 1").await?;
    assert!(b.query(&s, &[]).await.unwrap_err().as_db_error().is_none());
    let t = b.prepare("SELECT 2").await?;
    assert!(a.query(&t, &[]).await.unwrap_err().as_db_error().is_none());
    assert!(connect(SETTINGS).await.query(&s, &[]).await.is_err());
    Ok(())
}

#[tokio::test]
async fn rollback_after_returning_type_change() -> Result<(), Error> {
    let mut c = connect(SETTINGS).await;
    c.batch_execute("CREATE TEMP TABLE t (i int)").await?;
    let insert = c.prepare("INSERT INTO t VALUES (1) RETURNING i").await?;
    c.batch_execute("ALTER TABLE t ALTER i TYPE real").await?;
    let tx = c.transaction().await?;
    let error = tx.query_one(&insert, &[]).await.unwrap_err();
    assert!(error.is_statement_changed());
    // Describe and Execute travel together, so the insert has already run.
    assert_eq!(tx.query("SELECT * FROM t", &[]).await?.len(), 1);
    tx.rollback().await?;
    assert!(c.query("SELECT * FROM t", &[]).await?.is_empty());

    // execute discards the returned rows.
    assert_eq!(c.execute(&insert, &[]).await?, 1);
    assert_eq!(c.query("SELECT * FROM t", &[]).await?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn recreated_table_with_same_result_type() -> Result<(), Error> {
    let c = connect(SETTINGS).await;
    c.batch_execute("CREATE TEMP TABLE t (i int)").await?;
    let insert = c
        .prepare("INSERT INTO t (i) VALUES ($1) RETURNING i")
        .await?;
    // Both the table OID and the attribute number change.
    c.batch_execute("DROP TABLE t; CREATE TEMP TABLE t (other text, i int)")
        .await?;
    assert_eq!(c.query_one(&insert, &[&42i32]).await?.get::<_, i32>(0), 42);
    Ok(())
}
