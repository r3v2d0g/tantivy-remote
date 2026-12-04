use opendal::{Operator, services::Memory};
use sqlx::PgPool;
use tantivy::{
    Directory,
    directory::{INDEX_WRITER_LOCK, error::LockError},
};
use tokio::task;
use uuid::Uuid;

use crate::{FullDirectory, context::Context, lock::WriterFence, metadata::MetadataStore};

#[tokio::test(flavor = "multi_thread")]
async fn advisory_writer_lock_contends_and_releases() {
    let pool = PgPool::connect("postgresql://postgres:postgres@localhost:15432/postgres")
        .await
        .expect("failed to connect to database");
    let operator = Operator::new(Memory::default()).expect("failed to create operator");
    let index = Uuid::new_v4();

    let first = FullDirectory::open(index, operator.clone(), pool.clone())
        .await
        .expect("failed to open first directory");
    let second = FullDirectory::open(index, operator, pool)
        .await
        .expect("failed to open second directory");

    let first_ = first.clone();
    let guard = task::spawn_blocking(move || first_.acquire_lock(&INDEX_WRITER_LOCK))
        .await
        .expect("lock task panicked")
        .expect("failed to acquire first lock");

    let same_instance = first.clone();
    let result = task::spawn_blocking(move || same_instance.acquire_lock(&INDEX_WRITER_LOCK))
        .await
        .expect("lock task panicked");
    assert!(matches!(result, Err(LockError::LockBusy)));

    let second_ = second.clone();
    let result = task::spawn_blocking(move || second_.acquire_lock(&INDEX_WRITER_LOCK))
        .await
        .expect("lock task panicked");
    assert!(matches!(result, Err(LockError::LockBusy)));

    task::spawn_blocking(move || drop(guard))
        .await
        .expect("lock drop task panicked");

    let second_ = second.clone();
    let guard = task::spawn_blocking(move || second_.acquire_lock(&INDEX_WRITER_LOCK))
        .await
        .expect("lock task panicked")
        .expect("lock was not released");
    task::spawn_blocking(move || drop(guard))
        .await
        .expect("lock drop task panicked");
}

#[tokio::test(flavor = "multi_thread")]
async fn writer_fence_blocks_unfenced_and_stale_mutations() {
    let pool = PgPool::connect("postgresql://postgres:postgres@localhost:15432/postgres")
        .await
        .expect("failed to connect to database");
    let operator = Operator::new(Memory::default()).expect("failed to create operator");
    let index = Uuid::new_v4();

    let directory = FullDirectory::open(index, operator.clone(), pool.clone())
        .await
        .expect("failed to open directory");

    let directory_ = directory.clone();
    let guard = task::spawn_blocking(move || directory_.acquire_lock(&INDEX_WRITER_LOCK))
        .await
        .expect("lock task panicked")
        .expect("failed to acquire writer lock");

    // A store that never held the lock sees the published token and cannot mutate.
    let open = MetadataStore::open(
        &Context::new(index),
        pool.clone(),
        operator.clone(),
        WriterFence::default(),
    )
    .await
    .expect("failed to open unfenced store");
    let error = open
        .create_file("unfenced.idx", true, None)
        .await
        .expect_err("unfenced store mutated while writer lock held");
    assert!(error.to_string().contains("writer fence"));

    // Simulate another writer taking over by rotating the PostgreSQL token.
    sqlx::query(
        r#"
        UPDATE tantivy.directories
        SET writer_token = $1
        WHERE index = $2
        "#,
    )
    .bind(Uuid::new_v4())
    .bind(index)
    .execute(&pool)
    .await
    .expect("failed to rotate writer token");

    let directory_ = directory.clone();
    let error = task::spawn_blocking(move || {
        directory_.atomic_write(std::path::Path::new("meta.json"), b"{}")
    })
    .await
    .expect("write task panicked")
    .expect_err("stale writer published metadata after token rotation");
    assert!(error.to_string().contains("writer fence"));

    task::spawn_blocking(move || drop(guard))
        .await
        .expect("lock drop task panicked");
}

/// A fenced writer whose token another writer takes over while its mutations wait on
/// the directory row fails them all, writing nothing: each fence check and its write
/// are one statement, which re-checks the token once the row lock is released.
#[tokio::test(flavor = "multi_thread")]
async fn fenced_writer_losing_its_token_concurrently_writes_nothing() -> eyre::Result<()> {
    use std::{io::Write as _, path::Path, time::Duration};

    use tantivy::directory::TerminatingWrite as _;

    let pool = PgPool::connect("postgresql://postgres:postgres@localhost:15432/postgres").await?;
    let operator = Operator::new(Memory::default())?;
    let index = Uuid::new_v4();

    let directory = FullDirectory::open(index, operator, pool.clone()).await?;

    // Take the writer lock, record `kept.idx`, and write `lost.idx` without syncing it.
    let directory_ = directory.clone();
    let guard = task::spawn_blocking(move || {
        let guard = directory_.acquire_lock(&INDEX_WRITER_LOCK)?;

        for (path, data) in [("kept.idx", b"kept"), ("lost.idx", b"lost")] {
            let mut writer = directory_.open_write(Path::new(path))?;
            writer.write_all(data)?;
            writer.terminate()?;

            if path == "kept.idx" {
                directory_.sync_directory()?;
            }
        }

        Ok::<_, eyre::Report>(guard)
    })
    .await??;

    // Another writer takes over: it rotates the token and holds the row lock until it
    // commits.
    let mut takeover = pool.begin().await?;
    let takeover_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *takeover)
        .await?;
    sqlx::query("UPDATE tantivy.directories SET writer_token = $1 WHERE index = $2")
        .bind(Uuid::new_v4())
        .bind(index)
        .execute(&mut *takeover)
        .await?;

    let directory_ = directory.clone();
    let sync = task::spawn_blocking(move || directory_.sync_directory());
    let directory_ = directory.clone();
    let meta = task::spawn_blocking(move || directory_.atomic_write(Path::new("meta.json"), b"{}"));
    let directory_ = directory.clone();
    let delete = task::spawn_blocking(move || directory_.delete(Path::new("kept.idx")));

    // Wait until all three mutations are blocked by the takeover, directly or queued
    // behind one another on the row's tuple lock.
    let mut blocked = 0;
    for _ in 0..200 {
        blocked = sqlx::query_scalar::<_, i64>(
            r#"
            WITH RECURSIVE blocked (pid) AS (
                SELECT pid FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))
                UNION
                SELECT activity.pid
                FROM pg_stat_activity activity, blocked
                WHERE blocked.pid = ANY(pg_blocking_pids(activity.pid))
            )
            SELECT COUNT(*) FROM blocked
            "#,
        )
        .bind(takeover_pid)
        .fetch_one(&pool)
        .await?;

        if blocked == 3 {
            break;
        }

        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    assert_eq!(blocked, 3, "mutations did not wait on the directory row");
    takeover.commit().await?;

    let sync = sync.await?;
    let meta = meta.await?;
    let delete = delete.await?;
    for result in [
        sync.map_err(|error| format!("{error:?}")),
        meta.map_err(|error| format!("{error:?}")),
        delete.map_err(|error| format!("{error:?}")),
    ] {
        let error = result.err().ok_or_else(|| eyre::eyre!("stale writer mutated"))?;
        assert!(error.contains("writer fence stale or lost"), "{error}");
    }

    let files: Vec<(String, bool)> = sqlx::query_as(
        "SELECT path, deleted_at IS NULL FROM tantivy.files WHERE index = $1 ORDER BY path",
    )
    .bind(index)
    .fetch_all(&pool)
    .await?;
    assert_eq!(files, vec![("kept.idx".to_owned(), true)]);

    let metadata: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM tantivy.metadata WHERE index = $1 AND path = 'meta.json'",
    )
    .bind(index)
    .fetch_one(&pool)
    .await?;
    assert_eq!(metadata, 0);

    task::spawn_blocking(move || drop(guard)).await?;

    Ok(())
}
