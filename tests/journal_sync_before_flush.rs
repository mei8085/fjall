use fjall::{Database, KeyspaceCreateOptions, PersistMode};
use test_log::test;

/// A memtable flush makes a keyspace's share of journaled batches durable
/// independently of the journal. To keep cross-keyspace batches atomic
/// (all-or-nothing) even across power loss, the journal must be fully
/// synced before any keyspace's memtable is flushed to disk.
#[test]
fn journal_synced_before_memtable_flush() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;

    let db = Database::builder(&folder).open()?;

    let a = db.keyspace("a", KeyspaceCreateOptions::default)?;
    let b = db.keyspace("b", KeyspaceCreateOptions::default)?;

    // Default batch durability is PersistMode::Buffer, so the journal
    // is not fsynced by the commit itself
    let mut batch = db.batch();
    batch.insert(&a, "k", "v");
    batch.insert(&b, "k", "v");
    batch.commit()?;

    assert!(
        db.journal_is_unsynced()?,
        "journal should have unsynced data after buffered batch commit",
    );

    // Flushing one keyspace must first sync the journal, so the other
    // keyspace's half of the batch cannot be lost in a power failure
    a.rotate_memtable_and_wait()?;

    assert!(
        !db.journal_is_unsynced()?,
        "journal must be synced before a memtable flush completes",
    );

    Ok(())
}

/// When the journal is already durable (e.g. batches committed with
/// PersistMode::SyncAll), a memtable flush must not pay for another fsync.
#[test]
fn no_redundant_journal_sync_on_flush() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;

    let db = Database::builder(&folder).open()?;

    let a = db.keyspace("a", KeyspaceCreateOptions::default)?;
    let b = db.keyspace("b", KeyspaceCreateOptions::default)?;

    let mut batch = db.batch().durability(Some(PersistMode::SyncAll));
    batch.insert(&a, "k", "v");
    batch.insert(&b, "k", "v");
    batch.commit()?;

    assert!(!db.journal_is_unsynced()?);

    a.rotate_memtable_and_wait()?;

    assert!(!db.journal_is_unsynced()?);

    Ok(())
}

/// After a keyspace flushes and the database is reopened, a cross-keyspace
/// batch must still be fully visible.
#[test]
fn cross_keyspace_batch_survives_flush_and_recovery() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;

    {
        let db = Database::builder(&folder).open()?;

        let a = db.keyspace("a", KeyspaceCreateOptions::default)?;
        let b = db.keyspace("b", KeyspaceCreateOptions::default)?;

        let mut batch = db.batch();
        batch.insert(&a, "k", "va");
        batch.insert(&b, "k", "vb");
        batch.commit()?;

        a.rotate_memtable_and_wait()?;
    }

    {
        let db = Database::builder(&folder).open()?;

        let a = db.keyspace("a", KeyspaceCreateOptions::default)?;
        let b = db.keyspace("b", KeyspaceCreateOptions::default)?;

        assert_eq!(Some("va".as_bytes().into()), a.get("k")?);
        assert_eq!(Some("vb".as_bytes().into()), b.get("k")?);
    }

    Ok(())
}
