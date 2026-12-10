use crate::{Database, KeyspaceCreateOptions, KvSeparationOptions};
use test_log::test;

/// Arms a one-shot journal write failure after `successful_writes` successful
/// journal writes, so that the next write leaves a torn record at the tail.
fn fail_journal_writes_after(db: &Database, successful_writes: usize) -> crate::Result<()> {
    db.supervisor.journal.get_writer()?.fail_writes_after = Some(successful_writes);

    Ok(())
}

#[test]
fn poisoned_after_journal_write_failure_in_batch_commit() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;

    {
        let db = Database::builder(&folder).open()?;
        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;

        // Data written and persisted *before* the fault must survive.
        tree.insert("stable", "value")?;
        db.persist(crate::PersistMode::SyncAll)?;

        // The batch's Start marker succeeds, then the item write is injected to
        // fail, leaving an unterminated record in the journal.
        fail_journal_writes_after(&db, 1)?;

        let mut batch = db.batch();
        batch.insert(&tree, "doomed", "x");
        assert!(
            batch.commit().is_err(),
            "the failing batch itself must report an error",
        );

        // IMPORTANT: after a journal write failure, the database can no longer
        // guarantee that later writes are durable, so it must fail closed.
        assert!(db.is_poisoned.is_poisoned());

        let mut later = db.batch();
        later.insert(&tree, "later", "y");
        assert!(
            matches!(later.commit(), Err(crate::Error::Poisoned)),
            "a later commit must not report success after a torn journal tail",
        );

        assert!(
            matches!(
                db.persist(crate::PersistMode::SyncAll),
                Err(crate::Error::Poisoned)
            ),
            "explicit persist must not report success after a torn journal tail",
        );

        assert!(
            matches!(tree.insert("direct", "z"), Err(crate::Error::Poisoned)),
            "direct writes must not report success after a torn journal tail",
        );
    }

    {
        let db = Database::builder(&folder).open()?;
        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;

        assert_eq!(
            Some(b"value".as_slice().into()),
            tree.get("stable")?,
            "data persisted before the fault must stay readable",
        );

        // Anything the poisoned database refused to acknowledge must not
        // reappear, and anything it did acknowledge must not silently vanish.
        assert!(tree.get("doomed")?.is_none());
        assert!(tree.get("later")?.is_none());
        assert!(tree.get("direct")?.is_none());
    }

    Ok(())
}

#[test]
fn poisoned_after_journal_write_failure_in_direct_write() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;

    {
        let db = Database::builder(&folder).open()?;
        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;

        tree.insert("stable", "value")?;
        db.persist(crate::PersistMode::SyncAll)?;

        // write_raw emits Start, item, End: let Start through, then fail.
        fail_journal_writes_after(&db, 1)?;

        assert!(
            tree.insert("doomed", "x").is_err(),
            "the failing write itself must report an error",
        );
        assert!(db.is_poisoned.is_poisoned());

        assert!(
            matches!(tree.insert("later", "y"), Err(crate::Error::Poisoned)),
            "a later direct write must not report success after a torn journal tail",
        );

        let mut batch = db.batch();
        batch.insert(&tree, "batched", "z");
        assert!(
            matches!(batch.commit(), Err(crate::Error::Poisoned)),
            "a later batch must not report success after a torn journal tail",
        );

        assert!(matches!(
            db.persist(crate::PersistMode::SyncAll),
            Err(crate::Error::Poisoned)
        ));
    }

    {
        let db = Database::builder(&folder).open()?;
        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;

        assert_eq!(Some(b"value".as_slice().into()), tree.get("stable")?);
        assert!(tree.get("doomed")?.is_none());
        assert!(tree.get("later")?.is_none());
        assert!(tree.get("batched")?.is_none());
    }

    Ok(())
}

#[test]
fn poisoned_after_journal_write_failure_with_manual_persist() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;

    {
        let db = Database::builder(&folder)
            .manual_journal_persist(true)
            .open()?;
        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;

        tree.insert("stable", "value")?;
        db.persist(crate::PersistMode::SyncAll)?;

        fail_journal_writes_after(&db, 1)?;

        let mut batch = db.batch();
        batch.insert(&tree, "doomed", "x");
        assert!(batch.commit().is_err());
        assert!(db.is_poisoned.is_poisoned());

        let mut later = db.batch();
        later.insert(&tree, "later", "y");
        assert!(
            matches!(later.commit(), Err(crate::Error::Poisoned)),
            "manual-persist mode must fail closed after a journal write failure",
        );

        assert!(
            matches!(
                db.persist(crate::PersistMode::SyncAll),
                Err(crate::Error::Poisoned)
            ),
            "the explicit persist request of a poisoned database must be refused",
        );
    }

    {
        let db = Database::builder(&folder).open()?;
        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;

        assert_eq!(Some(b"value".as_slice().into()), tree.get("stable")?);
        assert!(tree.get("doomed")?.is_none());
        assert!(tree.get("later")?.is_none());
    }

    Ok(())
}

#[test]
fn poisoned_after_journal_write_failure_in_clear() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;

    {
        // NOTE: `clear`'s write_clear is tiny, so with automatic persistence it
        // only reaches disk through the trailing `persist(Buffer)`, which already
        // poisons. The write_clear gap is reachable under manual persistence, so
        // the regression test uses that mode.
        let db = Database::builder(&folder)
            .manual_journal_persist(true)
            .open()?;
        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;

        tree.insert("stable", "value")?;
        db.persist(crate::PersistMode::SyncAll)?;

        fail_journal_writes_after(&db, 0)?;

        assert!(
            tree.clear().is_err(),
            "the failing clear itself must report an error",
        );
        assert!(db.is_poisoned.is_poisoned());

        let mut later = db.batch();
        later.insert(&tree, "later", "y");
        assert!(
            matches!(later.commit(), Err(crate::Error::Poisoned)),
            "a later commit must not report success after a failed clear",
        );

        assert!(matches!(
            db.persist(crate::PersistMode::SyncAll),
            Err(crate::Error::Poisoned)
        ));
    }

    {
        let db = Database::builder(&folder).open()?;
        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;

        // The clear that failed must not have taken effect.
        assert_eq!(Some(b"value".as_slice().into()), tree.get("stable")?);
        assert!(tree.get("later")?.is_none());
    }

    Ok(())
}

#[test_log::test]
fn clear_recover_sealed() -> crate::Result<()> {
    use crate::{Database, KeyspaceCreateOptions};

    let folder = tempfile::tempdir()?;

    {
        let db = Database::builder(&folder).open()?;

        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;
        assert!(tree.is_empty()?);

        tree.insert("a", "a")?;
        assert!(tree.contains_key("a")?);

        tree.clear()?;
        assert!(tree.is_empty()?);

        tree.rotate_memtable_and_wait()?;
        assert!(tree.is_empty()?);
        db.supervisor.journal.get_writer()?.rotate()?;

        tree.insert("b", "a")?;
        assert!(tree.contains_key("b")?);
    }

    {
        let db = Database::builder(&folder).open()?;

        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;

        assert!(!tree.contains_key("a")?);
        assert!(tree.contains_key("b")?);
    }

    Ok(())
}

// TODO: investigate: flaky on macOS???
#[cfg(feature = "__internal_whitebox")]
#[test]
#[ignore = "restore"]
fn whitebox_db_drop() -> crate::Result<()> {
    use crate::Database;

    {
        let folder = tempfile::tempdir()?;

        assert_eq!(0, crate::drop::load_drop_counter());
        let db = Database::builder(&folder).open()?;
        assert_eq!(5, crate::drop::load_drop_counter());

        drop(db);
        assert_eq!(0, crate::drop::load_drop_counter());
    }

    {
        let folder = tempfile::tempdir()?;

        assert_eq!(0, crate::drop::load_drop_counter());
        let db = Database::builder(&folder).open()?;
        assert_eq!(5, crate::drop::load_drop_counter());

        let tree = db.keyspace("default", Default::default)?;
        assert_eq!(6, crate::drop::load_drop_counter());

        drop(tree);
        drop(db);
        assert_eq!(0, crate::drop::load_drop_counter());
    }

    {
        let folder = tempfile::tempdir()?;

        assert_eq!(0, crate::drop::load_drop_counter());
        let db = Database::builder(&folder).open()?;
        assert_eq!(5, crate::drop::load_drop_counter());

        let _tree = db.keyspace("default", Default::default)?;
        assert_eq!(6, crate::drop::load_drop_counter());

        let _tree2 = db.keyspace("different", Default::default)?;
        assert_eq!(7, crate::drop::load_drop_counter());
    }

    assert_eq!(0, crate::drop::load_drop_counter());

    Ok(())
}

#[cfg(feature = "__internal_whitebox")]
#[test]
#[ignore = "restore"]
fn whitebox_db_drop_2() -> crate::Result<()> {
    use crate::{Database, KeyspaceCreateOptions};

    let folder = tempfile::tempdir()?;

    {
        let db = Database::builder(&folder).open()?;

        let tree = db.keyspace("tree", KeyspaceCreateOptions::default)?;
        let tree2 = db.keyspace("tree1", KeyspaceCreateOptions::default)?;

        tree.insert("a", "a")?;
        tree2.insert("b", "b")?;

        tree.rotate_memtable_and_wait()?;
    }

    assert_eq!(0, crate::drop::load_drop_counter());

    Ok(())
}

#[test]
pub fn test_exotic_keyspace_names() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = Database::builder(&folder).open()?;

    for name in ["hello$world", "hello#world", "hello.world", "hello_world"] {
        let tree = db.keyspace(name, KeyspaceCreateOptions::default)?;
        tree.insert("a", "a")?;
        assert_eq!(1, tree.len()?);
    }

    Ok(())
}

#[test]
#[expect(clippy::unwrap_used)]
fn recover_sealed_smoke_test() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;

    for i in 0_u128..3 {
        let db = Database::create_or_recover(Database::builder(folder.path()).into_config())?;

        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;

        assert_eq!(i, tree.len()?.try_into().unwrap());

        tree.insert(i.to_be_bytes(), i.to_be_bytes())?;
        assert_eq!(i + 1, tree.len()?.try_into().unwrap());

        tree.rotate_memtable_and_wait()?;
    }

    Ok(())
}

#[test]
#[expect(clippy::unwrap_used)]
fn recover_sealed_order() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;

    {
        let db = Database::builder(folder.path())
            .worker_threads_unchecked(0)
            .open()?;

        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;

        tree.insert("a", "a")?;
        tree.rotate_memtable()?;

        tree.insert("a", "b")?;
        tree.rotate_memtable()?;

        tree.insert("a", "c")?;
        tree.rotate_memtable()?;
    }

    {
        let db = Database::create_or_recover(Database::builder(folder.path()).into_config())?;

        let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;

        assert_eq!(b"c", &*tree.get("a")?.unwrap());
    }

    Ok(())
}

#[test]
#[expect(clippy::unwrap_used)]
fn recover_sealed_blob() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;

    for i in 0_u128..3 {
        let db = Database::create_or_recover(Database::builder(folder.path()).into_config())?;

        let tree = db.keyspace("default", || {
            KeyspaceCreateOptions::default()
                .max_memtable_size(1_000)
                .with_kv_separation(Some(KvSeparationOptions::default()))
        })?;

        assert_eq!(i, tree.len()?.try_into().unwrap());

        tree.insert(i.to_be_bytes(), i.to_be_bytes().repeat(1_024))?;
        assert_eq!(i + 1, tree.len()?.try_into().unwrap());

        tree.rotate_memtable_and_wait()?;
    }

    Ok(())
}

#[test]
#[expect(clippy::unwrap_used)]
fn recover_sealed_pair_1() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;

    for i in 0_u128..3 {
        let db = Database::create_or_recover(Database::builder(folder.path()).into_config())?;

        let tree = db.keyspace("default", || {
            KeyspaceCreateOptions::default().max_memtable_size(1_000)
        })?;
        let tree2 = db.keyspace("default2", || {
            KeyspaceCreateOptions::default()
                .max_memtable_size(1_000)
                .with_kv_separation(Some(KvSeparationOptions::default()))
        })?;

        assert_eq!(i, tree.len()?.try_into().unwrap());
        assert_eq!(i, tree2.len()?.try_into().unwrap());

        let mut batch = db.batch();
        batch.insert(&tree, i.to_be_bytes(), i.to_be_bytes());
        batch.insert(&tree2, i.to_be_bytes(), i.to_be_bytes().repeat(1_024));
        batch.commit()?;

        assert_eq!(i + 1, tree.len()?.try_into().unwrap());
        assert_eq!(i + 1, tree2.len()?.try_into().unwrap());

        tree.rotate_memtable_and_wait()?;
    }

    Ok(())
}
