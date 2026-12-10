use fjall::{Database, KeyspaceCreateOptions};

const ITEM_COUNT: u64 = 300_000;

fn folder_table_size(path: &std::path::Path) -> u64 {
    let mut size = 0;
    for dirent in std::fs::read_dir(path).unwrap() {
        let dirent = dirent.unwrap();
        let p = dirent.path();
        if p.is_dir() {
            size += folder_table_size(&p);
        } else {
            size += p.metadata().unwrap().len();
        }
    }
    size
}

#[test]
fn journal_replay_boundary_no_duplicate_flush() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;

    {
        let db = Database::builder(&folder).open()?;
        let ks = db.keyspace("default", KeyspaceCreateOptions::default)?;

        let value = vec![0xABu8; 100];
        for x in 0..ITEM_COUNT {
            ks.insert(x.to_be_bytes(), &value)?;
        }

        // Flush memtable to disk (SSTables), journal stays active (< 64 MiB)
        ks.rotate_memtable_and_wait()?;

        assert_eq!(ks.len()?, ITEM_COUNT as usize);
    }

    let start = std::time::Instant::now();

    {
        let db = Database::builder(&folder).open()?;
        let ks = db.keyspace("default", KeyspaceCreateOptions::default)?;

        let open_elapsed = start.elapsed();
        eprintln!("reopen took {open_elapsed:?}");
        assert!(open_elapsed.as_millis() < 700, "reopen too slow: {open_elapsed:?}");

        assert_eq!(ks.len()?, ITEM_COUNT as usize);

        // Flush again: already-persisted records must NOT be flushed again
        ks.rotate_memtable_and_wait()?;

        // Continue writing after reopen: must not corrupt or crash
        let value = vec![0xCDu8; 100];
        for x in ITEM_COUNT..ITEM_COUNT + 1_000 {
            ks.insert(x.to_be_bytes(), &value)?;
        }
        ks.rotate_memtable_and_wait()?;

        // Force compaction to make sure no duplicate-seqno tables crash it
        ks.major_compact()?;

        assert_eq!(ks.len()?, ITEM_COUNT as usize + 1_000);
        assert_eq!(
            ks.iter().flat_map(|x| x.key()).count(),
            ITEM_COUNT as usize + 1_000
        );
    }

    let tables_size = folder_table_size(&folder.path().join("keyspaces"));
    eprintln!("keyspaces folder size: {} MiB", tables_size / 1_048_576);
    assert!(
        tables_size <= 36_500_000,
        "too much table data: {tables_size} bytes"
    );

    Ok(())
}

/// Flushed records must not be replayed into the memtable, but the
/// unflushed tail of the journal must still be fully recovered.
#[test]
fn replay_boundary_keeps_unflushed_records() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;

    {
        let db = Database::builder(&folder).open()?;
        let ks = db.keyspace("default", KeyspaceCreateOptions::default)?;

        let value = vec![0xABu8; 100];
        for x in 0..1_000u64 {
            ks.insert(x.to_be_bytes(), &value)?;
        }

        // Flush first 1_000 records into a table
        ks.rotate_memtable_and_wait()?;

        // These 500 stay in the active memtable (only in the journal)
        for x in 1_000..1_500u64 {
            ks.insert(x.to_be_bytes(), &value)?;
        }
    }

    {
        let db = Database::builder(&folder).open()?;
        let ks = db.keyspace("default", KeyspaceCreateOptions::default)?;

        assert_eq!(ks.len()?, 1_500);
        for x in 0..1_500u64 {
            assert!(ks.contains_key(x.to_be_bytes())?, "missing key {x}");
        }

        // Flush after reopen: the first 1_000 records must not be
        // written into a second table
        ks.rotate_memtable_and_wait()?;
        assert_eq!(ks.len()?, 1_500);

        ks.major_compact()?;
        assert_eq!(ks.len()?, 1_500);
    }

    Ok(())
}
