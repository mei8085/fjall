// Regression tests for persistent keyspace identity and lifecycle recovery.
//
// Covers the failure modes from task 983:
// - deleting and recreating a keyspace (same name) across restarts must never
//   recycle the numeric keyspace ID or expose the previous incarnation's data;
// - keyspaces created across restarts stay visible;
// - opening a database whose journal files are missing (empty-log state)
//   repeatedly must succeed.
use fjall::{Database, KeyspaceCreateOptions};

fn open(path: &std::path::Path) -> fjall::Result<Database> {
    Database::builder(path).worker_threads_unchecked(1).open()
}

#[test]
fn keyspace_identity_is_monotonic_across_delete_recreate_restarts() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path();

    let mut last_id = 0u64;

    for round in 0..6 {
        // Create a fresh incarnation of the same name.
        let id = {
            let db = open(path)?;
            assert!(
                !db.keyspace_exists("cycle"),
                "cycle should be absent at round {round}"
            );

            let ks = db.keyspace("cycle", KeyspaceCreateOptions::default)?;
            let id = ks.id();

            assert!(
                id > last_id,
                "keyspace ID must be monotonic: round {round} got id={id}, last={last_id}"
            );
            last_id = id;

            // A new incarnation must start empty - it must not see the data of
            // any previously deleted incarnation (neither from SSTs nor from
            // stale journal records keyed by a recycled ID).
            assert!(
                ks.is_empty()?,
                "fresh incarnation must be empty at round {round}"
            );
            assert_eq!(None, ks.get(b"marker")?.as_deref());

            ks.insert(b"marker", format!("incarnation-{round}").as_bytes())?;
            id
        };

        // Restart: this incarnation's data and identity persist.
        {
            let db = open(path)?;
            let ks = db.keyspace("cycle", KeyspaceCreateOptions::default)?;
            assert_eq!(id, ks.id());
            assert_eq!(
                Some(format!("incarnation-{round}").as_bytes()),
                ks.get(b"marker")?.as_deref(),
                "current incarnation data must survive restart at round {round}"
            );
        }

        // Delete and restart: the keyspace is gone.
        {
            let db = open(path)?;
            let ks = db.keyspace("cycle", KeyspaceCreateOptions::default)?;
            db.delete_keyspace(ks)?;
        }
        {
            let db = open(path)?;
            assert!(!db.keyspace_exists("cycle"));
        }
    }

    Ok(())
}

#[test]
fn created_keyspaces_survive_repeated_restarts() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path();

    for round in 0..8 {
        {
            let db = open(path)?;
            let name = format!("ks_{round:02}");
            let ks = db.keyspace(&name, KeyspaceCreateOptions::default)?;
            ks.insert(b"k", format!("v-{round}").as_bytes())?;
        }

        // Reopen and verify every keyspace created so far is still present
        // with its data.
        let db = open(path)?;
        assert_eq!(round + 1, db.keyspace_count());

        for r in 0..=round {
            let name = format!("ks_{r:02}");
            assert!(
                db.keyspace_exists(&name),
                "{name} disappeared after restart"
            );
            let ks = db.keyspace(&name, KeyspaceCreateOptions::default)?;
            assert_eq!(
                Some(format!("v-{r}").as_bytes()),
                ks.get(b"k")?.as_deref(),
                "data mismatch for {name}"
            );
        }
    }

    Ok(())
}

#[test]
fn reopen_succeeds_repeatedly_with_missing_journal_files() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path();

    {
        let db = open(path)?;
        let _a = db.keyspace("alpha", KeyspaceCreateOptions::default)?;
        let _b = db.keyspace("beta", KeyspaceCreateOptions::default)?;
    }

    // Remove all journal fragments, simulating an empty-log state.
    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        if entry.file_name().to_string_lossy().ends_with(".jnl") {
            std::fs::remove_file(entry.path())?;
        }
    }

    // Repeated open/close cycles must all succeed and keep the keyspaces.
    for i in 0..5 {
        let db = open(path).unwrap_or_else(|e| panic!("open #{i} failed without journals: {e:?}"));
        assert!(db.keyspace_exists("alpha"), "alpha missing on open {i}");
        assert!(db.keyspace_exists("beta"), "beta missing on open {i}");
        drop(db);
    }

    Ok(())
}
