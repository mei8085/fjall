// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::conflict_manager::ConflictManager;
use crate::snapshot_tracker::SnapshotTracker;
use crate::SeqNo;
use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard};

pub enum CommitOutcome<E> {
    Ok,
    Aborted(E),
    Conflicted,
}

pub struct Oracle {
    pub(super) write_serialize_lock: Mutex<BTreeMap<SeqNo, ConflictManager>>,
    pub(super) snapshot_tracker: SnapshotTracker,
}

impl Oracle {
    pub(super) fn with_commit<E, F: FnOnce() -> Result<(), E>>(
        &self,
        instant: SeqNo,
        conflict_checker: ConflictManager,
        f: F,
    ) -> crate::Result<CommitOutcome<E>> {
        let mut committed_txns = self
            .write_serialize_lock
            .lock()
            .map_err(|_| crate::Error::Poisoned)?;

        // If the committed_txn.ts is less than `SeqNo` that implies that the
        // committed_txn finished before the current transaction started.
        // We don't need to check for conflict in that case.
        // This change assumes linearizability. Lack of linearizability could
        // cause the read ts of a new txn to be lower than the commit ts of
        // a txn before it.
        let conflicted =
            committed_txns
                .range((instant + 1)..)
                .any(|(_ts, other_conflict_checker)| {
                    conflict_checker.has_conflict(other_conflict_checker)
                });

        // NOTE: The committing transaction's snapshot is *not* closed here.
        //
        // It is owned by the transaction itself and released exactly once when
        // the transaction is dropped (which happens in all commit outcomes,
        // including conflict and abort). Closing it here as well would
        // decrement the snapshot's reference count twice for the same nonce,
        // which can drop the instant to 0 even though other transactions still
        // reference it. Snapshot GC could then advance the safe-to-GC
        // watermark past those running transactions, pruning their conflict
        // bookkeeping and letting conflicting transactions commit.

        // TODO: This can be expensive and should probably be done in a background worker, or a after a memtable rotation
        //
        // Drop bookkeeping of committed transactions that finished before every
        // currently open snapshot was taken; no running transaction can conflict
        // with them. Using `split_off` (instead of `retain`) keeps the fast path
        // O(log n) when there is nothing (or little) to prune, which matters
        // because the commit lock is shared by all writers.
        let safe_to_gc = self.snapshot_tracker.get_seqno_safe_to_gc();
        if committed_txns
            .first_key_value()
            .is_some_and(|(ts, _)| *ts <= safe_to_gc)
        {
            // Keep only timestamps strictly greater than the watermark.
            let retained = committed_txns.split_off(&(safe_to_gc + 1));
            *committed_txns = retained;
        }

        if conflicted {
            return Ok(CommitOutcome::Conflicted);
        }

        if let Err(e) = f() {
            return Ok(CommitOutcome::Aborted(e));
        }

        committed_txns.insert(self.snapshot_tracker.get(), conflict_checker);

        Ok(CommitOutcome::Ok)
    }

    pub(super) fn write_serialize_lock(
        &self,
    ) -> crate::Result<MutexGuard<'_, BTreeMap<SeqNo, ConflictManager>>> {
        self.write_serialize_lock
            .lock()
            .map_err(|_| crate::Error::Poisoned)
    }
}

#[cfg(test)]
mod tests {
    use crate::{KeyspaceCreateOptions, OptimisticTxDatabase, OptimisticTxKeyspace, Readable};

    #[expect(clippy::significant_drop_tightening)]
    fn run_tx(
        db: &OptimisticTxDatabase,
        tree: &OptimisticTxKeyspace,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut tx1 = db.write_tx()?;
        let mut tx2 = db.write_tx()?;
        tx1.insert(tree.inner(), "hello", "world");

        tx1.commit()??;
        assert!(tree.contains_key("hello")?);

        _ = tx2.get(tree.inner(), "hello")?;

        tx2.insert(tree.inner(), "hello", "world2");
        assert!(tx2.commit()?.is_err()); // intended to conflict

        Ok(())
    }

    #[expect(clippy::unwrap_used)]
    #[test]
    fn oracle_committed_txns_does_not_leak() -> crate::Result<()> {
        let tmpdir = tempfile::tempdir()?;
        let db = OptimisticTxDatabase::builder(tmpdir.path()).open()?;

        let part = db.keyspace("foo", KeyspaceCreateOptions::default)?;

        for _ in 0..10_000 {
            run_tx(&db, &part).unwrap();
        }

        assert!(dbg!(db.oracle.write_serialize_lock.lock().unwrap().len()) < 10_000);

        for _ in 0..10_000 {
            run_tx(&db, &part).unwrap();
        }

        assert!(dbg!(db.oracle.write_serialize_lock.lock().unwrap().len()) < 10_000);

        Ok(())
    }

    /// Committing a transaction must only release *its own* snapshot; other
    /// running transactions keep theirs open.
    #[expect(clippy::unwrap_used)]
    #[test]
    fn committing_transaction_closes_only_its_snapshot() -> crate::Result<()> {
        let tmpdir = tempfile::tempdir()?;
        let db = OptimisticTxDatabase::builder(tmpdir.path()).open()?;
        let tree = db.keyspace("foo", KeyspaceCreateOptions::default)?;

        let mut tx1 = db.write_tx()?;
        let tx2 = db.write_tx()?;
        assert_eq!(2, db.inner().supervisor.snapshot_tracker.open_snapshots());

        tx1.insert(tree.inner(), "hello", "world");
        tx1.commit()?.unwrap();
        assert_eq!(1, db.inner().supervisor.snapshot_tracker.open_snapshots());

        drop(tx2);
        assert_eq!(0, db.inner().supervisor.snapshot_tracker.open_snapshots());

        Ok(())
    }

    /// Two transactions that read the same value must not both commit a
    /// write derived from it (no lost update).
    #[test]
    fn conflicting_transactions_from_same_snapshot_cannot_both_commit() -> crate::Result<()> {
        let tmpdir = tempfile::tempdir()?;
        let db = OptimisticTxDatabase::builder(tmpdir.path()).open()?;
        let tree = db.keyspace("foo", KeyspaceCreateOptions::default)?;
        tree.insert("counter", 0u64.to_be_bytes())?;

        let mut tx1 = db.write_tx()?;
        let mut tx2 = db.write_tx()?;

        assert_eq!(
            tx1.get(tree.inner(), "counter")?,
            Some(0u64.to_be_bytes().into())
        );
        assert_eq!(
            tx2.get(tree.inner(), "counter")?,
            Some(0u64.to_be_bytes().into())
        );

        tx1.insert(tree.inner(), "counter", 1u64.to_be_bytes());
        let r1 = tx1.commit()?;
        assert!(r1.is_ok());

        // Repeatedly opening/closing unrelated snapshots must not weaken tx2,
        // whose snapshot was opened before tx1 committed.
        for _ in 0..10_000 {
            drop(db.read_tx());
        }
        for i in 0..100u64 {
            tree.insert("noise", i.to_be_bytes())?;
        }
        for _ in 0..10_000 {
            drop(db.read_tx());
        }

        tx2.insert(tree.inner(), "counter", 2u64.to_be_bytes());
        let r2 = tx2.commit()?;
        assert!(r2.is_err(), "lost update: both transactions committed");
        assert_eq!(tree.get("counter")?, Some(1u64.to_be_bytes().into()));

        Ok(())
    }

    /// A write skew decision based on the *collection size* (via `len`)
    /// must take part in conflict checking.
    #[test]
    fn collection_size_read_takes_part_in_conflict_checking() -> crate::Result<()> {
        let tmpdir = tempfile::tempdir()?;
        let db = OptimisticTxDatabase::builder(tmpdir.path()).open()?;
        let tree = db.keyspace("foo", KeyspaceCreateOptions::default)?;
        tree.insert("a", "1")?;
        tree.insert("b", "1")?;

        let mut tx1 = db.write_tx()?;
        let mut tx2 = db.write_tx()?;

        // Both observe the same size and decide to modify disjoint keys.
        assert_eq!(tx1.len(tree.inner())?, 2);
        assert_eq!(tx2.len(tree.inner())?, 2);
        tx1.insert(tree.inner(), "a", "2");
        tx2.insert(tree.inner(), "b", "2");

        let r1 = tx1.commit()?;
        let r2 = tx2.commit()?;
        assert!(
            r1.is_ok() ^ r2.is_ok(),
            "write skew: both size-based transactions committed"
        );

        Ok(())
    }

    /// A decision derived from the number of items (via `len`) must make the
    /// transaction conflict with a concurrent writer of that keyspace
    /// (write skew prevention).
    #[expect(clippy::unwrap_used)]
    #[test]
    fn size_based_read_takes_part_in_conflict_checking() -> crate::Result<()> {
        let tmpdir = tempfile::tempdir()?;
        let db = OptimisticTxDatabase::builder(tmpdir.path()).open()?;
        let tree = db.keyspace("foo", KeyspaceCreateOptions::default)?;

        // `size_of` reads a stored value, so it must be tracked as a read.
        tree.insert("a", "abcde")?;
        let mut tx1 = db.write_tx()?;
        let mut tx2 = db.write_tx()?;
        assert_eq!(tx1.size_of(tree.inner(), "a")?, Some(5));

        tx2.insert(tree.inner(), "a", "x");
        tx2.commit()?.unwrap();
        tx1.insert(tree.inner(), "b", "x");
        assert!(tx1.commit()?.is_err());

        Ok(())
    }
}
