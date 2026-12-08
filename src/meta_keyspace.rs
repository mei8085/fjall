// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::{db::Keyspaces, keyspace::InternalKeyspaceId, Keyspace};
use byteview::StrView;
use lsm_tree::{
    AbstractTree, AnyTree, Guard as IterGuard, SeqNo, SequenceNumberCounter, UserValue,
};
use std::collections::HashMap;
use std::sync::{Arc, RwLock, RwLockWriteGuard};

pub fn encode_config_key(keyspace_id: InternalKeyspaceId, name: &str) -> crate::UserKey {
    use byteorder::{WriteBytesExt, BE};
    use std::io::Write;

    #[expect(unsafe_code)]
    let mut key = unsafe {
        crate::UserKey::builder_unzeroed(1 + std::mem::size_of::<InternalKeyspaceId>() + name.len())
    };

    #[expect(
        clippy::unwrap_used,
        reason = "writing into preallocated buffer should not trigger IO or EOF error"
    )]
    {
        let mut writer = &mut key[..];
        writer.write_u8(b'c').unwrap();
        writer.write_u64::<BE>(keyspace_id).unwrap();
        writer.write_all(name.as_bytes()).unwrap();
    }

    key.freeze().into()
}

/// Meta key storing the monotonic keyspace-ID high-water mark.
///
/// Its value is the next ID that may be allocated (`max_ever_allocated_id + 1`)
/// encoded as big-endian `u64`. It is committed in the same ingestion batch as
/// a new keyspace's registry entries, so ID allocation and registration become
/// atomic with respect to the meta keyspace.
///
/// Persisting the watermark means keyspace IDs are never reused after
/// delete/recreate cycles or restarts: a freshly created keyspace can never
/// target a directory (or journal records) that belonged to a deleted
/// incarnation carrying the same numeric ID.
///
/// Key layout: the single tag byte `b'i'`.
pub fn encode_id_watermark_key() -> crate::UserKey {
    crate::UserKey::from(&b"i"[..])
}

fn encode_id_watermark_value(next_id: InternalKeyspaceId) -> UserValue {
    UserValue::new(&next_id.to_be_bytes())
}

/// Reads a big-endian `u64` from the first 8 bytes of `bytes`, returning
/// `None` if the slice is too short.
fn read_u64_be_prefix(bytes: &[u8]) -> Option<InternalKeyspaceId> {
    let raw: [u8; std::mem::size_of::<InternalKeyspaceId>()] = bytes.get(..8)?.try_into().ok()?;
    Some(InternalKeyspaceId::from_be_bytes(raw))
}

fn decode_id_watermark(value: &[u8]) -> Option<InternalKeyspaceId> {
    read_u64_be_prefix(value)
}

/// A point-in-time snapshot of the meta keyspace's keyspace registry,
/// loaded with a single scan during recovery.
///
/// This replaces dozens of per-keyspace point reads (one per config field and
/// one ID->name resolution per directory / journal record), which is what
/// made reopening databases with many keyspaces slow.
#[derive(Debug, Default)]
pub(crate) struct KeyspaceRegistry {
    /// Live `n<id>` -> name mappings (tombstoned entries are not yielded).
    pub names: HashMap<InternalKeyspaceId, StrView>,

    /// Live `c<id><config-name>` -> encoded config values, grouped by ID.
    pub configs: HashMap<InternalKeyspaceId, HashMap<String, UserValue>>,

    /// Persisted monotonic ID high-water mark (next allocatable ID).
    pub id_watermark: Option<InternalKeyspaceId>,
}

/// The meta keyspace keeps mappings of keyspace names to their internal IDs and configurations
///
/// The meta keyspace is always keyspace #0.
///
/// The schema looks roughtly like this:
///
/// ```md
/// 'c' + <keyspace_id> + <config_key> -> <serialized config parameter>
/// 'n' + <keyspace_id>                -> <name as UTF-8 bytes>
/// 'i'                                -> <next keyspace id, big-endian u64>
/// ```
#[derive(Clone)]
pub struct MetaKeyspace {
    /// The actual backing LSM-tree
    ///
    /// We never commit data through the WAL but write tables directly using
    /// lsm-tree's ingestion API.
    inner: AnyTree,

    /// Dictionary of all keyspaces
    #[doc(hidden)]
    pub keyspaces: Arc<RwLock<Keyspaces>>,

    seqno_generator: SequenceNumberCounter,
    visible_seqno: SequenceNumberCounter,
}

impl MetaKeyspace {
    pub(crate) fn new(
        inner: AnyTree,
        keyspaces: Arc<RwLock<Keyspaces>>,
        seqno_generator: SequenceNumberCounter,
        visible_seqno: SequenceNumberCounter,
    ) -> Self {
        Self {
            inner,
            keyspaces,
            seqno_generator,
            visible_seqno,
        }
    }

    #[cfg(test)]
    fn len(&self) -> crate::Result<usize> {
        self.inner.len(SeqNo::MAX, None).map_err(Into::into)
    }

    /// Loads the whole keyspace registry in a single meta-tree scan.
    ///
    /// The meta tree only contains registry keys (`c*`, `n*`, `i`), so a full
    /// scan is cheap and avoids issuing ~20 point reads per keyspace during
    /// recovery. The MVCC iterator at `SeqNo::MAX` yields only the latest
    /// visible version of each key, so tombstoned (deleted) keyspaces are
    /// automatically excluded.
    pub(crate) fn load_registry(&self) -> crate::Result<KeyspaceRegistry> {
        let mut registry = KeyspaceRegistry::default();

        for guard in self.inner.iter(SeqNo::MAX, None) {
            let (key, value) = guard.into_inner()?;
            let key = key.as_ref();

            let Some((tag, rest)) = key.split_first() else {
                continue;
            };

            match tag {
                // 'n' + u64 BE id -> name
                b'n' => {
                    let Some(id) = read_u64_be_prefix(rest) else {
                        continue;
                    };

                    let Ok(name) = std::str::from_utf8(&value) else {
                        log::error!(
                            "Keyspace name for id={id} in meta keyspace is not valid UTF-8 - registry corrupted"
                        );
                        return Err(crate::Error::Unrecoverable);
                    };

                    registry.names.insert(id, StrView::from(name));
                }
                // 'c' + u64 BE id + config key name -> encoded config value
                b'c' => {
                    let Some(id) = read_u64_be_prefix(rest) else {
                        continue;
                    };

                    let Some(config_name_bytes) = rest.get(8..) else {
                        continue;
                    };

                    let Ok(config_name) = std::str::from_utf8(config_name_bytes) else {
                        log::error!(
                            "Config key name for keyspace id={id} in meta keyspace is not valid UTF-8 - registry corrupted"
                        );
                        return Err(crate::Error::Unrecoverable);
                    };

                    registry
                        .configs
                        .entry(id)
                        .or_default()
                        .insert(config_name.to_owned(), value);
                }
                // 'i' -> u64 BE next keyspace id
                b'i' => {
                    if let Some(watermark) = decode_id_watermark(&value) {
                        registry.id_watermark = Some(watermark);
                    }
                }
                _ => {
                    log::warn!("Unknown key in meta keyspace: {key:?}");
                }
            }
        }

        Ok(registry)
    }

    fn maintenance(&self) -> crate::Result<()> {
        self.inner
            .compact(
                Arc::new(
                    crate::compaction::Leveled::default()
                        .with_l0_threshold(2)
                        .with_level_ratio_policy(vec![20.0]),
                ),
                0,
            )
            .map_err(Into::into)
    }

    pub(crate) fn create_keyspace(
        &self,
        keyspace_id: InternalKeyspaceId,
        name: &str,
        keyspace: Keyspace,
        mut keyspaces: RwLockWriteGuard<'_, Keyspaces>,
    ) -> crate::Result<()> {
        let mut kvs = keyspace.config.encode_kvs(keyspace_id);

        kvs.push({
            let mut key: Vec<u8> =
                Vec::with_capacity(std::mem::size_of::<InternalKeyspaceId>() + 1);
            key.push(b'n');
            key.extend(keyspace_id.to_be_bytes());

            let value = UserValue::new(name.as_bytes());

            (key.into(), value)
        });

        // Persist the monotonic ID high-water mark in the SAME ingestion batch
        // as the registry entries, so the allocation cannot be lost or observed
        // without the keyspace registration (and vice versa).
        kvs.push((
            encode_id_watermark_key(),
            encode_id_watermark_value(keyspace_id + 1),
        ));

        kvs.sort_by(|(a, _), (b, _)| a.cmp(b));

        #[cfg(debug_assertions)]
        {
            assert!(
                kvs.is_sorted_by_key(|(k, _)| k),
                "config KVs need to be sorted by key",
            );
        }

        let mut ingestion = self.inner.ingestion()?;

        for kv in kvs {
            ingestion.write(kv.0, kv.1)?;
        }

        ingestion.finish()?;

        keyspaces.insert(name.into(), keyspace);

        self.maintenance()
            .inspect_err(|e| {
                log::warn!("Meta keyspace maintenance failed: {e:?}");
            })
            .ok();

        Ok(())
    }

    pub(crate) fn remove_keyspace(&self, name: &str) -> crate::Result<()> {
        let mut lock = self.keyspaces.write().expect("lock is poisoned");

        let Some(keyspace) = lock.get(name) else {
            return Ok(());
        };

        let seqno = self.seqno_generator.next();

        let mut ingestion = self.inner.ingestion()?;
        {
            // Remove all config KVs
            let pfx: Vec<u8> = {
                let mut v = vec![];
                v.push(b'c');
                v.extend(keyspace.id.to_be_bytes());
                v
            };

            for config_kv in self.inner.prefix(pfx, SeqNo::MAX, None) {
                use lsm_tree::Guard;

                let key = config_kv.key()?;
                ingestion.write_tombstone(key)?;
            }

            // Remove ID -> name mapping
            let mut key: Vec<u8> =
                Vec::with_capacity(std::mem::size_of::<InternalKeyspaceId>() + 1);
            key.push(b'n');
            key.extend(keyspace.id.to_be_bytes());
            ingestion.write_tombstone(key)?;
        }
        ingestion.finish()?;

        self.visible_seqno.fetch_max(seqno + 1);

        lock.remove(name);

        self.maintenance()
            .inspect_err(|e| {
                log::warn!("Meta keyspace maintenance failed: {e:?}");
            })
            .ok();

        Ok(())
    }

    pub(crate) fn keyspace_exists(&self, name: &str) -> bool {
        self.keyspaces
            .read()
            .expect("lock is poisoned")
            .contains_key(name)
    }
}

#[cfg(test)]
mod tests {
    use crate::{Database, Guard, KeyspaceCreateOptions, Readable, SingleWriterTxDatabase};
    use test_log::test;

    const ITEM_COUNT: usize = 10;

    #[test]
    fn meta_keyspace_smoke_test() -> crate::Result<()> {
        use crate::AbstractTree;
        use lsm_tree::SeqNo;

        let folder = tempfile::tempdir()?;

        {
            let db = Database::builder(&folder).open()?;

            assert_eq!(
                None,
                db.meta_keyspace
                    .inner
                    .get(&['n' as u8, 0, 0, 0, 0, 0, 0, 0, 1], SeqNo::MAX)?
                    .as_deref(),
            );

            let _ks = db.keyspace("items", Default::default)?;

            assert_eq!(
                Some(b"items".as_slice()),
                db.meta_keyspace
                    .inner
                    .get(&['n' as u8, 0, 0, 0, 0, 0, 0, 0, 1], SeqNo::MAX)?
                    .as_deref(),
            );
            assert_eq!(
                Some([3u8].as_slice()),
                db.meta_keyspace
                    .inner
                    .get(
                        &[
                            'c' as u8, 0, 0, 0, 0, 0, 0, 0, 1, 'v' as u8, 'e' as u8, 'r' as u8,
                            's' as u8, 'i' as u8, 'o' as u8, 'n' as u8
                        ],
                        SeqNo::MAX
                    )?
                    .as_deref(),
            );
        }

        // Config should still exists after recovery, even without opening the keyspace
        {
            let db = Database::builder(&folder).open()?;

            assert_eq!(
                Some(b"items".as_slice()),
                db.meta_keyspace
                    .inner
                    .get(&['n' as u8, 0, 0, 0, 0, 0, 0, 0, 1], SeqNo::MAX)?
                    .as_deref(),
            );
            assert_eq!(
                Some([3u8].as_slice()),
                db.meta_keyspace
                    .inner
                    .get(
                        &[
                            'c' as u8, 0, 0, 0, 0, 0, 0, 0, 1, 'v' as u8, 'e' as u8, 'r' as u8,
                            's' as u8, 'i' as u8, 'o' as u8, 'n' as u8
                        ],
                        SeqNo::MAX
                    )?
                    .as_deref(),
            );
        }

        Ok(())
    }

    #[test]
    fn keyspace_delete() -> crate::Result<()> {
        let folder = tempfile::tempdir()?;

        let path;

        {
            let db = Database::builder(&folder).open()?;

            assert_eq!(0, db.meta_keyspace.len()?);

            let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;
            path = tree.path().to_path_buf();

            assert!(path.try_exists()?);
            assert!(db.meta_keyspace.len()? > 0);

            for x in 0..ITEM_COUNT as u64 {
                let key = x.to_be_bytes();
                let value = nanoid::nanoid!();
                tree.insert(key, value.as_bytes())?;
            }

            for x in 0..ITEM_COUNT as u64 {
                let key: [u8; 8] = (x + ITEM_COUNT as u64).to_be_bytes();
                let value = nanoid::nanoid!();
                tree.insert(key, value.as_bytes())?;
            }

            assert_eq!(tree.len()?, ITEM_COUNT * 2);
            assert_eq!(tree.iter().flat_map(Guard::key).count(), ITEM_COUNT * 2);
            assert_eq!(
                tree.iter().rev().flat_map(Guard::key).count(),
                ITEM_COUNT * 2,
            );
        }

        for _ in 0..3 {
            let db = Database::builder(&folder).open()?;

            let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;

            assert!(path.try_exists()?);
            assert!(db.meta_keyspace.len()? > 0);

            assert_eq!(tree.len()?, ITEM_COUNT * 2);
            assert_eq!(tree.iter().flat_map(Guard::key).count(), ITEM_COUNT * 2);
            assert_eq!(
                tree.iter().rev().flat_map(Guard::key).count(),
                ITEM_COUNT * 2,
            );
        }

        {
            let db = Database::builder(&folder).open()?;

            let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;
            assert!(path.try_exists()?);
            assert!(db.meta_keyspace.len()? > 0);

            db.delete_keyspace(tree)?;
            assert!(!path.try_exists()?);

            // The registry entries of the deleted keyspace are gone; the
            // monotonic ID watermark (`i` key, next id = 2) is retained so the
            // deleted id 1 can never be reused.
            let registry = db.meta_keyspace.load_registry()?;
            assert!(registry.names.is_empty());
            assert!(registry.configs.is_empty());
            assert_eq!(Some(2), registry.id_watermark);
        }

        {
            let db = Database::builder(&folder).open()?;
            assert!(!path.try_exists()?);

            let registry = db.meta_keyspace.load_registry()?;
            assert!(registry.names.is_empty());
            assert!(registry.configs.is_empty());
            assert_eq!(Some(2), registry.id_watermark);
        }

        Ok(())
    }

    #[test]
    fn tx_keyspace_delete() -> crate::Result<()> {
        let folder = tempfile::tempdir()?;

        let path;

        {
            let db = SingleWriterTxDatabase::builder(&folder).open()?;

            let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;
            path = tree.path();

            assert!(path.try_exists()?);

            for x in 0..ITEM_COUNT as u64 {
                let key = x.to_be_bytes();
                let value = nanoid::nanoid!();
                tree.insert(key, value.as_bytes())?;
            }

            for x in 0..ITEM_COUNT as u64 {
                let key: [u8; 8] = (x + ITEM_COUNT as u64).to_be_bytes();
                let value = nanoid::nanoid!();
                tree.insert(key, value.as_bytes())?;
            }

            assert_eq!(db.read_tx().len(&tree)?, ITEM_COUNT * 2);
            assert_eq!(
                db.read_tx().iter(&tree).flat_map(Guard::key).count(),
                ITEM_COUNT * 2,
            );
            assert_eq!(
                db.read_tx().iter(&tree).rev().flat_map(Guard::key).count(),
                ITEM_COUNT * 2,
            );
        }

        for _ in 0..3 {
            let db = SingleWriterTxDatabase::builder(&folder).open()?;

            let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;

            assert_eq!(db.read_tx().len(&tree)?, ITEM_COUNT * 2);
            assert_eq!(
                db.read_tx().iter(&tree).flat_map(Guard::key).count(),
                ITEM_COUNT * 2,
            );
            assert_eq!(
                db.read_tx().iter(&tree).rev().flat_map(Guard::key).count(),
                ITEM_COUNT * 2,
            );

            assert!(path.try_exists()?);
        }

        {
            let db = SingleWriterTxDatabase::builder(&folder).open()?;

            {
                let tree = db.keyspace("default", KeyspaceCreateOptions::default)?;

                assert!(path.try_exists()?);

                db.inner().delete_keyspace(tree.inner().clone())?;
            }

            assert!(!path.try_exists()?);
        }

        {
            let _db = Database::builder(&folder).open()?;
            assert!(!path.try_exists()?);
        }

        Ok(())
    }

    #[test]
    fn keyspace_delete_and_reopening_behavior() -> crate::Result<()> {
        let keyspace_name = "default";
        let folder = tempfile::tempdir()?;

        let keyspace_exists = |id: u64| -> std::io::Result<bool> {
            folder
                .path()
                .join("keyspaces")
                .join(id.to_string())
                .try_exists()
        };

        let db = Database::builder(&folder).open()?;
        assert!(!keyspace_exists(1)?);

        let keyspace = db.keyspace(keyspace_name, KeyspaceCreateOptions::default)?;
        assert!(keyspace_exists(1)?);

        db.delete_keyspace(keyspace)?;
        assert!(!keyspace_exists(1)?);

        assert!(db
            .keyspace("default", KeyspaceCreateOptions::default)
            .is_ok());
        assert!(keyspace_exists(2)?);

        Ok(())
    }
}
