//! Model-based property tests and crash recovery tests for `il-storage`.

use std::collections::BTreeMap;

use bytes::Bytes;
use il_storage::fs::{LocalFsStorage, StorageBackend, StorageFile};
use il_storage::manifest::{Manifest, MANIFEST_TMP_FILE};
use il_storage::wal::FsyncPolicy;
use il_storage::{LsmConfig, LsmEngine};
use proptest::prelude::*;

fn small_config() -> LsmConfig {
    LsmConfig {
        memtable_flush_bytes: 512,
        l0_compaction_trigger: 3,
        l1_max_bytes: 2048,
        level_size_multiplier: 2,
        num_levels: 4,
        target_sstable_bytes: 1024,
        block_size: 128,
        bloom_bits_per_key: 10,
        block_cache_bytes: 4096,
        fsync_policy: FsyncPolicy::EveryWrite,
    }
}

#[derive(Debug, Clone)]
enum ModelOp {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
    Flush,
    Reopen,
}

fn op_strategy() -> impl Strategy<Value = ModelOp> {
    let key_strat = prop::collection::vec(b'a'..=b'z', 1..=8);
    let val_strat = prop::collection::vec(any::<u8>(), 0..=48);
    prop_oneof![
        6 => (key_strat.clone(), val_strat).prop_map(|(k, v)| ModelOp::Put(k, v)),
        2 => key_strat.prop_map(ModelOp::Delete),
        1 => Just(ModelOp::Flush),
        1 => Just(ModelOp::Reopen),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(40))]

    #[test]
    fn lsm_matches_btreemap_model(ops in prop::collection::vec(op_strategy(), 1..120)) {
        let dir = tempfile::tempdir().unwrap();
        let mut engine = LsmEngine::open(LocalFsStorage::open(dir.path()).unwrap(), small_config()).unwrap();
        let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();

        for op in ops {
            match op {
                ModelOp::Put(k, v) => {
                    engine.put(k.clone(), v.clone()).unwrap();
                    model.insert(k, v);
                }
                ModelOp::Delete(k) => {
                    engine.delete(k.clone()).unwrap();
                    model.remove(&k);
                }
                ModelOp::Flush => {
                    engine.flush().unwrap();
                }
                ModelOp::Reopen => {
                    drop(engine);
                    engine = LsmEngine::open(LocalFsStorage::open(dir.path()).unwrap(), small_config()).unwrap();
                }
            }
        }

        // Verify every key in model and absent keys.
        for (k, v) in &model {
            let got = engine.get(k).unwrap();
            prop_assert_eq!(got.as_deref(), Some(v.as_slice()));
        }

        // Verify full range scan matches BTreeMap exactly.
        let scanned: Vec<(Vec<u8>, Vec<u8>)> = engine
            .scan(b"", b"\xff\xff\xff\xff\xff\xff\xff\xff\xff")
            .unwrap()
            .into_iter()
            .map(|(k, v)| (k.to_vec(), v.to_vec()))
            .collect();
        let expected: Vec<(Vec<u8>, Vec<u8>)> = model.into_iter().collect();
        prop_assert_eq!(scanned, expected);
    }
}

#[test]
fn crash_recovery_discards_torn_wal_and_orphan_tmp_files() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = small_config();

    {
        let backend = LocalFsStorage::open(dir.path()).unwrap();
        let mut engine = LsmEngine::open(backend, cfg.clone()).unwrap();
        for i in 0..80u32 {
            engine
                .put(format!("acct:{i:04}"), format!("balance:{i}"))
                .unwrap();
        }
        engine.flush().unwrap();
        for i in 80..95u32 {
            engine
                .put(format!("acct:{i:04}"), format!("balance:{i}"))
                .unwrap();
        }
        engine.delete(b"acct:0010".as_slice()).unwrap();
        assert!(engine.stats().compactions_completed >= 1);
    }

    // Simulate crash artifacts: orphan MANIFEST.tmp + torn WAL tail bytes.
    let backend = LocalFsStorage::open(dir.path()).unwrap();
    backend
        .write_new(MANIFEST_TMP_FILE, b"corrupt-partial-manifest", false)
        .unwrap();
    let active_wal = Manifest::load(&backend).unwrap().active_wal_id;
    let mut wal_file = backend
        .create_or_append(&Manifest::wal_file_name(active_wal))
        .unwrap();
    wal_file
        .append(&[0x50, 0x00, 0x00, 0x00, 0x11, 0x22, 0x33, 0x44, 0xaa, 0xbb])
        .unwrap();
    drop(wal_file);

    let recovered = LsmEngine::open(backend, cfg).unwrap();
    assert_eq!(recovered.get(b"acct:0010").unwrap(), None);
    for i in 0..95u32 {
        if i == 10 {
            continue;
        }
        let val = recovered.get(format!("acct:{i:04}").as_bytes()).unwrap();
        assert_eq!(val, Some(Bytes::from(format!("balance:{i}"))));
    }
    assert!(recovered.stats().level_table_counts[1] >= 1);
}
