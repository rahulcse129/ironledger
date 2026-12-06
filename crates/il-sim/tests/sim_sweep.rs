//! Deterministic cluster simulation tests and sweeps for `il-sim`.

use il_sim::{run_simulation, sweep_seeds, DiskFaultConfig, SimConfig, SimDisk};
use il_storage::{LsmConfig, LsmEngine, StorageError};

#[test]
fn smoke_simulation_seeds_pass() {
    let cfg = SimConfig::default();
    let res = sweep_seeds(1, 30, 4, &cfg);
    assert!(
        res.first_failure.is_none(),
        "simulation failure: {:?}",
        res.first_failure
    );
    assert_eq!(res.passed, 30);
}

#[test]
fn five_node_cluster_survives_double_crash_and_partitions() {
    let cfg = SimConfig {
        num_nodes: 5,
        chaos_ticks: 260,
        heal_ticks: 140,
        max_crashed_nodes: 2,
        ..SimConfig::default()
    };
    for seed in 10_000..10_020 {
        let report = run_simulation(seed, &cfg).unwrap();
        assert!(report.total_ticks > 0);
    }
}

#[test]
fn disk_write_and_torn_write_faults_never_corrupt_cluster() {
    let cfg = SimConfig {
        num_nodes: 3,
        chaos_ticks: 220,
        heal_ticks: 120,
        disk: DiskFaultConfig {
            write_error_prob: 0.02,
            torn_write_prob: 0.01,
            sync_error_prob: 0.01,
            crash_torn_tail_prob: 0.6,
        },
        ..SimConfig::default()
    };
    let res = sweep_seeds(5_000, 20, 4, &cfg);
    assert!(
        res.first_failure.is_none(),
        "disk-fault simulation failure: {:?}",
        res.first_failure
    );
}

#[test]
fn sim_disk_detects_bit_flip_corruption() {
    let disk = SimDisk::new(42, DiskFaultConfig::default());
    let lsm_cfg = LsmConfig {
        memtable_flush_bytes: 256,
        ..LsmConfig::default()
    };
    {
        let mut engine = LsmEngine::open(disk.clone(), lsm_cfg.clone()).unwrap();
        for i in 0..20u32 {
            engine
                .put(format!("k:{i:04}"), format!("value-data-{i:04}"))
                .unwrap();
        }
        engine.flush().unwrap();
    }
    // Flip a bit inside the manifest file to verify CRC32 corruption detection.
    assert!(disk.inject_bit_flip("MANIFEST", 4));
    let err = LsmEngine::open(disk, lsm_cfg).err().unwrap();
    assert!(matches!(err, StorageError::Corruption { .. }));
}

#[test]
#[ignore = "PR CI sweep: run with `cargo test -p il-sim --release -- --ignored pr_sweep`"]
fn pr_sweep() {
    let cfg = SimConfig::default();
    let threads = std::thread::available_parallelism().map_or(4, usize::from);
    let res = sweep_seeds(0, 1_000, threads, &cfg);
    assert!(
        res.first_failure.is_none(),
        "PR sweep failed at: {:?}",
        res.first_failure
    );
}

#[test]
#[ignore = "Full 10,000-seed sweep: run with `cargo test -p il-sim --release -- --ignored full_sweep_10k`"]
fn full_sweep_10k() {
    let cfg = SimConfig::default();
    let threads = std::thread::available_parallelism().map_or(4, usize::from);
    let res = sweep_seeds(0, 10_000, threads, &cfg);
    assert!(
        res.first_failure.is_none(),
        "10k sweep failed at: {:?}",
        res.first_failure
    );
}
