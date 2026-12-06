# Storage Micro-Benchmarks (`il-storage`)

Measured on Windows 11 (`x86_64-pc-windows-gnu`, `rustc 1.100.1`, Criterion 0.5.1, `FsyncPolicy::Never`, local NVMe/SSD temp directory):

| Benchmark | Mean Time | Throughput | Notes |
|---|---:|---:|---|
| `lsm_write_batch/1` | `27.50 µs` | `36.37 Kelem/s` | Single 8-byte key, 128-byte value |
| `lsm_write_batch/100` | `376.44 µs` | `265.65 Kelem/s` | 100-op WAL + MemTable batch |
| `lsm_point_get_hit` | `4.48 µs` | — | Flushed SSTables + LRU block cache |
| `lsm_point_get_miss_bloom` | `143.76 ns` | — | Rejected by per-SSTable Bloom filter |

## Deterministic Simulation Verification (`il-sim`)

| Suite | Scope | Result | Duration |
|---|---|---|---|
| `pr_sweep` | 1,000 seeds (3-node cluster, crashes, partitions, packet loss/duplication, snapshots) | `1,000 / 1,000` passed (0 violations) | `14.71 s` |
| `full_sweep_10k` | 10,000 distinct seeds (3-node cluster, chaos + heal durability oracle) | `10,000 / 10,000` passed (0 violations) | `118.91 s` |
| `five_node_cluster_survives_double_crash_and_partitions` | 20 seeds (5-node cluster, up to 2 simultaneous node crashes + partitions) | `20 / 20` passed (0 violations) | — |
| `disk_write_and_torn_write_faults_never_corrupt_cluster` | 20 seeds (3-node cluster + probabilistic write errors, torn writes, sync failures) | `20 / 20` passed (0 violations) | — |
