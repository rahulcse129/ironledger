//! `ironledger-cli`: Cluster inspection, ledger operations, and load generator (NW-5).

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::{Parser, Subcommand};
use il_client::{ClientConfig, IronledgerClient};
use il_ledger::{AccountFlags, CreateAccount, CreateTransfer, TransferKind, TransferResult};

#[derive(Debug, Parser)]
#[command(name = "ironledger-cli", about = "CLI & load generator for Ironledger")]
struct Cli {
    /// Comma-separated gRPC endpoints (e.g. `http://127.0.0.1:50051,http://127.0.0.1:50052`).
    #[arg(
        long,
        env = "IRONLEDGER_ENDPOINTS",
        default_value = "http://127.0.0.1:50051"
    )]
    endpoints: String,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Print Raft and ledger status for every configured endpoint.
    Status,
    /// Create a new double-entry account.
    CreateAccount {
        #[arg(long)]
        id: u128,
        #[arg(long, default_value_t = 840)]
        ledger: u32,
        /// Flag mode: `none`, `debits-lte-credits`, or `credits-lte-debits`.
        #[arg(long, default_value = "debits-lte-credits")]
        flags: String,
    },
    /// Submit a single-phase or two-phase transfer.
    Transfer {
        #[arg(long)]
        id: u128,
        #[arg(long, default_value_t = 0)]
        debit: u128,
        #[arg(long, default_value_t = 0)]
        credit: u128,
        #[arg(long, default_value_t = 0)]
        amount: u128,
        #[arg(long, default_value_t = 840)]
        ledger: u32,
        /// Mode: `single`, `pending`, `post`, or `void`.
        #[arg(long, default_value = "single")]
        mode: String,
        #[arg(long, default_value_t = 0)]
        timeout: u64,
        #[arg(long)]
        pending_id: Option<u128>,
    },
    /// Lookup an account and print its balances.
    LookupAccount {
        #[arg(long)]
        id: u128,
    },
    /// Lookup a transfer by ID.
    LookupTransfer {
        #[arg(long)]
        id: u128,
    },
    /// Fetch paginated transfer history for an account.
    History {
        #[arg(long)]
        account_id: u128,
        #[arg(long, default_value_t = 20)]
        limit: u32,
    },
    /// Run a concurrent batched transfer load generator and report throughput + latency percentiles.
    LoadGen {
        #[arg(long, default_value_t = 4)]
        workers: usize,
        #[arg(long, default_value_t = 50)]
        batch_size: usize,
        #[arg(long, default_value_t = 20)]
        batches_per_worker: usize,
        #[arg(long, default_value_t = 840)]
        ledger: u32,
    },
}

fn parse_endpoints(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

fn parse_flags(raw: &str) -> Result<AccountFlags, String> {
    match raw {
        "none" => Ok(AccountFlags::NONE),
        "debits-lte-credits" => Ok(AccountFlags::DEBITS_MUST_NOT_EXCEED_CREDITS),
        "credits-lte-debits" => Ok(AccountFlags::CREDITS_MUST_NOT_EXCEED_DEBITS),
        other => Err(format!("unknown flags '{other}'")),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    let endpoints = parse_endpoints(&cli.endpoints);
    let mut client = IronledgerClient::new(ClientConfig::new(endpoints.clone()))?;

    match cli.command {
        Commands::Status => {
            for (ep, res) in client.cluster_status().await {
                match res {
                    Ok(st) => println!(
                        "{ep} -> node={} role={} term={} leader={} commit={} applied={} accounts={} transfers={}",
                        st.node_id,
                        st.role,
                        st.current_term,
                        st.leader_id,
                        st.commit_index,
                        st.last_applied,
                        st.account_count,
                        st.transfer_count
                    ),
                    Err(e) => println!("{ep} -> ERROR: {e}"),
                }
            }
        }
        Commands::CreateAccount { id, ledger, flags } => {
            let flags = parse_flags(&flags)?;
            let res = client
                .create_accounts(&[CreateAccount {
                    id,
                    ledger,
                    flags,
                    user_data: 0,
                }])
                .await?;
            println!("CreateAccount({id}): {:?}", res[0]);
        }
        Commands::Transfer {
            id,
            debit,
            credit,
            amount,
            ledger,
            mode,
            timeout,
            pending_id,
        } => {
            let kind = match mode.as_str() {
                "single" => TransferKind::SinglePhase,
                "pending" => TransferKind::Pending { timeout },
                "post" => TransferKind::PostPending {
                    pending_id: pending_id.ok_or("--pending-id required for post")?,
                    amount: (amount > 0).then_some(amount),
                },
                "void" => TransferKind::VoidPending {
                    pending_id: pending_id.ok_or("--pending-id required for void")?,
                },
                other => return Err(format!("unknown transfer mode '{other}'").into()),
            };
            let res = client
                .create_transfers(&[CreateTransfer {
                    id,
                    debit_account_id: debit,
                    credit_account_id: credit,
                    amount,
                    ledger,
                    kind,
                    user_data: 0,
                }])
                .await?;
            println!("Transfer({id}): {:?}", res[0]);
        }
        Commands::LookupAccount { id } => {
            let found = client.lookup_accounts(&[id]).await?;
            println!("{found:#?}");
        }
        Commands::LookupTransfer { id } => {
            let found = client.lookup_transfers(&[id]).await?;
            println!("{found:#?}");
        }
        Commands::History { account_id, limit } => {
            let found = client
                .get_account_transfers(account_id, None, limit)
                .await?;
            println!("{found:#?}");
        }
        Commands::LoadGen {
            workers,
            batch_size,
            batches_per_worker,
            ledger,
        } => {
            run_load_gen(endpoints, workers, batch_size, batches_per_worker, ledger).await?;
        }
    }
    Ok(())
}

async fn run_load_gen(
    endpoints: Vec<String>,
    workers: usize,
    batch_size: usize,
    batches_per_worker: usize,
    ledger: u32,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut setup_client = IronledgerClient::new(ClientConfig::new(endpoints.clone()))?;
    let base_ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_micros();

    // Create 1 treasury account + 10 customer deposit accounts.
    let mut accts = vec![CreateAccount {
        id: base_ts + 1,
        ledger,
        flags: AccountFlags::NONE,
        user_data: 0,
    }];
    for i in 2..=11u128 {
        accts.push(CreateAccount {
            id: base_ts + i,
            ledger,
            flags: AccountFlags::DEBITS_MUST_NOT_EXCEED_CREDITS,
            user_data: 0,
        });
    }
    let _ = setup_client.create_accounts(&accts).await?;

    let id_counter = Arc::new(AtomicU64::new(1));
    let started = Instant::now();
    let mut handles = Vec::with_capacity(workers);

    for _ in 0..workers {
        let eps = endpoints.clone();
        let counter = Arc::clone(&id_counter);
        handles.push(tokio::spawn(async move {
            let mut c = IronledgerClient::new(ClientConfig::new(eps)).expect("valid config");
            let mut latencies_us = Vec::with_capacity(batches_per_worker);
            let mut applied = 0usize;

            for b in 0..batches_per_worker {
                let mut batch = Vec::with_capacity(batch_size);
                for i in 0..batch_size {
                    let seq = counter.fetch_add(1, Ordering::Relaxed);
                    let to = base_ts + 2 + ((b + i) as u128 % 10);
                    batch.push(CreateTransfer {
                        id: base_ts.wrapping_mul(1_000_000) + u128::from(seq),
                        debit_account_id: base_ts + 1,
                        credit_account_id: to,
                        amount: 100,
                        ledger,
                        kind: TransferKind::SinglePhase,
                        user_data: u128::from(seq),
                    });
                }
                let t0 = Instant::now();
                if let Ok(results) = c.create_transfers(&batch).await {
                    latencies_us.push(t0.elapsed().as_micros() as u64);
                    applied += results
                        .iter()
                        .filter(|r| {
                            matches!(
                                r,
                                TransferResult::Applied | TransferResult::IdempotentApplied
                            )
                        })
                        .count();
                }
            }
            (applied, latencies_us)
        }));
    }

    let mut total_applied = 0usize;
    let mut all_lat = Vec::new();
    for h in handles {
        let (a, lats) = h.await?;
        total_applied += a;
        all_lat.extend(lats);
    }
    let elapsed = started.elapsed().max(Duration::from_millis(1));
    all_lat.sort_unstable();
    let p50 = percentile(&all_lat, 50);
    let p95 = percentile(&all_lat, 95);
    let p99 = percentile(&all_lat, 99);
    let tps = f64::from(u32::try_from(total_applied).unwrap_or(u32::MAX)) / elapsed.as_secs_f64();

    println!(
        "LoadGen complete: applied={total_applied} elapsed={elapsed:.2?} throughput={tps:.1} tx/s batch_p50={p50}µs batch_p95={p95}µs batch_p99={p99}µs"
    );
    Ok(())
}

fn percentile(sorted: &[u64], pct: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = (sorted.len().saturating_sub(1) * pct) / 100;
    sorted[idx]
}
