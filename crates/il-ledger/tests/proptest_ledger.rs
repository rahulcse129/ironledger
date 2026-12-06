//! Property-based accounting invariant tests for `il-ledger`.

use il_ledger::{
    AccountFlags, AccountResult, CreateAccount, CreateTransfer, LedgerCommand, LedgerCommandOutput,
    LedgerState, TransferKind, TransferResult,
};
use proptest::prelude::*;

#[derive(Debug, Clone)]
enum Action {
    Single {
        from: u128,
        to: u128,
        amount: u128,
        ledger: u32,
    },
    Pending {
        from: u128,
        to: u128,
        amount: u128,
        timeout: u64,
    },
    Post {
        pending_id: u128,
        partial: bool,
    },
    Void {
        pending_id: u128,
    },
    RetryLast,
}

fn action_strategy() -> impl Strategy<Value = Action> {
    prop_oneof![
        5 => (1u128..=5, 1u128..=5, 1u128..=200, prop_oneof![Just(840u32), Just(978u32)])
            .prop_map(|(from, to, amount, ledger)| Action::Single {
                from,
                to,
                amount,
                ledger,
            }),
        2 => (1u128..=5, 1u128..=5, 1u128..=150, 0u64..=20)
            .prop_map(|(from, to, amount, timeout)| Action::Pending {
                from,
                to,
                amount,
                timeout,
            }),
        2 => (1u128..=500, any::<bool>()).prop_map(|(pending_id, partial)| Action::Post {
            pending_id,
            partial,
        }),
        1 => (1u128..=500).prop_map(|pending_id| Action::Void { pending_id }),
        2 => Just(Action::RetryLast),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn ledger_balances_always_reconcile_and_stay_deterministic(
        actions in prop::collection::vec(action_strategy(), 1..150)
    ) {
        let mut ledger_a = LedgerState::new();
        let mut ledger_b = LedgerState::new();

        // Create 5 accounts across two currencies (840 USD, 978 EUR).
        // Account 1 (USD) and Account 4 (EUR) are unrestricted treasury accounts.
        let init = LedgerCommand::CreateAccounts(vec![
            CreateAccount { id: 1, ledger: 840, flags: AccountFlags::NONE, user_data: 0 },
            CreateAccount { id: 2, ledger: 840, flags: AccountFlags::DEBITS_MUST_NOT_EXCEED_CREDITS, user_data: 0 },
            CreateAccount { id: 3, ledger: 840, flags: AccountFlags::DEBITS_MUST_NOT_EXCEED_CREDITS, user_data: 0 },
            CreateAccount { id: 4, ledger: 978, flags: AccountFlags::NONE, user_data: 0 },
            CreateAccount { id: 5, ledger: 978, flags: AccountFlags::CREDITS_MUST_NOT_EXCEED_DEBITS, user_data: 0 },
        ]);
        let r_a = ledger_a.apply_command(1, 100, &init);
        let r_b = ledger_b.apply_command(1, 100, &init);
        prop_assert_eq!(&r_a, &r_b);
        prop_assert_eq!(r_a, LedgerCommandOutput::Accounts(vec![AccountResult::Created; 5]));

        let mut last_tx: Option<CreateTransfer> = None;
        let mut next_id = 10_000u128;

        for (step_idx, act) in actions.into_iter().enumerate() {
            let log_idx = (step_idx as u64) + 2;
            let ts = 100 + (step_idx as u64) * 3;
            let tx = match act {
                Action::Single { from, to, amount, ledger, .. } => {
                    next_id += 1;
                    CreateTransfer {
                        id: next_id,
                        debit_account_id: from,
                        credit_account_id: to,
                        amount,
                        ledger,
                        kind: TransferKind::SinglePhase,
                        user_data: 0,
                    }
                }
                Action::Pending { from, to, amount, timeout, .. } => {
                    next_id += 1;
                    CreateTransfer {
                        id: next_id,
                        debit_account_id: from,
                        credit_account_id: to,
                        amount,
                        ledger: 840,
                        kind: TransferKind::Pending { timeout },
                        user_data: 0,
                    }
                }
                Action::Post { pending_id, partial, .. } => {
                    next_id += 1;
                    let target = 10_000 + (pending_id % next_id.max(1));
                    let amt = if partial { Some(1) } else { None };
                    CreateTransfer {
                        id: next_id,
                        debit_account_id: 0,
                        credit_account_id: 0,
                        amount: 0,
                        ledger: 0,
                        kind: TransferKind::PostPending { pending_id: target, amount: amt },
                        user_data: 0,
                    }
                }
                Action::Void { pending_id, .. } => {
                    next_id += 1;
                    let target = 10_000 + (pending_id % next_id.max(1));
                    CreateTransfer {
                        id: next_id,
                        debit_account_id: 0,
                        credit_account_id: 0,
                        amount: 0,
                        ledger: 0,
                        kind: TransferKind::VoidPending { pending_id: target },
                        user_data: 0,
                    }
                }
                Action::RetryLast => {
                    if let Some(prev) = &last_tx {
                        prev.clone()
                    } else {
                        continue;
                    }
                }
            };

            let cmd = LedgerCommand::CreateTransfers(vec![tx.clone()]);
            let out_a = ledger_a.apply_command(log_idx, ts, &cmd);
            let out_b = ledger_b.apply_command(log_idx, ts, &cmd);
            prop_assert_eq!(&out_a, &out_b);
            if matches!(act, Action::RetryLast) {
                if let LedgerCommandOutput::Transfers(v) = &out_a {
                    prop_assert_ne!(v[0], TransferResult::Applied);
                }
            }
            last_tx = Some(tx);

            ledger_a.verify_invariants().map_err(TestCaseError::fail)?;
            ledger_b.verify_invariants().map_err(TestCaseError::fail)?;
        }

        // Snapshot roundtrip determinism check.
        let snap_a = ledger_a.to_snapshot_bytes().unwrap();
        let snap_b = ledger_b.to_snapshot_bytes().unwrap();
        prop_assert_eq!(snap_a, snap_b);
    }
}
