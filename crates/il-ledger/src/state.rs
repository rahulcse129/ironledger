//! Deterministic double-entry ledger state machine (LG-1 .. LG-9).

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::types::{
    Account, AccountBalance, AccountFlags, AccountId, AccountResult, CreateAccount, CreateTransfer,
    LedgerCode, LedgerCommand, LedgerCommandOutput, Transfer, TransferId, TransferKind,
    TransferResult, TransferState,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct StoredAccountOutcome {
    spec: CreateAccount,
    result: AccountResult,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct StoredTransferOutcome {
    spec: CreateTransfer,
    result: TransferResult,
}

/// Deterministic, in-memory double-entry ledger state machine.
///
/// Reads no wall clock or OS randomness; all timestamps come from the
/// leader-assigned `timestamp` in the Raft log entry (LG-9).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerState {
    accounts: BTreeMap<AccountId, Account>,
    transfers: BTreeMap<TransferId, Transfer>,
    /// Per-account transfer index ordered by `(timestamp, transfer_id)` for fast paginated history (LG-8).
    account_transfers: BTreeMap<AccountId, BTreeSet<(u64, TransferId)>>,
    /// Active expiring pending transfers ordered by `(expires_at, transfer_id)`.
    pending_expirations: BTreeSet<(u64, TransferId)>,
    /// Idempotency cache for account creation results (LG-5).
    account_outcomes: BTreeMap<AccountId, StoredAccountOutcome>,
    /// Idempotency cache for transfer results (LG-5).
    transfer_outcomes: BTreeMap<TransferId, StoredTransferOutcome>,
    /// Last Raft log index applied to this state machine.
    last_applied_index: u64,
    /// Last deterministic timestamp observed.
    last_timestamp: u64,
}

impl LedgerState {
    /// Creates a new empty ledger state machine.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Last Raft log index applied to this state machine.
    #[must_use]
    pub fn last_applied_index(&self) -> u64 {
        self.last_applied_index
    }

    /// Applies one committed [`LedgerCommand`] at `(log_index, timestamp)` deterministically.
    pub fn apply_command(
        &mut self,
        log_index: u64,
        timestamp: u64,
        cmd: &LedgerCommand,
    ) -> LedgerCommandOutput {
        // Ensure monotonic deterministic time progression.
        let effective_ts = timestamp.max(self.last_timestamp);
        self.last_timestamp = effective_ts;
        self.last_applied_index = log_index;

        // Expire any due two-phase pending transfers prior to applying the batch.
        self.expire_pending_until(effective_ts);

        match cmd {
            LedgerCommand::CreateAccounts(reqs) => {
                let results = reqs
                    .iter()
                    .map(|req| self.apply_create_account(effective_ts, req))
                    .collect();
                LedgerCommandOutput::Accounts(results)
            }
            LedgerCommand::CreateTransfers(reqs) => {
                let results = reqs
                    .iter()
                    .map(|req| self.apply_create_transfer(effective_ts, req))
                    .collect();
                LedgerCommandOutput::Transfers(results)
            }
        }
    }

    /// Expires all pending transfers whose `expires_at <= timestamp`, releasing
    /// their reserved pending debits and credits deterministically.
    pub fn expire_pending_until(&mut self, timestamp: u64) {
        let mut due = Vec::new();
        for &(exp_ts, tid) in &self.pending_expirations {
            if exp_ts <= timestamp {
                due.push((exp_ts, tid));
            } else {
                break;
            }
        }

        for (exp_ts, tid) in due {
            self.pending_expirations.remove(&(exp_ts, tid));
            let Some(transfer) = self.transfers.get_mut(&tid) else {
                continue;
            };
            if transfer.state != TransferState::Pending {
                continue;
            }
            let amount = transfer.amount;
            let debit_id = transfer.debit_account_id;
            let credit_id = transfer.credit_account_id;
            transfer.state = TransferState::Expired;

            if let Some(d_acct) = self.accounts.get_mut(&debit_id) {
                d_acct.debits_pending = d_acct
                    .debits_pending
                    .checked_sub(amount)
                    .expect("debits_pending underflow on expiry");
            }
            if let Some(c_acct) = self.accounts.get_mut(&credit_id) {
                c_acct.credits_pending = c_acct
                    .credits_pending
                    .checked_sub(amount)
                    .expect("credits_pending underflow on expiry");
            }
        }
    }

    fn apply_create_account(&mut self, timestamp: u64, req: &CreateAccount) -> AccountResult {
        if req.id == 0 {
            return AccountResult::InvalidId;
        }
        if let Some(prev) = self.account_outcomes.get(&req.id) {
            if &prev.spec == req {
                return if prev.result == AccountResult::Created {
                    AccountResult::IdempotentOk
                } else {
                    prev.result
                };
            }
            return AccountResult::ExistsWithDifferentParams;
        }

        let result = if req.ledger == 0 {
            AccountResult::InvalidLedger
        } else if req
            .flags
            .contains(AccountFlags::DEBITS_MUST_NOT_EXCEED_CREDITS)
            && req
                .flags
                .contains(AccountFlags::CREDITS_MUST_NOT_EXCEED_DEBITS)
        {
            AccountResult::InvalidFlags
        } else {
            self.accounts.insert(
                req.id,
                Account {
                    id: req.id,
                    ledger: req.ledger,
                    flags: req.flags,
                    debits_pending: 0,
                    debits_posted: 0,
                    credits_pending: 0,
                    credits_posted: 0,
                    created_at: timestamp,
                    user_data: req.user_data,
                },
            );
            AccountResult::Created
        };

        self.account_outcomes.insert(
            req.id,
            StoredAccountOutcome {
                spec: req.clone(),
                result,
            },
        );
        result
    }

    fn apply_create_transfer(&mut self, timestamp: u64, req: &CreateTransfer) -> TransferResult {
        if req.id == 0 {
            return TransferResult::InvalidId;
        }
        if let Some(prev) = self.transfer_outcomes.get(&req.id) {
            if &prev.spec == req {
                return if prev.result == TransferResult::Applied {
                    TransferResult::IdempotentApplied
                } else {
                    prev.result
                };
            }
            return TransferResult::ExistsWithDifferentParams;
        }

        let result = match req.kind {
            TransferKind::SinglePhase => self.execute_single_phase(timestamp, req),
            TransferKind::Pending { timeout } => self.execute_pending(timestamp, req, timeout),
            TransferKind::PostPending { pending_id, amount } => {
                self.execute_post_pending(timestamp, req, pending_id, amount)
            }
            TransferKind::VoidPending { pending_id } => {
                self.execute_void_pending(timestamp, req, pending_id)
            }
        };

        self.transfer_outcomes.insert(
            req.id,
            StoredTransferOutcome {
                spec: req.clone(),
                result,
            },
        );
        result
    }

    fn validate_transfer_accounts(
        &self,
        req: &CreateTransfer,
    ) -> Result<(&Account, &Account), TransferResult> {
        if req.amount == 0 {
            return Err(TransferResult::InvalidAmount);
        }
        if req.ledger == 0 {
            return Err(TransferResult::InvalidLedger);
        }
        if req.debit_account_id == req.credit_account_id {
            return Err(TransferResult::SameAccount);
        }
        let Some(debit_acct) = self.accounts.get(&req.debit_account_id) else {
            return Err(TransferResult::DebitAccountNotFound);
        };
        let Some(credit_acct) = self.accounts.get(&req.credit_account_id) else {
            return Err(TransferResult::CreditAccountNotFound);
        };
        if debit_acct.ledger != req.ledger || credit_acct.ledger != req.ledger {
            return Err(TransferResult::LedgerMismatch);
        }
        Ok((debit_acct, credit_acct))
    }

    fn execute_single_phase(&mut self, timestamp: u64, req: &CreateTransfer) -> TransferResult {
        let (debit_acct, credit_acct) = match self.validate_transfer_accounts(req) {
            Ok(pair) => pair,
            Err(err) => return err,
        };

        let Some(new_debit_posted) = debit_acct.debits_posted.checked_add(req.amount) else {
            return TransferResult::Overflow;
        };
        let Some(new_debit_total) = new_debit_posted.checked_add(debit_acct.debits_pending) else {
            return TransferResult::Overflow;
        };
        if debit_acct
            .flags
            .contains(AccountFlags::DEBITS_MUST_NOT_EXCEED_CREDITS)
            && new_debit_total > debit_acct.credits_posted
        {
            return TransferResult::InsufficientFunds;
        }

        let Some(new_credit_posted) = credit_acct.credits_posted.checked_add(req.amount) else {
            return TransferResult::Overflow;
        };
        let Some(new_credit_total) = new_credit_posted.checked_add(credit_acct.credits_pending)
        else {
            return TransferResult::Overflow;
        };
        if credit_acct
            .flags
            .contains(AccountFlags::CREDITS_MUST_NOT_EXCEED_DEBITS)
            && new_credit_total > credit_acct.debits_posted
        {
            return TransferResult::ExceedsCreditsLimit;
        }

        // All checks passed; commit atomically.
        self.accounts
            .get_mut(&req.debit_account_id)
            .expect("debit account checked")
            .debits_posted = new_debit_posted;
        self.accounts
            .get_mut(&req.credit_account_id)
            .expect("credit account checked")
            .credits_posted = new_credit_posted;

        self.record_transfer(Transfer {
            id: req.id,
            debit_account_id: req.debit_account_id,
            credit_account_id: req.credit_account_id,
            amount: req.amount,
            posted_amount: req.amount,
            ledger: req.ledger,
            pending_id: None,
            state: TransferState::Posted,
            expires_at: 0,
            timestamp,
            user_data: req.user_data,
        });
        TransferResult::Applied
    }

    fn execute_pending(
        &mut self,
        timestamp: u64,
        req: &CreateTransfer,
        timeout: u64,
    ) -> TransferResult {
        let (debit_acct, credit_acct) = match self.validate_transfer_accounts(req) {
            Ok(pair) => pair,
            Err(err) => return err,
        };

        let Some(new_debit_pending) = debit_acct.debits_pending.checked_add(req.amount) else {
            return TransferResult::Overflow;
        };
        let Some(new_debit_total) = debit_acct.debits_posted.checked_add(new_debit_pending) else {
            return TransferResult::Overflow;
        };
        if debit_acct
            .flags
            .contains(AccountFlags::DEBITS_MUST_NOT_EXCEED_CREDITS)
            && new_debit_total > debit_acct.credits_posted
        {
            return TransferResult::InsufficientFunds;
        }

        let Some(new_credit_pending) = credit_acct.credits_pending.checked_add(req.amount) else {
            return TransferResult::Overflow;
        };
        let Some(new_credit_total) = credit_acct.credits_posted.checked_add(new_credit_pending)
        else {
            return TransferResult::Overflow;
        };
        if credit_acct
            .flags
            .contains(AccountFlags::CREDITS_MUST_NOT_EXCEED_DEBITS)
            && new_credit_total > credit_acct.debits_posted
        {
            return TransferResult::ExceedsCreditsLimit;
        }

        let expires_at = if timeout > 0 {
            timestamp.saturating_add(timeout)
        } else {
            0
        };

        self.accounts
            .get_mut(&req.debit_account_id)
            .expect("debit account checked")
            .debits_pending = new_debit_pending;
        self.accounts
            .get_mut(&req.credit_account_id)
            .expect("credit account checked")
            .credits_pending = new_credit_pending;

        if expires_at > 0 {
            self.pending_expirations.insert((expires_at, req.id));
        }

        self.record_transfer(Transfer {
            id: req.id,
            debit_account_id: req.debit_account_id,
            credit_account_id: req.credit_account_id,
            amount: req.amount,
            posted_amount: 0,
            ledger: req.ledger,
            pending_id: None,
            state: TransferState::Pending,
            expires_at,
            timestamp,
            user_data: req.user_data,
        });
        TransferResult::Applied
    }

    fn execute_post_pending(
        &mut self,
        timestamp: u64,
        req: &CreateTransfer,
        pending_id: TransferId,
        post_amount_opt: Option<u128>,
    ) -> TransferResult {
        let Some(pending) = self.transfers.get(&pending_id).cloned() else {
            return TransferResult::PendingNotFound;
        };
        if pending.state != TransferState::Pending {
            return TransferResult::PendingNotPending;
        }
        if !matches_pending_parties(req, &pending) {
            return TransferResult::PendingMismatch;
        }

        let post_amount = post_amount_opt.unwrap_or(if req.amount > 0 {
            req.amount
        } else {
            pending.amount
        });
        if post_amount == 0 {
            return TransferResult::InvalidAmount;
        }
        if post_amount > pending.amount {
            return TransferResult::ExceedsPendingAmount;
        }

        let d_acct = self
            .accounts
            .get(&pending.debit_account_id)
            .expect("pending debit account exists");
        let c_acct = self
            .accounts
            .get(&pending.credit_account_id)
            .expect("pending credit account exists");

        let Some(updated_debit_posted) = d_acct.debits_posted.checked_add(post_amount) else {
            return TransferResult::Overflow;
        };
        let Some(updated_credit_posted) = c_acct.credits_posted.checked_add(post_amount) else {
            return TransferResult::Overflow;
        };

        // Release the full reserved pending amount, post `post_amount`.
        let d_mut = self
            .accounts
            .get_mut(&pending.debit_account_id)
            .expect("debit account exists");
        d_mut.debits_pending = d_mut
            .debits_pending
            .checked_sub(pending.amount)
            .expect("pending debit underflow");
        d_mut.debits_posted = updated_debit_posted;

        let c_mut = self
            .accounts
            .get_mut(&pending.credit_account_id)
            .expect("credit account exists");
        c_mut.credits_pending = c_mut
            .credits_pending
            .checked_sub(pending.amount)
            .expect("pending credit underflow");
        c_mut.credits_posted = updated_credit_posted;

        if pending.expires_at > 0 {
            self.pending_expirations
                .remove(&(pending.expires_at, pending_id));
        }

        let p_mut = self.transfers.get_mut(&pending_id).expect("pending exists");
        p_mut.state = TransferState::Posted;
        p_mut.posted_amount = post_amount;

        self.record_transfer(Transfer {
            id: req.id,
            debit_account_id: pending.debit_account_id,
            credit_account_id: pending.credit_account_id,
            amount: post_amount,
            posted_amount: post_amount,
            ledger: pending.ledger,
            pending_id: Some(pending_id),
            state: TransferState::Posted,
            expires_at: 0,
            timestamp,
            user_data: req.user_data,
        });
        TransferResult::Applied
    }

    fn execute_void_pending(
        &mut self,
        timestamp: u64,
        req: &CreateTransfer,
        pending_id: TransferId,
    ) -> TransferResult {
        let Some(pending) = self.transfers.get(&pending_id).cloned() else {
            return TransferResult::PendingNotFound;
        };
        if pending.state != TransferState::Pending {
            return TransferResult::PendingNotPending;
        }
        if !matches_pending_parties(req, &pending) {
            return TransferResult::PendingMismatch;
        }

        let d_mut = self
            .accounts
            .get_mut(&pending.debit_account_id)
            .expect("debit account exists");
        d_mut.debits_pending = d_mut
            .debits_pending
            .checked_sub(pending.amount)
            .expect("pending debit underflow");

        let c_mut = self
            .accounts
            .get_mut(&pending.credit_account_id)
            .expect("credit account exists");
        c_mut.credits_pending = c_mut
            .credits_pending
            .checked_sub(pending.amount)
            .expect("pending credit underflow");

        if pending.expires_at > 0 {
            self.pending_expirations
                .remove(&(pending.expires_at, pending_id));
        }

        self.transfers
            .get_mut(&pending_id)
            .expect("pending exists")
            .state = TransferState::Voided;

        self.record_transfer(Transfer {
            id: req.id,
            debit_account_id: pending.debit_account_id,
            credit_account_id: pending.credit_account_id,
            amount: pending.amount,
            posted_amount: 0,
            ledger: pending.ledger,
            pending_id: Some(pending_id),
            state: TransferState::Voided,
            expires_at: 0,
            timestamp,
            user_data: req.user_data,
        });
        TransferResult::Applied
    }

    fn record_transfer(&mut self, transfer: Transfer) {
        self.account_transfers
            .entry(transfer.debit_account_id)
            .or_default()
            .insert((transfer.timestamp, transfer.id));
        self.account_transfers
            .entry(transfer.credit_account_id)
            .or_default()
            .insert((transfer.timestamp, transfer.id));
        self.transfers.insert(transfer.id, transfer);
    }

    // ---- Queries (LG-8) ----

    /// Looks up an account by ID.
    #[must_use]
    pub fn lookup_account(&self, id: AccountId) -> Option<&Account> {
        self.accounts.get(&id)
    }

    /// Looks up a transfer by ID.
    #[must_use]
    pub fn lookup_transfer(&self, id: TransferId) -> Option<&Transfer> {
        self.transfers.get(&id)
    }

    /// Returns the balance summary for `id`, if the account exists.
    #[must_use]
    pub fn account_balance(&self, id: AccountId) -> Option<AccountBalance> {
        self.accounts.get(&id).map(|a| AccountBalance {
            account_id: a.id,
            ledger: a.ledger,
            debits_pending: a.debits_pending,
            debits_posted: a.debits_posted,
            credits_pending: a.credits_pending,
            credits_posted: a.credits_posted,
        })
    }

    /// Returns paginated transfer history for `account_id` ordered by `(timestamp, transfer_id)`
    /// strictly after `cursor` (exclusive), capped at `limit` items.
    #[must_use]
    pub fn get_account_transfers(
        &self,
        account_id: AccountId,
        cursor: Option<(u64, TransferId)>,
        limit: usize,
    ) -> Vec<&Transfer> {
        let Some(index_set) = self.account_transfers.get(&account_id) else {
            return Vec::new();
        };
        let iter: Box<dyn Iterator<Item = &(u64, TransferId)>> = match cursor {
            Some(c) => Box::new(
                index_set.range((std::ops::Bound::Excluded(c), std::ops::Bound::Unbounded)),
            ),
            None => Box::new(index_set.iter()),
        };
        iter.take(limit)
            .filter_map(|(_, tid)| self.transfers.get(tid))
            .collect()
    }

    /// Total number of accounts in the ledger.
    #[must_use]
    pub fn account_count(&self) -> usize {
        self.accounts.len()
    }

    /// Total number of transfers in the ledger.
    #[must_use]
    pub fn transfer_count(&self) -> usize {
        self.transfers.len()
    }

    /// Encodes a deterministic binary snapshot of the full ledger state.
    pub fn to_snapshot_bytes(&self) -> Result<Vec<u8>, bincode::Error> {
        bincode::serialize(self)
    }

    /// Restores ledger state from a deterministic binary snapshot.
    pub fn from_snapshot_bytes(bytes: &[u8]) -> Result<Self, bincode::Error> {
        bincode::deserialize(bytes)
    }

    /// Verifies all double-entry accounting invariants (LG-4):
    /// 1. For every currency ledger: `sum(debits_posted) == sum(credits_posted)`.
    /// 2. For every currency ledger: `sum(debits_pending) == sum(credits_pending)`.
    /// 3. Every account satisfies its balance-limit flags.
    pub fn verify_invariants(&self) -> Result<(), String> {
        let mut totals: BTreeMap<LedgerCode, (u128, u128, u128, u128)> = BTreeMap::new();

        for acct in self.accounts.values() {
            if acct
                .flags
                .contains(AccountFlags::DEBITS_MUST_NOT_EXCEED_CREDITS)
            {
                let total_debits = acct
                    .debits_posted
                    .checked_add(acct.debits_pending)
                    .ok_or_else(|| format!("account {} debits overflow", acct.id))?;
                if total_debits > acct.credits_posted {
                    return Err(format!(
                        "account {} violated DEBITS_MUST_NOT_EXCEED_CREDITS: debits {} > credits {}",
                        acct.id, total_debits, acct.credits_posted
                    ));
                }
            }
            if acct
                .flags
                .contains(AccountFlags::CREDITS_MUST_NOT_EXCEED_DEBITS)
            {
                let total_credits = acct
                    .credits_posted
                    .checked_add(acct.credits_pending)
                    .ok_or_else(|| format!("account {} credits overflow", acct.id))?;
                if total_credits > acct.debits_posted {
                    return Err(format!(
                        "account {} violated CREDITS_MUST_NOT_EXCEED_DEBITS: credits {} > debits {}",
                        acct.id, total_credits, acct.debits_posted
                    ));
                }
            }

            let entry = totals.entry(acct.ledger).or_insert((0, 0, 0, 0));
            entry.0 = entry
                .0
                .checked_add(acct.debits_posted)
                .ok_or("ledger debits_posted overflow")?;
            entry.1 = entry
                .1
                .checked_add(acct.credits_posted)
                .ok_or("ledger credits_posted overflow")?;
            entry.2 = entry
                .2
                .checked_add(acct.debits_pending)
                .ok_or("ledger debits_pending overflow")?;
            entry.3 = entry
                .3
                .checked_add(acct.credits_pending)
                .ok_or("ledger credits_pending overflow")?;
        }

        for (ledger, (dp, cp, dpend, cpend)) in totals {
            if dp != cp {
                return Err(format!(
                    "ledger {ledger} conservation violation: debits_posted ({dp}) != credits_posted ({cp})"
                ));
            }
            if dpend != cpend {
                return Err(format!(
                    "ledger {ledger} pending conservation violation: debits_pending ({dpend}) != credits_pending ({cpend})"
                ));
            }
        }
        Ok(())
    }
}

fn matches_pending_parties(req: &CreateTransfer, pending: &Transfer) -> bool {
    if req.debit_account_id != 0 && req.debit_account_id != pending.debit_account_id {
        return false;
    }
    if req.credit_account_id != 0 && req.credit_account_id != pending.credit_account_id {
        return false;
    }
    if req.ledger != 0 && req.ledger != pending.ledger {
        return false;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    fn setup_funded_ledger() -> LedgerState {
        let mut ledger = LedgerState::new();
        // Account 1: bank treasury / clearing (unrestricted so it can fund customer accounts).
        // Account 2: Alice deposit (debits_must_not_exceed_credits).
        // Account 3: Bob deposit (debits_must_not_exceed_credits).
        let out = ledger.apply_command(
            1,
            100,
            &LedgerCommand::CreateAccounts(vec![
                CreateAccount {
                    id: 1,
                    ledger: 840,
                    flags: AccountFlags::NONE,
                    user_data: 0,
                },
                CreateAccount {
                    id: 2,
                    ledger: 840,
                    flags: AccountFlags::DEBITS_MUST_NOT_EXCEED_CREDITS,
                    user_data: 0,
                },
                CreateAccount {
                    id: 3,
                    ledger: 840,
                    flags: AccountFlags::DEBITS_MUST_NOT_EXCEED_CREDITS,
                    user_data: 0,
                },
            ]),
        );
        assert_eq!(
            out,
            LedgerCommandOutput::Accounts(vec![AccountResult::Created; 3])
        );

        let fund = ledger.apply_command(
            2,
            101,
            &LedgerCommand::CreateTransfers(vec![CreateTransfer {
                id: 1000,
                debit_account_id: 1,
                credit_account_id: 2,
                amount: 500,
                ledger: 840,
                kind: TransferKind::SinglePhase,
                user_data: 0,
            }]),
        );
        assert_eq!(
            fund,
            LedgerCommandOutput::Transfers(vec![TransferResult::Applied])
        );
        ledger.verify_invariants().unwrap();
        ledger
    }

    #[test]
    fn idempotency_prevents_double_apply() {
        let mut ledger = setup_funded_ledger();
        let tx = CreateTransfer {
            id: 2001,
            debit_account_id: 2,
            credit_account_id: 3,
            amount: 300,
            ledger: 840,
            kind: TransferKind::SinglePhase,
            user_data: 1,
        };
        let first = ledger.apply_command(3, 102, &LedgerCommand::CreateTransfers(vec![tx.clone()]));
        let second = ledger.apply_command(4, 103, &LedgerCommand::CreateTransfers(vec![tx]));
        assert_eq!(
            first,
            LedgerCommandOutput::Transfers(vec![TransferResult::Applied])
        );
        assert_eq!(
            second,
            LedgerCommandOutput::Transfers(vec![TransferResult::IdempotentApplied])
        );
        assert_eq!(ledger.account_balance(2).unwrap().debits_posted, 300);
        assert_eq!(ledger.account_balance(3).unwrap().credits_posted, 300);
        ledger.verify_invariants().unwrap();
    }

    #[test]
    fn two_phase_pending_post_void_and_expiry() {
        let mut ledger = setup_funded_ledger();

        // Reserve 400 with timeout 50 (expires at ts=160).
        let out = ledger.apply_command(
            3,
            110,
            &LedgerCommand::CreateTransfers(vec![CreateTransfer {
                id: 3001,
                debit_account_id: 2,
                credit_account_id: 3,
                amount: 400,
                ledger: 840,
                kind: TransferKind::Pending { timeout: 50 },
                user_data: 0,
            }]),
        );
        assert_eq!(
            out,
            LedgerCommandOutput::Transfers(vec![TransferResult::Applied])
        );

        // Attempting to spend 150 while 400 is pending out of 500 fails!
        let over = ledger.apply_command(
            4,
            120,
            &LedgerCommand::CreateTransfers(vec![CreateTransfer {
                id: 3002,
                debit_account_id: 2,
                credit_account_id: 3,
                amount: 150,
                ledger: 840,
                kind: TransferKind::SinglePhase,
                user_data: 0,
            }]),
        );
        assert_eq!(
            over,
            LedgerCommandOutput::Transfers(vec![TransferResult::InsufficientFunds])
        );

        // Partial post 250 releases remaining 150!
        let post = ledger.apply_command(
            5,
            130,
            &LedgerCommand::CreateTransfers(vec![CreateTransfer {
                id: 3003,
                debit_account_id: 0,
                credit_account_id: 0,
                amount: 0,
                ledger: 0,
                kind: TransferKind::PostPending {
                    pending_id: 3001,
                    amount: Some(250),
                },
                user_data: 0,
            }]),
        );
        assert_eq!(
            post,
            LedgerCommandOutput::Transfers(vec![TransferResult::Applied])
        );
        let b2 = ledger.account_balance(2).unwrap();
        assert_eq!(b2.debits_pending, 0);
        assert_eq!(b2.debits_posted, 250);

        // Reserve 200 with timeout 10 at ts=140 -> expires at ts=150.
        let p2 = ledger.apply_command(
            6,
            140,
            &LedgerCommand::CreateTransfers(vec![CreateTransfer {
                id: 3004,
                debit_account_id: 2,
                credit_account_id: 3,
                amount: 200,
                ledger: 840,
                kind: TransferKind::Pending { timeout: 10 },
                user_data: 0,
            }]),
        );
        assert_eq!(
            p2,
            LedgerCommandOutput::Transfers(vec![TransferResult::Applied])
        );

        // At ts=150, posting 3004 sees it expired deterministically.
        let post_expired = ledger.apply_command(
            7,
            150,
            &LedgerCommand::CreateTransfers(vec![CreateTransfer {
                id: 3005,
                debit_account_id: 0,
                credit_account_id: 0,
                amount: 0,
                ledger: 0,
                kind: TransferKind::PostPending {
                    pending_id: 3004,
                    amount: None,
                },
                user_data: 0,
            }]),
        );
        assert_eq!(
            post_expired,
            LedgerCommandOutput::Transfers(vec![TransferResult::PendingNotPending])
        );
        assert_eq!(ledger.account_balance(2).unwrap().debits_pending, 0);
        ledger.verify_invariants().unwrap();
    }
}
