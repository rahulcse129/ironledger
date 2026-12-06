//! Domain types for Ironledger's double-entry accounting state machine.
//!
//! All monetary amounts and balances use `u128` minor units (ADR-0003) with zero
//! floating-point types anywhere.

use serde::{Deserialize, Serialize};

/// Unique 128-bit account identifier.
pub type AccountId = u128;

/// Unique 128-bit transfer identifier (serves as the client idempotency key).
pub type TransferId = u128;

/// Currency or asset ledger code (e.g., ISO 4217 numeric code such as `840` for USD).
pub type LedgerCode = u32;

/// Bitflags controlling account balance invariants (LG-1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct AccountFlags(u32);

impl AccountFlags {
    /// No balance restrictions (e.g., an internal clearing or equity control account).
    pub const NONE: Self = Self(0);
    /// Enforces `debits_posted + debits_pending <= credits_posted` (customer liability / deposit account).
    pub const DEBITS_MUST_NOT_EXCEED_CREDITS: Self = Self(1 << 0);
    /// Enforces `credits_posted + credits_pending <= debits_posted` (asset / vault / receivable account).
    pub const CREDITS_MUST_NOT_EXCEED_DEBITS: Self = Self(1 << 1);

    /// Creates flags from raw bitmask.
    #[must_use]
    pub const fn from_bits(bits: u32) -> Self {
        Self(bits)
    }

    /// Returns the raw bitmask.
    #[must_use]
    pub const fn bits(self) -> u32 {
        self.0
    }

    /// Returns `true` if `flag` bits are all set.
    #[must_use]
    pub const fn contains(self, flag: Self) -> bool {
        (self.0 & flag.0) == flag.0
    }

    /// Combines two flag masks.
    #[must_use]
    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }
}

/// Stored double-entry account state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Account {
    /// Account identifier.
    pub id: AccountId,
    /// Currency/asset ledger code.
    pub ledger: LedgerCode,
    /// Balance constraint flags.
    pub flags: AccountFlags,
    /// Reserved outgoing pending debits.
    pub debits_pending: u128,
    /// Settled posted debits.
    pub debits_posted: u128,
    /// Reserved incoming pending credits.
    pub credits_pending: u128,
    /// Settled posted credits.
    pub credits_posted: u128,
    /// Leader-assigned creation timestamp.
    pub created_at: u64,
    /// Application-defined metadata / external reference.
    pub user_data: u128,
}

impl Account {
    /// Net credit balance (`credits_posted - debits_posted`), signed as `i128` if representable.
    #[must_use]
    pub fn net_credit_balance(&self) -> Option<i128> {
        let c = i128::try_from(self.credits_posted).ok()?;
        let d = i128::try_from(self.debits_posted).ok()?;
        c.checked_sub(d)
    }

    /// Available credit balance after subtracting pending debits
    /// (`credits_posted - debits_posted - debits_pending`), clamped at 0 if non-restricted.
    #[must_use]
    pub fn available_credit_balance(&self) -> u128 {
        self.credits_posted
            .saturating_sub(self.debits_posted.saturating_add(self.debits_pending))
    }
}

/// Read-only balance summary returned by account balance queries (LG-8).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountBalance {
    /// Account identifier.
    pub account_id: AccountId,
    /// Currency/asset ledger code.
    pub ledger: LedgerCode,
    /// Reserved pending debits.
    pub debits_pending: u128,
    /// Posted debits.
    pub debits_posted: u128,
    /// Reserved pending credits.
    pub credits_pending: u128,
    /// Posted credits.
    pub credits_posted: u128,
}

/// Lifecycle state of a transfer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TransferState {
    /// Single-phase immediate transfer (or posted two-phase transfer).
    Posted,
    /// Two-phase transfer currently reserving balances.
    Pending,
    /// Two-phase transfer explicitly voided (released).
    Voided,
    /// Two-phase transfer automatically expired by deterministic timestamp timeout.
    Expired,
}

/// Stored transfer record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Transfer {
    /// Unique transfer ID (idempotency key).
    pub id: TransferId,
    /// Account debited.
    pub debit_account_id: AccountId,
    /// Account credited.
    pub credit_account_id: AccountId,
    /// Original transfer amount (minor units).
    pub amount: u128,
    /// Actually posted amount (equals `amount` for single-phase, `<= amount` on partial post, `0` while pending/voided/expired).
    pub posted_amount: u128,
    /// Currency/asset ledger code.
    pub ledger: LedgerCode,
    /// Referenced pending transfer ID (for post/void operations).
    pub pending_id: Option<TransferId>,
    /// Current lifecycle state.
    pub state: TransferState,
    /// Deterministic expiration timestamp (0 = no timeout).
    pub expires_at: u64,
    /// Leader-assigned application timestamp.
    pub timestamp: u64,
    /// Application-defined metadata / external reference.
    pub user_data: u128,
}

/// Input specification to create an account.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateAccount {
    /// Unique account ID (must be non-zero).
    pub id: AccountId,
    /// Currency/asset ledger code (must be non-zero).
    pub ledger: LedgerCode,
    /// Balance constraint flags.
    pub flags: AccountFlags,
    /// Application-defined metadata.
    pub user_data: u128,
}

/// Two-phase / single-phase transfer mode (LG-2, LG-6).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TransferKind {
    /// Immediate atomic single-phase transfer.
    SinglePhase,
    /// Reserve funds in pending balances with optional relative timeout (`0` = no expiry).
    Pending {
        /// Relative timeout in the same units as leader timestamps (`0` = never expires).
        timeout: u64,
    },
    /// Commit a previously created pending transfer (optionally partial amount <= reserved).
    PostPending {
        /// ID of the pending transfer to commit.
        pending_id: TransferId,
        /// Optional amount to post (`None` posts the full reserved amount).
        amount: Option<u128>,
    },
    /// Release a previously created pending transfer without posting.
    VoidPending {
        /// ID of the pending transfer to void.
        pending_id: TransferId,
    },
}

/// Input specification to submit a transfer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateTransfer {
    /// Client-supplied unique transfer ID / idempotency key (must be non-zero).
    pub id: TransferId,
    /// Debit account ID (ignored for `PostPending`/`VoidPending` if `0`, or validated if non-zero).
    pub debit_account_id: AccountId,
    /// Credit account ID (ignored for `PostPending`/`VoidPending` if `0`, or validated if non-zero).
    pub credit_account_id: AccountId,
    /// Amount in minor units (`u128`).
    pub amount: u128,
    /// Currency/asset ledger code.
    pub ledger: LedgerCode,
    /// Transfer mode.
    pub kind: TransferKind,
    /// Application-defined metadata.
    pub user_data: u128,
}

/// Outcome for an individual account creation item in a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AccountResult {
    /// Account created successfully.
    Created,
    /// Idempotent retry matching an existing account; no mutation performed.
    IdempotentOk,
    /// Account ID `0` is invalid.
    InvalidId,
    /// Ledger code `0` is invalid.
    InvalidLedger,
    /// Mutually exclusive flags were both set.
    InvalidFlags,
    /// Account ID already exists with different ledger/flags.
    ExistsWithDifferentParams,
}

/// Outcome for an individual transfer item in a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TransferResult {
    /// Transfer applied successfully.
    Applied,
    /// Idempotent retry: original result was `Applied`; no double-apply.
    IdempotentApplied,
    /// Transfer ID `0` is invalid.
    InvalidId,
    /// Transfer amount must be > 0 for single-phase or pending transfers.
    InvalidAmount,
    /// Ledger code `0` is invalid.
    InvalidLedger,
    /// Debit and credit accounts cannot be identical.
    SameAccount,
    /// Referenced debit account does not exist.
    DebitAccountNotFound,
    /// Referenced credit account does not exist.
    CreditAccountNotFound,
    /// Debit and credit accounts have mismatched ledger codes (or mismatch transfer ledger).
    LedgerMismatch,
    /// Debit account violated `DEBITS_MUST_NOT_EXCEED_CREDITS` (insufficient funds).
    InsufficientFunds,
    /// Credit account violated `CREDITS_MUST_NOT_EXCEED_DEBITS` (credit limit exceeded).
    ExceedsCreditsLimit,
    /// Arithmetic overflow on `u128` debit/credit accumulator.
    Overflow,
    /// Referenced pending transfer does not exist.
    PendingNotFound,
    /// Referenced pending transfer is not in `Pending` state (already posted, voided, or expired).
    PendingNotPending,
    /// `PostPending` amount exceeds the reserved pending amount.
    ExceedsPendingAmount,
    /// `PostPending` / `VoidPending` account or ledger did not match the pending transfer.
    PendingMismatch,
    /// Duplicate transfer ID submitted with different parameters than the original request.
    ExistsWithDifferentParams,
}

/// Deterministic command committed through the Raft log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LedgerCommand {
    /// Batch of account creations (LG-1, LG-7).
    CreateAccounts(Vec<CreateAccount>),
    /// Batch of transfers (LG-2, LG-6, LG-7).
    CreateTransfers(Vec<CreateTransfer>),
}

/// Result returned to the caller when a [`LedgerCommand`] commits and applies.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LedgerCommandOutput {
    /// Per-item results aligned by index with `CreateAccounts`.
    Accounts(Vec<AccountResult>),
    /// Per-item results aligned by index with `CreateTransfers`.
    Transfers(Vec<TransferResult>),
}
