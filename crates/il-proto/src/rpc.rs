//! Protobuf message types (`prost`) and `tonic` gRPC service/client definitions
//! matching `proto/ironledger.proto` (NW-1, NW-2).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use il_ledger::{
    Account, AccountFlags, AccountResult, CreateAccount, CreateTransfer, Transfer, TransferKind,
    TransferResult, TransferState,
};
use prost::Message;
use tonic::codec::ProstCodec;
use tonic::codegen::http;
use tonic::server::UnaryService;
use tonic::{Request, Response, Status};

/// Metadata key carrying a leader redirect hint on `FAILED_PRECONDITION` / `UNAVAILABLE` responses (NW-2).
pub const LEADER_HINT_ADDR_HEADER: &str = "x-ironledger-leader-addr";
/// Metadata key carrying the known leader node ID.
pub const LEADER_HINT_ID_HEADER: &str = "x-ironledger-leader-id";

/// 128-bit unsigned integer matching `ironledger.v1.Uint128`.
#[derive(Clone, Copy, PartialEq, Eq, Message)]
pub struct Uint128 {
    /// Lower 64 bits.
    #[prost(uint64, tag = "1")]
    pub lo: u64,
    /// Upper 64 bits.
    #[prost(uint64, tag = "2")]
    pub hi: u64,
}

impl From<u128> for Uint128 {
    fn from(v: u128) -> Self {
        Self {
            lo: v as u64,
            hi: (v >> 64) as u64,
        }
    }
}

impl From<Uint128> for u128 {
    fn from(v: Uint128) -> Self {
        (Self::from(v.hi) << 64) | Self::from(v.lo)
    }
}

/// Account creation item in `CreateAccountsRequest`.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct CreateAccountInput {
    /// Account ID.
    #[prost(message, optional, tag = "1")]
    pub id: Option<Uint128>,
    /// Ledger/currency code.
    #[prost(uint32, tag = "2")]
    pub ledger: u32,
    /// Balance constraint bitflags.
    #[prost(uint32, tag = "3")]
    pub flags: u32,
    /// Application metadata.
    #[prost(message, optional, tag = "4")]
    pub user_data: Option<Uint128>,
}

impl From<&CreateAccount> for CreateAccountInput {
    fn from(a: &CreateAccount) -> Self {
        Self {
            id: Some(a.id.into()),
            ledger: a.ledger,
            flags: a.flags.bits(),
            user_data: Some(a.user_data.into()),
        }
    }
}

impl From<CreateAccountInput> for CreateAccount {
    fn from(a: CreateAccountInput) -> Self {
        Self {
            id: a.id.map_or(0, Into::into),
            ledger: a.ledger,
            flags: AccountFlags::from_bits(a.flags),
            user_data: a.user_data.map_or(0, Into::into),
        }
    }
}

/// `CreateAccounts` gRPC request.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct CreateAccountsRequest {
    /// Accounts to create.
    #[prost(message, repeated, tag = "1")]
    pub accounts: Vec<CreateAccountInput>,
}

/// `CreateAccounts` gRPC response.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct CreateAccountsResponse {
    /// Per-account encoded [`AccountResult`] status codes.
    #[prost(uint32, repeated, tag = "1")]
    pub results: Vec<u32>,
}

/// Transfer item in `CreateTransfersRequest`.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct CreateTransferInput {
    /// Transfer ID / idempotency key.
    #[prost(message, optional, tag = "1")]
    pub id: Option<Uint128>,
    /// Debit account ID.
    #[prost(message, optional, tag = "2")]
    pub debit_account_id: Option<Uint128>,
    /// Credit account ID.
    #[prost(message, optional, tag = "3")]
    pub credit_account_id: Option<Uint128>,
    /// Transfer amount in minor units.
    #[prost(message, optional, tag = "4")]
    pub amount: Option<Uint128>,
    /// Currency/ledger code.
    #[prost(uint32, tag = "5")]
    pub ledger: u32,
    /// `0=SinglePhase`, `1=Pending`, `2=PostPending`, `3=VoidPending`.
    #[prost(int32, tag = "6")]
    pub kind: i32,
    /// Relative timeout for `Pending` transfers (`0` = no expiry).
    #[prost(uint64, tag = "7")]
    pub timeout: u64,
    /// Referenced pending transfer ID for `PostPending` / `VoidPending`.
    #[prost(message, optional, tag = "8")]
    pub pending_id: Option<Uint128>,
    /// Whether `post_amount` is set for partial `PostPending`.
    #[prost(bool, tag = "9")]
    pub has_post_amount: bool,
    /// Partial post amount.
    #[prost(message, optional, tag = "10")]
    pub post_amount: Option<Uint128>,
    /// Application metadata.
    #[prost(message, optional, tag = "11")]
    pub user_data: Option<Uint128>,
}

impl From<&CreateTransfer> for CreateTransferInput {
    fn from(t: &CreateTransfer) -> Self {
        let (kind, timeout, pending_id, has_post_amount, post_amount) = match t.kind {
            TransferKind::SinglePhase => (0, 0, None, false, None),
            TransferKind::Pending { timeout } => (1, timeout, None, false, None),
            TransferKind::PostPending { pending_id, amount } => (
                2,
                0,
                Some(pending_id.into()),
                amount.is_some(),
                amount.map(Into::into),
            ),
            TransferKind::VoidPending { pending_id } => {
                (3, 0, Some(pending_id.into()), false, None)
            }
        };
        Self {
            id: Some(t.id.into()),
            debit_account_id: Some(t.debit_account_id.into()),
            credit_account_id: Some(t.credit_account_id.into()),
            amount: Some(t.amount.into()),
            ledger: t.ledger,
            kind,
            timeout,
            pending_id,
            has_post_amount,
            post_amount,
            user_data: Some(t.user_data.into()),
        }
    }
}

impl TryFrom<CreateTransferInput> for CreateTransfer {
    type Error = Status;

    fn try_from(t: CreateTransferInput) -> Result<Self, Self::Error> {
        let kind = match t.kind {
            0 => TransferKind::SinglePhase,
            1 => TransferKind::Pending { timeout: t.timeout },
            2 => TransferKind::PostPending {
                pending_id: t.pending_id.map_or(0, Into::into),
                amount: if t.has_post_amount {
                    Some(t.post_amount.map_or(0, Into::into))
                } else {
                    None
                },
            },
            3 => TransferKind::VoidPending {
                pending_id: t.pending_id.map_or(0, Into::into),
            },
            other => {
                return Err(Status::invalid_argument(format!(
                    "unknown TransferKindProto {other}"
                )))
            }
        };
        Ok(Self {
            id: t.id.map_or(0, Into::into),
            debit_account_id: t.debit_account_id.map_or(0, Into::into),
            credit_account_id: t.credit_account_id.map_or(0, Into::into),
            amount: t.amount.map_or(0, Into::into),
            ledger: t.ledger,
            kind,
            user_data: t.user_data.map_or(0, Into::into),
        })
    }
}

/// `CreateTransfers` gRPC request.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct CreateTransfersRequest {
    /// Transfers to execute in batch order.
    #[prost(message, repeated, tag = "1")]
    pub transfers: Vec<CreateTransferInput>,
}

/// `CreateTransfers` gRPC response.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct CreateTransfersResponse {
    /// Per-transfer encoded [`TransferResult`] status codes.
    #[prost(uint32, repeated, tag = "1")]
    pub results: Vec<u32>,
}

/// Protobuf representation of [`Account`].
#[derive(Clone, PartialEq, Eq, Message)]
pub struct AccountProto {
    /// Account ID.
    #[prost(message, optional, tag = "1")]
    pub id: Option<Uint128>,
    /// Ledger code.
    #[prost(uint32, tag = "2")]
    pub ledger: u32,
    /// Account flags.
    #[prost(uint32, tag = "3")]
    pub flags: u32,
    /// Pending debits.
    #[prost(message, optional, tag = "4")]
    pub debits_pending: Option<Uint128>,
    /// Posted debits.
    #[prost(message, optional, tag = "5")]
    pub debits_posted: Option<Uint128>,
    /// Pending credits.
    #[prost(message, optional, tag = "6")]
    pub credits_pending: Option<Uint128>,
    /// Posted credits.
    #[prost(message, optional, tag = "7")]
    pub credits_posted: Option<Uint128>,
    /// Creation timestamp.
    #[prost(uint64, tag = "8")]
    pub created_at: u64,
    /// User metadata.
    #[prost(message, optional, tag = "9")]
    pub user_data: Option<Uint128>,
}

impl From<&Account> for AccountProto {
    fn from(a: &Account) -> Self {
        Self {
            id: Some(a.id.into()),
            ledger: a.ledger,
            flags: a.flags.bits(),
            debits_pending: Some(a.debits_pending.into()),
            debits_posted: Some(a.debits_posted.into()),
            credits_pending: Some(a.credits_pending.into()),
            credits_posted: Some(a.credits_posted.into()),
            created_at: a.created_at,
            user_data: Some(a.user_data.into()),
        }
    }
}

impl From<AccountProto> for Account {
    fn from(a: AccountProto) -> Self {
        Self {
            id: a.id.map_or(0, Into::into),
            ledger: a.ledger,
            flags: AccountFlags::from_bits(a.flags),
            debits_pending: a.debits_pending.map_or(0, Into::into),
            debits_posted: a.debits_posted.map_or(0, Into::into),
            credits_pending: a.credits_pending.map_or(0, Into::into),
            credits_posted: a.credits_posted.map_or(0, Into::into),
            created_at: a.created_at,
            user_data: a.user_data.map_or(0, Into::into),
        }
    }
}

/// Protobuf representation of [`Transfer`].
#[derive(Clone, PartialEq, Eq, Message)]
pub struct TransferProto {
    /// Transfer ID.
    #[prost(message, optional, tag = "1")]
    pub id: Option<Uint128>,
    /// Debit account ID.
    #[prost(message, optional, tag = "2")]
    pub debit_account_id: Option<Uint128>,
    /// Credit account ID.
    #[prost(message, optional, tag = "3")]
    pub credit_account_id: Option<Uint128>,
    /// Original transfer amount.
    #[prost(message, optional, tag = "4")]
    pub amount: Option<Uint128>,
    /// Posted amount.
    #[prost(message, optional, tag = "5")]
    pub posted_amount: Option<Uint128>,
    /// Ledger code.
    #[prost(uint32, tag = "6")]
    pub ledger: u32,
    /// Whether `pending_id` is present.
    #[prost(bool, tag = "7")]
    pub has_pending_id: bool,
    /// Referenced pending ID.
    #[prost(message, optional, tag = "8")]
    pub pending_id: Option<Uint128>,
    /// Lifecycle state (`0=Posted`, `1=Pending`, `2=Voided`, `3=Expired`).
    #[prost(int32, tag = "9")]
    pub state: i32,
    /// Expiration timestamp (`0` = none).
    #[prost(uint64, tag = "10")]
    pub expires_at: u64,
    /// Deterministic application timestamp.
    #[prost(uint64, tag = "11")]
    pub timestamp: u64,
    /// User metadata.
    #[prost(message, optional, tag = "12")]
    pub user_data: Option<Uint128>,
}

impl From<&Transfer> for TransferProto {
    fn from(t: &Transfer) -> Self {
        let state = match t.state {
            TransferState::Posted => 0,
            TransferState::Pending => 1,
            TransferState::Voided => 2,
            TransferState::Expired => 3,
        };
        Self {
            id: Some(t.id.into()),
            debit_account_id: Some(t.debit_account_id.into()),
            credit_account_id: Some(t.credit_account_id.into()),
            amount: Some(t.amount.into()),
            posted_amount: Some(t.posted_amount.into()),
            ledger: t.ledger,
            has_pending_id: t.pending_id.is_some(),
            pending_id: t.pending_id.map(Into::into),
            state,
            expires_at: t.expires_at,
            timestamp: t.timestamp,
            user_data: Some(t.user_data.into()),
        }
    }
}

impl TryFrom<TransferProto> for Transfer {
    type Error = Status;

    fn try_from(t: TransferProto) -> Result<Self, Self::Error> {
        let state = match t.state {
            0 => TransferState::Posted,
            1 => TransferState::Pending,
            2 => TransferState::Voided,
            3 => TransferState::Expired,
            other => {
                return Err(Status::internal(format!(
                    "unknown TransferStateProto {other}"
                )))
            }
        };
        Ok(Self {
            id: t.id.map_or(0, Into::into),
            debit_account_id: t.debit_account_id.map_or(0, Into::into),
            credit_account_id: t.credit_account_id.map_or(0, Into::into),
            amount: t.amount.map_or(0, Into::into),
            posted_amount: t.posted_amount.map_or(0, Into::into),
            ledger: t.ledger,
            pending_id: if t.has_pending_id {
                Some(t.pending_id.map_or(0, Into::into))
            } else {
                None
            },
            state,
            expires_at: t.expires_at,
            timestamp: t.timestamp,
            user_data: t.user_data.map_or(0, Into::into),
        })
    }
}

/// `LookupAccounts` request.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct LookupAccountsRequest {
    /// Account IDs to fetch.
    #[prost(message, repeated, tag = "1")]
    pub ids: Vec<Uint128>,
}

/// `LookupAccounts` response.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct LookupAccountsResponse {
    /// Found accounts.
    #[prost(message, repeated, tag = "1")]
    pub accounts: Vec<AccountProto>,
}

/// `LookupTransfers` request.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct LookupTransfersRequest {
    /// Transfer IDs to fetch.
    #[prost(message, repeated, tag = "1")]
    pub ids: Vec<Uint128>,
}

/// `LookupTransfers` response.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct LookupTransfersResponse {
    /// Found transfers.
    #[prost(message, repeated, tag = "1")]
    pub transfers: Vec<TransferProto>,
}

/// `GetAccountTransfers` request.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct GetAccountTransfersRequest {
    /// Account ID.
    #[prost(message, optional, tag = "1")]
    pub account_id: Option<Uint128>,
    /// Whether cursor is supplied.
    #[prost(bool, tag = "2")]
    pub has_cursor: bool,
    /// Cursor timestamp (exclusive).
    #[prost(uint64, tag = "3")]
    pub cursor_timestamp: u64,
    /// Cursor transfer ID (exclusive).
    #[prost(message, optional, tag = "4")]
    pub cursor_transfer_id: Option<Uint128>,
    /// Maximum items to return.
    #[prost(uint32, tag = "5")]
    pub limit: u32,
}

/// `GetAccountTransfers` response.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct GetAccountTransfersResponse {
    /// Transfers ordered by `(timestamp, transfer_id)`.
    #[prost(message, repeated, tag = "1")]
    pub transfers: Vec<TransferProto>,
}

/// `GetClusterStatus` request.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct GetClusterStatusRequest {}

/// `GetClusterStatus` response.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct GetClusterStatusResponse {
    /// Responding node ID.
    #[prost(uint64, tag = "1")]
    pub node_id: u64,
    /// Current Raft role (`Follower`, `PreCandidate`, `Candidate`, `Leader`).
    #[prost(string, tag = "2")]
    pub role: String,
    /// Current Raft term.
    #[prost(uint64, tag = "3")]
    pub current_term: u64,
    /// Known leader ID (`0` if unknown).
    #[prost(uint64, tag = "4")]
    pub leader_id: u64,
    /// Known leader gRPC address (empty if unknown).
    #[prost(string, tag = "5")]
    pub leader_grpc_addr: String,
    /// Highest committed Raft log index.
    #[prost(uint64, tag = "6")]
    pub commit_index: u64,
    /// Highest applied Raft log index.
    #[prost(uint64, tag = "7")]
    pub last_applied: u64,
    /// Total accounts in ledger.
    #[prost(uint64, tag = "8")]
    pub account_count: u64,
    /// Total transfers in ledger.
    #[prost(uint64, tag = "9")]
    pub transfer_count: u64,
}

/// Encodes [`AccountResult`] to a stable `u32` wire code.
#[must_use]
pub const fn encode_account_result(r: AccountResult) -> u32 {
    match r {
        AccountResult::Created => 0,
        AccountResult::IdempotentOk => 1,
        AccountResult::InvalidId => 2,
        AccountResult::InvalidLedger => 3,
        AccountResult::InvalidFlags => 4,
        AccountResult::ExistsWithDifferentParams => 5,
    }
}

/// Decodes a `u32` wire code into [`AccountResult`].
pub fn decode_account_result(code: u32) -> Result<AccountResult, Status> {
    match code {
        0 => Ok(AccountResult::Created),
        1 => Ok(AccountResult::IdempotentOk),
        2 => Ok(AccountResult::InvalidId),
        3 => Ok(AccountResult::InvalidLedger),
        4 => Ok(AccountResult::InvalidFlags),
        5 => Ok(AccountResult::ExistsWithDifferentParams),
        other => Err(Status::internal(format!(
            "unknown AccountResult code {other}"
        ))),
    }
}

/// Encodes [`TransferResult`] to a stable `u32` wire code.
#[must_use]
pub const fn encode_transfer_result(r: TransferResult) -> u32 {
    match r {
        TransferResult::Applied => 0,
        TransferResult::IdempotentApplied => 1,
        TransferResult::InvalidId => 2,
        TransferResult::InvalidAmount => 3,
        TransferResult::InvalidLedger => 4,
        TransferResult::SameAccount => 5,
        TransferResult::DebitAccountNotFound => 6,
        TransferResult::CreditAccountNotFound => 7,
        TransferResult::LedgerMismatch => 8,
        TransferResult::InsufficientFunds => 9,
        TransferResult::ExceedsCreditsLimit => 10,
        TransferResult::Overflow => 11,
        TransferResult::PendingNotFound => 12,
        TransferResult::PendingNotPending => 13,
        TransferResult::ExceedsPendingAmount => 14,
        TransferResult::PendingMismatch => 15,
        TransferResult::ExistsWithDifferentParams => 16,
    }
}

/// Decodes a `u32` wire code into [`TransferResult`].
pub fn decode_transfer_result(code: u32) -> Result<TransferResult, Status> {
    match code {
        0 => Ok(TransferResult::Applied),
        1 => Ok(TransferResult::IdempotentApplied),
        2 => Ok(TransferResult::InvalidId),
        3 => Ok(TransferResult::InvalidAmount),
        4 => Ok(TransferResult::InvalidLedger),
        5 => Ok(TransferResult::SameAccount),
        6 => Ok(TransferResult::DebitAccountNotFound),
        7 => Ok(TransferResult::CreditAccountNotFound),
        8 => Ok(TransferResult::LedgerMismatch),
        9 => Ok(TransferResult::InsufficientFunds),
        10 => Ok(TransferResult::ExceedsCreditsLimit),
        11 => Ok(TransferResult::Overflow),
        12 => Ok(TransferResult::PendingNotFound),
        13 => Ok(TransferResult::PendingNotPending),
        14 => Ok(TransferResult::ExceedsPendingAmount),
        15 => Ok(TransferResult::PendingMismatch),
        16 => Ok(TransferResult::ExistsWithDifferentParams),
        other => Err(Status::internal(format!(
            "unknown TransferResult code {other}"
        ))),
    }
}

/// Attaches a leader redirect hint (`leader_id`, `leader_grpc_addr`) to a `tonic::Status` (NW-2).
#[must_use]
pub fn not_leader_status(leader_id: Option<u64>, leader_grpc_addr: Option<&str>) -> Status {
    let msg = match (leader_id, leader_grpc_addr) {
        (Some(id), Some(addr)) => format!("not leader; leader is node {id} at {addr}"),
        (Some(id), None) => format!("not leader; leader is node {id}"),
        _ => "not leader; no leader currently elected".to_string(),
    };
    let mut status = Status::failed_precondition(msg);
    if let Some(id) = leader_id {
        if let Ok(val) = id.to_string().parse() {
            status.metadata_mut().insert(LEADER_HINT_ID_HEADER, val);
        }
    }
    if let Some(addr) = leader_grpc_addr {
        if let Ok(val) = addr.parse() {
            status.metadata_mut().insert(LEADER_HINT_ADDR_HEADER, val);
        }
    }
    status
}

/// Extracts `(leader_id, leader_grpc_addr)` from a `tonic::Status` redirect hint if present.
#[must_use]
pub fn extract_leader_hint(status: &Status) -> (Option<u64>, Option<String>) {
    let id = status
        .metadata()
        .get(LEADER_HINT_ID_HEADER)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok());
    let addr = status
        .metadata()
        .get(LEADER_HINT_ADDR_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    (id, addr)
}

/// Async service trait implemented by `il-node` and served via [`IronledgerServer`].
pub trait IronledgerService: Send + Sync + 'static {
    /// Creates one or more accounts through Raft consensus.
    fn create_accounts(
        &self,
        request: Request<CreateAccountsRequest>,
    ) -> Pin<Box<dyn Future<Output = Result<Response<CreateAccountsResponse>, Status>> + Send>>;

    /// Applies a batch of transfers through Raft consensus.
    fn create_transfers(
        &self,
        request: Request<CreateTransfersRequest>,
    ) -> Pin<Box<dyn Future<Output = Result<Response<CreateTransfersResponse>, Status>> + Send>>;

    /// Linearizably looks up accounts by ID (`ReadIndex`).
    fn lookup_accounts(
        &self,
        request: Request<LookupAccountsRequest>,
    ) -> Pin<Box<dyn Future<Output = Result<Response<LookupAccountsResponse>, Status>> + Send>>;

    /// Linearizably looks up transfers by ID (`ReadIndex`).
    fn lookup_transfers(
        &self,
        request: Request<LookupTransfersRequest>,
    ) -> Pin<Box<dyn Future<Output = Result<Response<LookupTransfersResponse>, Status>> + Send>>;

    /// Linearizably queries paginated transfer history for an account (`ReadIndex`).
    fn get_account_transfers(
        &self,
        request: Request<GetAccountTransfersRequest>,
    ) -> Pin<Box<dyn Future<Output = Result<Response<GetAccountTransfersResponse>, Status>> + Send>>;

    /// Returns node and cluster status (available on both leaders and followers).
    fn get_cluster_status(
        &self,
        request: Request<GetClusterStatusRequest>,
    ) -> Pin<Box<dyn Future<Output = Result<Response<GetClusterStatusResponse>, Status>> + Send>>;
}

/// `tonic` gRPC server adapter for [`IronledgerService`].
#[derive(Debug, Clone)]
pub struct IronledgerServer<T> {
    inner: Arc<T>,
}

impl<T: IronledgerService> IronledgerServer<T> {
    /// Wraps `service` in a `tonic::server::NamedService` router service.
    #[must_use]
    pub fn new(service: T) -> Self {
        Self {
            inner: Arc::new(service),
        }
    }
}

impl<T: IronledgerService> tonic::server::NamedService for IronledgerServer<T> {
    const NAME: &'static str = "ironledger.v1.Ironledger";
}

impl<T, B> tonic::codegen::Service<http::Request<B>> for IronledgerServer<T>
where
    T: IronledgerService,
    B: tonic::codegen::Body + Send + 'static,
    B::Error: Into<tonic::codegen::StdError> + Send + 'static,
{
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = std::convert::Infallible;
    type Future =
        Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<B>) -> Self::Future {
        let inner = Arc::clone(&self.inner);
        match req.uri().path() {
            "/ironledger.v1.Ironledger/CreateAccounts" => Box::pin(async move {
                let mut grpc = tonic::server::Grpc::new(ProstCodec::default());
                Ok(grpc.unary(CreateAccountsSvc(inner), req).await)
            }),
            "/ironledger.v1.Ironledger/CreateTransfers" => Box::pin(async move {
                let mut grpc = tonic::server::Grpc::new(ProstCodec::default());
                Ok(grpc.unary(CreateTransfersSvc(inner), req).await)
            }),
            "/ironledger.v1.Ironledger/LookupAccounts" => Box::pin(async move {
                let mut grpc = tonic::server::Grpc::new(ProstCodec::default());
                Ok(grpc.unary(LookupAccountsSvc(inner), req).await)
            }),
            "/ironledger.v1.Ironledger/LookupTransfers" => Box::pin(async move {
                let mut grpc = tonic::server::Grpc::new(ProstCodec::default());
                Ok(grpc.unary(LookupTransfersSvc(inner), req).await)
            }),
            "/ironledger.v1.Ironledger/GetAccountTransfers" => Box::pin(async move {
                let mut grpc = tonic::server::Grpc::new(ProstCodec::default());
                Ok(grpc.unary(GetAccountTransfersSvc(inner), req).await)
            }),
            "/ironledger.v1.Ironledger/GetClusterStatus" => Box::pin(async move {
                let mut grpc = tonic::server::Grpc::new(ProstCodec::default());
                Ok(grpc.unary(GetClusterStatusSvc(inner), req).await)
            }),
            _ => Box::pin(async move {
                Ok(http::Response::builder()
                    .status(200)
                    .header("grpc-status", "12")
                    .header("content-type", "application/grpc")
                    .body(tonic::body::empty_body())
                    .expect("valid unimplemented response"))
            }),
        }
    }
}

struct CreateAccountsSvc<T>(Arc<T>);
impl<T: IronledgerService> UnaryService<CreateAccountsRequest> for CreateAccountsSvc<T> {
    type Response = CreateAccountsResponse;
    type Future = Pin<Box<dyn Future<Output = Result<Response<Self::Response>, Status>> + Send>>;
    fn call(&mut self, request: Request<CreateAccountsRequest>) -> Self::Future {
        self.0.create_accounts(request)
    }
}

struct CreateTransfersSvc<T>(Arc<T>);
impl<T: IronledgerService> UnaryService<CreateTransfersRequest> for CreateTransfersSvc<T> {
    type Response = CreateTransfersResponse;
    type Future = Pin<Box<dyn Future<Output = Result<Response<Self::Response>, Status>> + Send>>;
    fn call(&mut self, request: Request<CreateTransfersRequest>) -> Self::Future {
        self.0.create_transfers(request)
    }
}

struct LookupAccountsSvc<T>(Arc<T>);
impl<T: IronledgerService> UnaryService<LookupAccountsRequest> for LookupAccountsSvc<T> {
    type Response = LookupAccountsResponse;
    type Future = Pin<Box<dyn Future<Output = Result<Response<Self::Response>, Status>> + Send>>;
    fn call(&mut self, request: Request<LookupAccountsRequest>) -> Self::Future {
        self.0.lookup_accounts(request)
    }
}

struct LookupTransfersSvc<T>(Arc<T>);
impl<T: IronledgerService> UnaryService<LookupTransfersRequest> for LookupTransfersSvc<T> {
    type Response = LookupTransfersResponse;
    type Future = Pin<Box<dyn Future<Output = Result<Response<Self::Response>, Status>> + Send>>;
    fn call(&mut self, request: Request<LookupTransfersRequest>) -> Self::Future {
        self.0.lookup_transfers(request)
    }
}

struct GetAccountTransfersSvc<T>(Arc<T>);
impl<T: IronledgerService> UnaryService<GetAccountTransfersRequest> for GetAccountTransfersSvc<T> {
    type Response = GetAccountTransfersResponse;
    type Future = Pin<Box<dyn Future<Output = Result<Response<Self::Response>, Status>> + Send>>;
    fn call(&mut self, request: Request<GetAccountTransfersRequest>) -> Self::Future {
        self.0.get_account_transfers(request)
    }
}

struct GetClusterStatusSvc<T>(Arc<T>);
impl<T: IronledgerService> UnaryService<GetClusterStatusRequest> for GetClusterStatusSvc<T> {
    type Response = GetClusterStatusResponse;
    type Future = Pin<Box<dyn Future<Output = Result<Response<Self::Response>, Status>> + Send>>;
    fn call(&mut self, request: Request<GetClusterStatusRequest>) -> Self::Future {
        self.0.get_cluster_status(request)
    }
}

/// Low-level `tonic` gRPC client over `tonic::transport::Channel`.
#[derive(Debug, Clone)]
pub struct IronledgerGrpcClient {
    inner: tonic::client::Grpc<tonic::transport::Channel>,
}

impl IronledgerGrpcClient {
    /// Connects to a node gRPC endpoint (e.g., `"http://127.0.0.1:50051"`).
    pub async fn connect(dst: String) -> Result<Self, tonic::transport::Error> {
        let endpoint = tonic::transport::Endpoint::from_shared(dst)?;
        let channel = endpoint.connect().await?;
        Ok(Self::new(channel))
    }

    /// Wraps an existing [`tonic::transport::Channel`].
    #[must_use]
    pub fn new(channel: tonic::transport::Channel) -> Self {
        Self {
            inner: tonic::client::Grpc::new(channel),
        }
    }

    async fn unary_call<Req, Resp>(
        &mut self,
        path: &'static str,
        request: Request<Req>,
    ) -> Result<Response<Resp>, Status>
    where
        Req: Message + 'static,
        Resp: Message + Default + 'static,
    {
        self.inner
            .ready()
            .await
            .map_err(|e| Status::unknown(format!("service not ready: {e}")))?;
        let codec = ProstCodec::<Req, Resp>::default();
        let path_uri = http::uri::PathAndQuery::from_static(path);
        self.inner.unary(request, path_uri, codec).await
    }

    /// Calls `CreateAccounts`.
    pub async fn create_accounts(
        &mut self,
        request: Request<CreateAccountsRequest>,
    ) -> Result<Response<CreateAccountsResponse>, Status> {
        self.unary_call("/ironledger.v1.Ironledger/CreateAccounts", request)
            .await
    }

    /// Calls `CreateTransfers`.
    pub async fn create_transfers(
        &mut self,
        request: Request<CreateTransfersRequest>,
    ) -> Result<Response<CreateTransfersResponse>, Status> {
        self.unary_call("/ironledger.v1.Ironledger/CreateTransfers", request)
            .await
    }

    /// Calls `LookupAccounts`.
    pub async fn lookup_accounts(
        &mut self,
        request: Request<LookupAccountsRequest>,
    ) -> Result<Response<LookupAccountsResponse>, Status> {
        self.unary_call("/ironledger.v1.Ironledger/LookupAccounts", request)
            .await
    }

    /// Calls `LookupTransfers`.
    pub async fn lookup_transfers(
        &mut self,
        request: Request<LookupTransfersRequest>,
    ) -> Result<Response<LookupTransfersResponse>, Status> {
        self.unary_call("/ironledger.v1.Ironledger/LookupTransfers", request)
            .await
    }

    /// Calls `GetAccountTransfers`.
    pub async fn get_account_transfers(
        &mut self,
        request: Request<GetAccountTransfersRequest>,
    ) -> Result<Response<GetAccountTransfersResponse>, Status> {
        self.unary_call("/ironledger.v1.Ironledger/GetAccountTransfers", request)
            .await
    }

    /// Calls `GetClusterStatus`.
    pub async fn get_cluster_status(
        &mut self,
        request: Request<GetClusterStatusRequest>,
    ) -> Result<Response<GetClusterStatusResponse>, Status> {
        self.unary_call("/ironledger.v1.Ironledger/GetClusterStatus", request)
            .await
    }
}
