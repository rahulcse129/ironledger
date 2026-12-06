//! `il-client`: Typed Rust client SDK for Ironledger (NW-4).
//!
//! Features automatic leader discovery, redirect-hint following, per-attempt
//! timeouts, and safe idempotent retries across node crashes and failovers.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::collections::HashMap;
use std::time::Duration;

use il_ledger::{Account, AccountResult, CreateAccount, CreateTransfer, Transfer, TransferResult};
use il_proto::{
    decode_account_result, decode_transfer_result, extract_leader_hint, AccountProto,
    CreateAccountInput, CreateAccountsRequest, CreateTransferInput, CreateTransfersRequest,
    GetAccountTransfersRequest, GetClusterStatusRequest, GetClusterStatusResponse,
    IronledgerGrpcClient, LookupAccountsRequest, LookupTransfersRequest, TransferProto,
};
use thiserror::Error;
use tonic::{Code, Request, Status};

/// Configuration for [`IronledgerClient`].
#[derive(Debug, Clone)]
pub struct ClientConfig {
    /// Candidate gRPC endpoints (e.g., `vec!["http://127.0.0.1:50051".into(), ...]`).
    pub endpoints: Vec<String>,
    /// Per-RPC attempt timeout.
    pub request_timeout: Duration,
    /// Maximum number of retries across redirects and transient unavailability.
    pub max_retries: usize,
    /// Base backoff delay between retries when no immediate leader hint is available.
    pub retry_backoff: Duration,
}

impl ClientConfig {
    /// Creates a client configuration targeting `endpoints` with production defaults.
    #[must_use]
    pub fn new(endpoints: Vec<String>) -> Self {
        Self {
            endpoints,
            request_timeout: Duration::from_secs(3),
            max_retries: 12,
            retry_backoff: Duration::from_millis(80),
        }
    }
}

/// Errors returned by [`IronledgerClient`].
#[derive(Debug, Error)]
pub enum ClientError {
    /// Invalid configuration (e.g., empty endpoints list).
    #[error("invalid client config: {0}")]
    InvalidConfig(String),
    /// Transport connection error.
    #[error("transport error: {0}")]
    Transport(#[from] tonic::transport::Error),
    /// Exhausted retries after gRPC / Raft leadership errors.
    #[error("request failed after retries: {0}")]
    Rpc(#[from] Status),
}

/// Typed, retry-safe Ironledger cluster client.
#[derive(Clone)]
pub struct IronledgerClient {
    config: ClientConfig,
    current_idx: usize,
    channels: HashMap<String, IronledgerGrpcClient>,
}

impl IronledgerClient {
    /// Constructs a new [`IronledgerClient`] (connections are established lazily or refreshed on redirect).
    pub fn new(config: ClientConfig) -> Result<Self, ClientError> {
        if config.endpoints.is_empty() {
            return Err(ClientError::InvalidConfig(
                "at least one endpoint must be provided".to_string(),
            ));
        }
        Ok(Self {
            config,
            current_idx: 0,
            channels: HashMap::new(),
        })
    }

    async fn client_for(&mut self, endpoint: &str) -> Result<IronledgerGrpcClient, ClientError> {
        if let Some(c) = self.channels.get(endpoint) {
            return Ok(c.clone());
        }
        let client = IronledgerGrpcClient::connect(endpoint.to_string()).await?;
        self.channels.insert(endpoint.to_string(), client.clone());
        Ok(client)
    }

    fn current_endpoint(&self) -> &str {
        &self.config.endpoints[self.current_idx % self.config.endpoints.len()]
    }

    fn advance_endpoint(&mut self, hint_addr: Option<&str>) {
        if let Some(addr) = hint_addr {
            if let Some(pos) = self.config.endpoints.iter().position(|e| e == addr) {
                self.current_idx = pos;
                return;
            }
            if !addr.is_empty() {
                self.config.endpoints.push(addr.to_string());
                self.current_idx = self.config.endpoints.len() - 1;
                return;
            }
        }
        self.current_idx = (self.current_idx + 1) % self.config.endpoints.len();
    }

    async fn with_leader_retry<F, Fut, Resp>(&mut self, mut op: F) -> Result<Resp, ClientError>
    where
        F: FnMut(IronledgerGrpcClient) -> Fut,
        Fut: std::future::Future<Output = Result<tonic::Response<Resp>, Status>>,
    {
        let mut last_status: Option<Status> = None;

        for attempt in 0..=self.config.max_retries {
            let endpoint = self.current_endpoint().to_string();
            let client = match self.client_for(&endpoint).await {
                Ok(c) => c,
                Err(e) => {
                    self.channels.remove(&endpoint);
                    self.advance_endpoint(None);
                    if attempt == self.config.max_retries {
                        return Err(e);
                    }
                    tokio::time::sleep(self.config.retry_backoff).await;
                    continue;
                }
            };

            let res = tokio::time::timeout(self.config.request_timeout, op(client)).await;
            match res {
                Ok(Ok(resp)) => return Ok(resp.into_inner()),
                Ok(Err(status)) => {
                    let code = status.code();
                    let (_lid, hint_addr) = extract_leader_hint(&status);
                    let retryable = matches!(
                        code,
                        Code::FailedPrecondition | Code::Unavailable | Code::DeadlineExceeded
                    );
                    if !retryable || attempt == self.config.max_retries {
                        return Err(ClientError::Rpc(status));
                    }
                    if code == Code::Unavailable {
                        self.channels.remove(&endpoint);
                    }
                    let has_direct_hint = hint_addr.as_deref().is_some_and(|a| a != endpoint);
                    self.advance_endpoint(hint_addr.as_deref());
                    last_status = Some(status);
                    if !has_direct_hint {
                        tokio::time::sleep(self.config.retry_backoff).await;
                    }
                }
                Err(_) => {
                    self.channels.remove(&endpoint);
                    self.advance_endpoint(None);
                    last_status = Some(Status::deadline_exceeded("client request timed out"));
                    if attempt == self.config.max_retries {
                        break;
                    }
                    tokio::time::sleep(self.config.retry_backoff).await;
                }
            }
        }

        Err(ClientError::Rpc(last_status.unwrap_or_else(|| {
            Status::unavailable("exhausted retries")
        })))
    }

    /// Creates a batch of accounts through Raft consensus, returning per-item results.
    pub async fn create_accounts(
        &mut self,
        accounts: &[CreateAccount],
    ) -> Result<Vec<AccountResult>, ClientError> {
        let req_proto = CreateAccountsRequest {
            accounts: accounts.iter().map(CreateAccountInput::from).collect(),
        };
        let resp = self
            .with_leader_retry(|mut c| {
                let r = req_proto.clone();
                async move { c.create_accounts(Request::new(r)).await }
            })
            .await?;
        let mut out = Vec::with_capacity(resp.results.len());
        for code in resp.results {
            out.push(decode_account_result(code)?);
        }
        Ok(out)
    }

    /// Submits a batch of transfers (preserving client idempotency keys across retries).
    pub async fn create_transfers(
        &mut self,
        transfers: &[CreateTransfer],
    ) -> Result<Vec<TransferResult>, ClientError> {
        let req_proto = CreateTransfersRequest {
            transfers: transfers.iter().map(CreateTransferInput::from).collect(),
        };
        let resp = self
            .with_leader_retry(|mut c| {
                let r = req_proto.clone();
                async move { c.create_transfers(Request::new(r)).await }
            })
            .await?;
        let mut out = Vec::with_capacity(resp.results.len());
        for code in resp.results {
            out.push(decode_transfer_result(code)?);
        }
        Ok(out)
    }

    /// Linearizably looks up accounts by ID via `ReadIndex`.
    pub async fn lookup_accounts(&mut self, ids: &[u128]) -> Result<Vec<Account>, ClientError> {
        let req_proto = LookupAccountsRequest {
            ids: ids.iter().copied().map(Into::into).collect(),
        };
        let resp = self
            .with_leader_retry(|mut c| {
                let r = req_proto.clone();
                async move { c.lookup_accounts(Request::new(r)).await }
            })
            .await?;
        Ok(resp.accounts.into_iter().map(Account::from).collect())
    }

    /// Linearizably looks up transfers by ID via `ReadIndex`.
    pub async fn lookup_transfers(&mut self, ids: &[u128]) -> Result<Vec<Transfer>, ClientError> {
        let req_proto = LookupTransfersRequest {
            ids: ids.iter().copied().map(Into::into).collect(),
        };
        let resp = self
            .with_leader_retry(|mut c| {
                let r = req_proto.clone();
                async move { c.lookup_transfers(Request::new(r)).await }
            })
            .await?;
        resp.transfers
            .into_iter()
            .map(Transfer::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(ClientError::Rpc)
    }

    /// Linearizably queries paginated transfer history for `account_id` via `ReadIndex`.
    pub async fn get_account_transfers(
        &mut self,
        account_id: u128,
        cursor: Option<(u64, u128)>,
        limit: u32,
    ) -> Result<Vec<Transfer>, ClientError> {
        let req_proto = GetAccountTransfersRequest {
            account_id: Some(account_id.into()),
            has_cursor: cursor.is_some(),
            cursor_timestamp: cursor.map_or(0, |(ts, _)| ts),
            cursor_transfer_id: cursor.map(|(_, id)| id.into()),
            limit,
        };
        let resp = self
            .with_leader_retry(|mut c| {
                let r = req_proto.clone();
                async move { c.get_account_transfers(Request::new(r)).await }
            })
            .await?;
        resp.transfers
            .into_iter()
            .map(Transfer::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(ClientError::Rpc)
    }

    /// Queries cluster status from each configured endpoint and returns the responses.
    pub async fn cluster_status(
        &mut self,
    ) -> Vec<(String, Result<GetClusterStatusResponse, ClientError>)> {
        let endpoints = self.config.endpoints.clone();
        let mut results = Vec::with_capacity(endpoints.len());
        for ep in endpoints {
            let res = match self.client_for(&ep).await {
                Ok(mut c) => match tokio::time::timeout(
                    self.config.request_timeout,
                    c.get_cluster_status(Request::new(GetClusterStatusRequest {})),
                )
                .await
                {
                    Ok(Ok(r)) => Ok(r.into_inner()),
                    Ok(Err(s)) => Err(ClientError::Rpc(s)),
                    Err(_) => Err(ClientError::Rpc(Status::deadline_exceeded("timeout"))),
                },
                Err(e) => Err(e),
            };
            results.push((ep, res));
        }
        results
    }
}

/// Ensures `AccountProto` and `TransferProto` symbols are clean without unused warnings.
#[allow(dead_code)]
fn _proto_marker(_a: Option<AccountProto>, _t: Option<TransferProto>) {}
