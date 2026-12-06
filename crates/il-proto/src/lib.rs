//! `il-proto`: Protobuf gRPC definitions, `tonic` codecs, and versioned
//! binary node-to-node Raft wire framing for Ironledger.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod rpc;
pub mod wire;

pub use rpc::{
    decode_account_result, decode_transfer_result, encode_account_result, encode_transfer_result,
    extract_leader_hint, not_leader_status, AccountProto, CreateAccountInput,
    CreateAccountsRequest, CreateAccountsResponse, CreateTransferInput, CreateTransfersRequest,
    CreateTransfersResponse, GetAccountTransfersRequest, GetAccountTransfersResponse,
    GetClusterStatusRequest, GetClusterStatusResponse, IronledgerGrpcClient, IronledgerServer,
    IronledgerService, LookupAccountsRequest, LookupAccountsResponse, LookupTransfersRequest,
    LookupTransfersResponse, TransferProto, Uint128, LEADER_HINT_ADDR_HEADER,
    LEADER_HINT_ID_HEADER,
};
pub use wire::{
    decode_frame, encode_frame, read_frame, write_frame, NodeEnvelope, WireError, MAX_FRAME_BYTES,
    WIRE_MAGIC, WIRE_VERSION,
};
