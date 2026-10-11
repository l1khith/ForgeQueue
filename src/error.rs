use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde::Serialize;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ForgeError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Storage error: {0}")]
    Storage(String),

    #[error("Corrupted record: expected CRC32 {expected:#010x}, found {found:#010x}")]
    CorruptedRecord { expected: u32, found: u32 },

    #[error("Invalid magic byte: expected {expected:#04x}, found {found:#04x}")]
    InvalidMagicByte { expected: u8, found: u8 },

    #[error("Topic not found: {0}")]
    TopicNotFound(String),

    #[error("Topic already exists: {0}")]
    TopicAlreadyExists(String),

    #[error("Partition {partition} not found for topic '{topic}'")]
    PartitionNotFound { topic: String, partition: u32 },

    #[error("Consumer group not found: {0}")]
    GroupNotFound(String),

    #[error("Offset out of range: requested {requested}, available range [{min}, {max}]")]
    OffsetOutOfRange { requested: u64, min: u64, max: u64 },

    #[error("Invalid configuration: {0}")]
    InvalidConfig(String),

    #[error("Serialization error: {0}")]
    Serialization(String),

    #[error("Protocol error ({code:?}): {message}")]
    Protocol {
        code: crate::protocol::errors::ProtocolErrorCode,
        message: String,
    },

    #[error("Internal engine error: {0}")]
    Internal(String),

    #[error("Task join error: {0}")]
    Join(#[from] tokio::task::JoinError),
}

pub type ForgeResult<T> = Result<T, ForgeError>;

#[derive(Serialize)]
struct ErrorResponseBody<'a> {
    error: &'a str,
    code: u16,
}

impl IntoResponse for ForgeError {
    fn into_response(self) -> Response {
        let (status, message) = match &self {
            ForgeError::TopicNotFound(_) => (StatusCode::NOT_FOUND, self.to_string()),
            ForgeError::PartitionNotFound { .. } => (StatusCode::NOT_FOUND, self.to_string()),
            ForgeError::GroupNotFound(_) => (StatusCode::NOT_FOUND, self.to_string()),
            ForgeError::TopicAlreadyExists(_) => (StatusCode::CONFLICT, self.to_string()),
            ForgeError::OffsetOutOfRange { .. } => (StatusCode::RANGE_NOT_SATISFIABLE, self.to_string()),
            ForgeError::InvalidConfig(_) | ForgeError::InvalidMagicByte { .. } => {
                (StatusCode::BAD_REQUEST, self.to_string())
            }
            ForgeError::CorruptedRecord { .. } => {
                (StatusCode::INTERNAL_SERVER_ERROR, self.to_string())
            }
            ForgeError::Io(_) | ForgeError::Storage(_) | ForgeError::Internal(_) | ForgeError::Join(_) => {
                (StatusCode::INTERNAL_SERVER_ERROR, self.to_string())
            }
            ForgeError::Protocol { .. } => (StatusCode::BAD_REQUEST, self.to_string()),
            ForgeError::Serialization(_) => (StatusCode::BAD_REQUEST, self.to_string()),
        };

        let body = Json(ErrorResponseBody {
            error: &message,
            code: status.as_u16(),
        });

        (status, body).into_response()
    }
}
