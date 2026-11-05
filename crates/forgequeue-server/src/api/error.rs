use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use forgequeue_core::ForgeError;
use serde::Serialize;

#[derive(Serialize)]
struct ErrorResponseBody<'a> {
    error: &'a str,
    code: u16,
}

pub struct ApiError(pub ForgeError);

impl From<ForgeError> for ApiError {
    fn from(err: ForgeError) -> Self {
        Self(err)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, message) = match &self.0 {
            ForgeError::TopicNotFound(_) => (StatusCode::NOT_FOUND, self.0.to_string()),
            ForgeError::PartitionNotFound { .. } => (StatusCode::NOT_FOUND, self.0.to_string()),
            ForgeError::GroupNotFound(_) => (StatusCode::NOT_FOUND, self.0.to_string()),
            ForgeError::TopicAlreadyExists(_) => (StatusCode::CONFLICT, self.0.to_string()),
            ForgeError::OffsetOutOfRange { .. } => {
                (StatusCode::RANGE_NOT_SATISFIABLE, self.0.to_string())
            }
            ForgeError::InvalidConfig(_) | ForgeError::InvalidMagicByte { .. } => {
                (StatusCode::BAD_REQUEST, self.0.to_string())
            }
            ForgeError::CorruptedRecord { .. } => {
                (StatusCode::INTERNAL_SERVER_ERROR, self.0.to_string())
            }
            ForgeError::Io(_)
            | ForgeError::Storage(_)
            | ForgeError::Internal(_)
            | ForgeError::Join(_) => (StatusCode::INTERNAL_SERVER_ERROR, self.0.to_string()),
            ForgeError::Protocol { .. } => (StatusCode::BAD_REQUEST, self.0.to_string()),
            ForgeError::Serialization(_) => (StatusCode::BAD_REQUEST, self.0.to_string()),
        };

        let body = Json(ErrorResponseBody {
            error: &message,
            code: status.as_u16(),
        });

        (status, body).into_response()
    }
}
