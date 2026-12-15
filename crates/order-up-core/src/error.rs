//! Domain errors for order up core and read models.

use thiserror::Error;

pub type Result<T> = std::result::Result<T, OrderUpError>;

#[derive(Debug, Error)]
pub enum OrderUpError {
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    RouteMoved(String),
    #[error("{0}")]
    Forbidden(String),
    #[error("{0}")]
    Conflict(String),
    #[error("{0}")]
    InvalidInput(String),
    #[error("{0}")]
    InvalidData(String),
    #[error("{0}")]
    Config(String),
    #[error("database error: {0}")]
    Database(String),
}
