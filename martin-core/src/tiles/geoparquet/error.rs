use object_store::path::Path;

/// Errors that can occur when working with GeoParquet files.
#[non_exhaustive]
#[derive(thiserror::Error, Debug)]
pub enum GeoParquetError {
    /// Failed to read GeoParquet file.
    #[error("Failed to read GeoParquet file: {0}")]
    ReadError(String),

    /// Object store error.
    #[error("Object store error: {0}")]
    ObjectStoreError(#[from] object_store::Error),

    /// Invalid GeoParquet metadata.
    #[error("Invalid GeoParquet metadata in file {1}: {0}")]
    InvalidMetadata(String, Path),

    /// Unsupported geometry type or encoding.
    #[error("Unsupported geometry type or encoding: {0}")]
    UnsupportedGeometry(String),

    /// Failed to encode MVT tile.
    #[error("Failed to encode MVT tile: {0}")]
    EncodingError(String),

    /// Missing required geometry column.
    #[error("Missing required geometry column: {0}")]
    MissingGeometryColumn(String),

    /// Arrow error.
    #[error("Arrow error: {0}")]
    ArrowError(String),

    /// Invalid tile coordinates.
    #[error("Invalid tile coordinates: z={0}, x={1}, y={2}")]
    InvalidTileCoordinates(u8, u32, u32),

    /// Unsupported GeoParquet version.
    #[error("GeoParquet version {0} is not supported (expected 1.1.x)")]
    UnsupportedVersion(String),
}
