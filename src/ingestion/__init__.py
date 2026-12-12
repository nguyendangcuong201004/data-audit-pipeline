"""Universal data ingestion package."""
from .core import (
    EmptyFileError,
    IngestionError,
    IngestionMetadata,
    IngestionResult,
    MalformedFileError,
    UnsupportedFormatError,
    detect_format,
    normalize_format,
    read_binary_stream,
    read_dataframe,
    read_dataset,
    write_dataframe,
)

__all__ = [
    "EmptyFileError",
    "IngestionError",
    "IngestionMetadata",
    "IngestionResult",
    "MalformedFileError",
    "UnsupportedFormatError",
    "detect_format",
    "normalize_format",
    "read_binary_stream",
    "read_dataframe",
    "read_dataset",
    "write_dataframe",
]
