"""Streaming file checksums shared by ingestion jobs."""

import hashlib
from collections.abc import Iterator
from pathlib import Path


def read_in_chunks(path: Path, chunk_size: int) -> Iterator[bytes]:
    with path.open("rb") as file:
        while chunk := file.read(chunk_size):
            yield chunk


def calculate_sha256(path: Path) -> str:
    """Return the existing uppercase SHA-256 representation using 1 MiB reads."""
    digest = hashlib.sha256()
    for chunk in read_in_chunks(path, 1024 * 1024):
        digest.update(chunk)
    return digest.hexdigest().upper()
