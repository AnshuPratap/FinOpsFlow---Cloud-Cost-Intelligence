"""Atomic file operations, path-alias safety, and checksum helpers."""

from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import tempfile


def ensure_distinct_paths(input_path: Path, output_path: Path) -> None:
    """Reject source and output paths that resolve or point to the same file."""
    input_path = Path(input_path)
    output_path = Path(output_path)

    if input_path.resolve() == output_path.resolve():
        raise ValueError(
            "Input and output paths point to the same file; "
            "refusing to overwrite the input file."
        )

    if output_path.exists() and os.path.samefile(input_path, output_path):
        raise ValueError(
            "Input and output paths refer to the same file; "
            "refusing to overwrite the input file."
        )


@contextmanager
def atomic_staged_file(output_path: Path, suffix: str = ".tmp"):
    """
    Yield a temporary file path in output_path.parent and atomically replace
    output_path on clean exit. Cleans up any staged file on failure.
    """
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    temp_fd, temp_name = tempfile.mkstemp(
        prefix=f".{output_path.stem}.",
        suffix=suffix,
        dir=output_path.parent,
    )
    os.close(temp_fd)
    temp_path = Path(temp_name)

    try:
        yield temp_path
        os.replace(temp_path, output_path)
    finally:
        if temp_path.exists():
            temp_path.unlink()


def atomic_write_text(
    output_path: Path,
    content: str,
    encoding: str = "utf-8",
) -> Path:
    """Write text atomically via a staged temporary file."""
    output_path = Path(output_path)
    with atomic_staged_file(output_path, suffix=".txt.tmp") as temp_path:
        temp_path.write_text(content, encoding=encoding)
    return output_path


def atomic_write_json(
    output_path: Path,
    payload,
    indent: int = 4,
    encoding: str = "utf-8",
) -> Path:
    """Write JSON atomically via a staged temporary file."""
    serialized = json.dumps(payload, indent=indent, ensure_ascii=False)
    output_path = Path(output_path)
    with atomic_staged_file(output_path, suffix=".json.tmp") as temp_path:
        temp_path.write_text(serialized, encoding=encoding)
    return output_path


def compute_sha256(file_path: Path, chunk_bytes: int = 1024 * 1024) -> str:
    """Compute a streaming SHA-256 hex digest without loading the file in RAM."""
    digest = hashlib.sha256()
    with Path(file_path).open("rb") as handle:
        while True:
            chunk = handle.read(chunk_bytes)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()
