
import argparse
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from data_engineering.ingestion.load_billing_files import (
    discover_csv_files
)


def calculate_sha256(file_path):
    """Calculate SHA256 without loading the entire file into memory."""
    digest = hashlib.sha256()

    with Path(file_path).open("rb") as file:
        for block in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(block)

    return digest.hexdigest()


def create_manifest(
    input_dir,
    provider,
    chunksize,
    output_path,
    skip_duplicates=False
):
    if chunksize <= 0:
        raise ValueError("chunksize must be greater than zero")

    root = Path(input_dir)
    files = discover_csv_files(root)

    file_records = []
    seen_hashes = {}

    for file in files:
        record = {
            "provider": provider.upper(),
            "source_file": file.relative_to(root).as_posix(),
            "file_size_bytes": file.stat().st_size,
            "sha256": None,
            "rows_read": 0,
            "chunks_read": 0,
            "source_columns": [],
            "status": "success",
            "error": None
        }

        try:
            file_hash = calculate_sha256(file)
            record["sha256"] = file_hash

            # Skip exact duplicate files when enabled.
            if skip_duplicates and file_hash in seen_hashes:
                record["status"] = "skipped_duplicate"
                record["duplicate_of"] = seen_hashes[file_hash]
                file_records.append(record)
                continue

            reader = pd.read_csv(
                file,
                compression="infer",
                low_memory=False,
                chunksize=chunksize
            )

            columns = set()

            for chunk in reader:
                record["rows_read"] += len(chunk)
                record["chunks_read"] += 1
                columns.update(chunk.columns)

            record["source_columns"] = sorted(columns)

            # Register only successfully read files.
            seen_hashes[file_hash] = record["source_file"]

        except Exception as error:
            record["status"] = "failed"
            record["error"] = str(error)

        file_records.append(record)

    summary = {
        "files_discovered": len(files),
        "files_succeeded": sum(
            item["status"] == "success"
            for item in file_records
        ),
        "files_failed": sum(
            item["status"] == "failed"
            for item in file_records
        ),
        "files_skipped_duplicate": sum(
    item["status"] == "skipped_duplicate"
    for item in file_records
),
"files_skipped_duplicates": sum(
    item["status"] == "skipped_duplicate"
    for item in file_records
),
        "total_rows": sum(
            item["rows_read"] for item in file_records
            if item["status"] == "success"
        ),
        "total_chunks": sum(
            item["chunks_read"] for item in file_records
            if item["status"] == "success"
        )
    }

    manifest = {
        "provider": provider.upper(),
        "generated_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "input_directory": str(root),
        "chunksize": chunksize,
        "skip_duplicates": skip_duplicates,
        "summary": summary,
        "files": file_records
    }

    output_path = Path(output_path)
    output_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    output_path.write_text(
        json.dumps(manifest, indent=4),
        encoding="utf-8"
    )

    return manifest


def main():
    parser = argparse.ArgumentParser(
        description="Generate a billing ingestion manifest."
    )

    parser.add_argument("--input-dir", required=True)
    parser.add_argument(
        "--provider",
        required=True,
        choices=["aws", "azure", "sample"]
    )
    parser.add_argument(
        "--chunksize",
        type=int,
        default=100_000
    )
    parser.add_argument(
        "--manifest",
        default=None
    )
    parser.add_argument(
        "--no-skip-duplicates",
        action="store_true"
    )

    args = parser.parse_args()

    output_path = args.manifest or (
        Path("data_engineering/data/manifests")
        / f"{args.provider}_ingestion_manifest.json"
    )

    manifest = create_manifest(
        args.input_dir,
        args.provider,
        args.chunksize,
        output_path,
        skip_duplicates=not args.no_skip_duplicates
    )

    print("\nINGESTION MANIFEST CREATED")
    print("--------------------------")
    print(f"Files discovered: {manifest['summary']['files_discovered']}")
    print(f"Files succeeded: {manifest['summary']['files_succeeded']}")
    print(f"Files skipped as duplicates: {manifest['summary']['files_skipped_duplicates']}")
    print(f"Files failed: {manifest['summary']['files_failed']}")
    print(f"Total rows: {manifest['summary']['total_rows']}")
    print(f"Total chunks: {manifest['summary']['total_chunks']}")
    print(f"Manifest saved: {output_path}")

    if manifest["summary"]["files_failed"] > 0:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
