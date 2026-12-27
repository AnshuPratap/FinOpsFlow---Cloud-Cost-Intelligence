
from pathlib import Path
import argparse
import os
import tempfile

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from data_engineering.schema.focus_schema import (
    RAW_FOCUS_COLUMNS,
    RECORD_ORDINAL_COLUMN,
)
from data_engineering.utils.csv_utils import (
    count_csv_logical_records,
    count_parquet_records_independent,
    validate_csv_header,
)
from data_engineering.utils.manifest_utils import write_converter_manifest


def _ensure_distinct_paths(input_file: Path, output_file: Path) -> None:
    """Prevent overwriting the source file when input and output paths alias."""
    if input_file.resolve() == output_file.resolve():
        raise ValueError(
            "Input and output paths point to the same file; "
            "refusing to overwrite the input file."
        )

    if output_file.exists() and os.path.samefile(input_file, output_file):
        raise ValueError(
            "Input and output paths refer to the same file; "
            "refusing to overwrite the input file."
        )


def convert_csv_to_parquet(
    input_file,
    output_file,
    chunksize=100_000,
    include_record_ordinal=False,
    manifest_path=None,
):

    input_file = Path(input_file)
    output_file = Path(output_file)

    if not input_file.exists():
        raise FileNotFoundError(f"Input file not found: {input_file}")

    if chunksize <= 0:
        raise ValueError("Chunksize must be positive")

    _ensure_distinct_paths(input_file, output_file)
    if manifest_path is not None:
        _ensure_distinct_paths(input_file, Path(manifest_path))

    # Validate exact raw CSV header and count logical records independently.
    header_columns = validate_csv_header(
        input_file,
        expected_columns=RAW_FOCUS_COLUMNS,
    )
    logical_record_count = count_csv_logical_records(input_file)
    if logical_record_count == 0:
        raise ValueError("Input CSV contains no data")

    output_file.parent.mkdir(parents=True, exist_ok=True)

    temp_fd, temp_name = tempfile.mkstemp(
        prefix=f".{output_file.stem}.",
        suffix=".parquet.tmp",
        dir=output_file.parent
    )
    os.close(temp_fd)
    temp_path = Path(temp_name)

    writer = None
    total_rows = 0
    total_chunks = 0
    expected_columns = None
    next_ordinal = 1

    try:
        try:
            print("Starting large dataset conversion...")
            print(f"Input: {input_file}")
            print(f"Chunk size: {chunksize:,}")

            reader = pd.read_csv(
                input_file,
                compression="infer",
                chunksize=chunksize,
                dtype="string",
                keep_default_na=False,
                na_filter=False
            )

            for chunk in reader:

                current_columns = list(chunk.columns)

                if expected_columns is None:
                    expected_columns = current_columns

                elif current_columns != expected_columns:
                    raise ValueError(
                        "Column names or order changed between chunks"
                    )

                if include_record_ordinal:
                    chunk_len = len(chunk)
                    ordinals = list(range(next_ordinal, next_ordinal + chunk_len))
                    next_ordinal += chunk_len
                    chunk[RECORD_ORDINAL_COLUMN] = pd.Series(
                        ordinals,
                        index=chunk.index,
                        dtype="int64",
                    )

                table = pa.Table.from_pandas(
                    chunk,
                    preserve_index=False
                )

                if writer is None:
                    writer = pq.ParquetWriter(
                        temp_path,
                        table.schema,
                        compression="snappy"
                    )

                writer.write_table(table)

                total_rows += len(chunk)
                total_chunks += 1

                print(
                    f"Processed chunk {total_chunks}: "
                    f"{len(chunk):,} rows | "
                    f"Total: {total_rows:,} rows"
                )

            if writer is None or total_rows == 0:
                raise ValueError("Input CSV contains no data")
        finally:
            if writer is not None:
                writer.close()
                writer = None

        if total_rows != logical_record_count:
            raise RuntimeError(
                f"Logical record count mismatch: csv_reader={logical_record_count}, "
                f"pandas_chunks={total_rows}"
            )

        staged_count = count_parquet_records_independent(temp_path)
        if staged_count != logical_record_count:
            raise RuntimeError("Parquet row count verification failed")

        expected_col_count = (
            len(RAW_FOCUS_COLUMNS) + 1
            if include_record_ordinal
            else len(RAW_FOCUS_COLUMNS)
        )
        with pq.ParquetFile(temp_path) as staged_parquet:
            if len(staged_parquet.schema.names) != expected_col_count:
                raise RuntimeError(
                    f"Expected {expected_col_count} columns, "
                    f"found {len(staged_parquet.schema.names)}"
                )

        os.replace(temp_path, output_file)
    finally:
        if temp_path.exists():
            temp_path.unlink()

    published_count = count_parquet_records_independent(output_file)
    if published_count != logical_record_count:
        raise RuntimeError("Published Parquet row count verification failed")

    with pq.ParquetFile(output_file) as parquet_file:
        column_count = len(parquet_file.schema.names)

    if manifest_path is not None:
        write_converter_manifest(
            manifest_path=Path(manifest_path),
            source_file=input_file,
            artifact_file=output_file,
            logical_record_count=logical_record_count,
            header_columns=header_columns,
        )

    print("\nCONVERSION COMPLETED SUCCESSFULLY")
    print("----------------------------------")
    print(f"Total rows: {total_rows:,}")
    print(f"Total chunks: {total_chunks}")
    print(f"Total columns: {column_count}")
    print(f"Output file: {output_file}")
    print(f"Output size: {output_file.stat().st_size:,} bytes")


def main():

    parser = argparse.ArgumentParser(
        description="Convert large compressed CSV to Parquet"
    )

    parser.add_argument("--input", required=True)
    parser.add_argument(
        "--output",
        default="data/processed/focus_data_raw.parquet"
    )
    parser.add_argument(
        "--chunksize",
        type=int,
        default=100_000
    )
    parser.add_argument(
        "--include-record-ordinal",
        action="store_true",
        help="Include deterministic 1-based int64 _record_ordinal column"
    )
    parser.add_argument(
        "--manifest",
        default=None,
        help="Optional output path for unified converter manifest JSON"
    )

    args = parser.parse_args()

    convert_csv_to_parquet(
        args.input,
        args.output,
        args.chunksize,
        include_record_ordinal=args.include_record_ordinal,
        manifest_path=args.manifest,
    )


if __name__ == "__main__":
    main()
