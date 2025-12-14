"""
Bootstrap a local Iceberg SQL (SQLite) catalog + table from the sample Parquet data.

This is only to make the Iceberg Flight demo runnable locally.

It creates:
- a SQL catalog db at --catalog-db (sqlite:///...)
- a warehouse directory at --warehouse
- a namespace + table
- appends Parquet shards into the Iceberg table (materializing into Iceberg-managed data files)

Run:
  python examples/flight_recsys/make_sample_data.py --out examples/flight_recsys/data --rows 200000
  python examples/flight_recsys/iceberg_bootstrap.py --table default.recsys_events --source examples/flight_recsys/data/recsys/train \\
    --catalog-db examples/flight_recsys/catalog_abs.db --warehouse examples/flight_recsys/warehouse_abs
"""

from __future__ import annotations

import argparse
import sqlite3
from pathlib import Path

import pyarrow as pa  # type: ignore
import pyarrow.parquet as pq  # type: ignore
from pyiceberg.catalog import load_catalog  # type: ignore


def patch_sqlite_catalog(db_path: Path) -> None:
    """
    Patches the SQLite catalog created by PyIceberg to match the schema expected by iceberg-rust/sqlx.
    Specifically, adds the 'iceberg_type' column to 'iceberg_tables' if it doesn't exist.
    """
    if not db_path.exists():
        return
        
    print(f"[bootstrap] Patching SQLite catalog at {db_path}...")
    conn = sqlite3.connect(db_path)
    try:
        cursor = conn.cursor()
        # Check if column exists
        cursor.execute("PRAGMA table_info(iceberg_tables)")
        columns = [info[1] for info in cursor.fetchall()]
        
        if "iceberg_type" not in columns:
            print("[bootstrap] Adding missing 'iceberg_type' column to 'iceberg_tables'...")
            cursor.execute("ALTER TABLE iceberg_tables ADD COLUMN iceberg_type VARCHAR(255)")
            conn.commit()
            print("[bootstrap] Patch applied successfully.")
        else:
            print("[bootstrap] 'iceberg_type' column already exists.")
    except Exception as e:
        print(f"[bootstrap] Error patching SQLite catalog: {e}")
    finally:
        conn.close()


def bootstrap_iceberg_sqlite_catalog_table(
    *,
    table_ident: str,
    source: Path,
    catalog_db: Path,
    warehouse: Path,
    limit_files: int = 0,
    recreate_table: bool = False,
    write_parquet_codec: str = "zstd",
    target_file_mib: int = 256,
    row_group_rows: int = 65_536,
    append_batch_mib: int = 0,
    patch_catalog_for_rust: bool = True,
) -> None:
    """
    Create (or recreate) an Iceberg table in a PyIceberg SQL (SQLite) catalog, and append Parquet shards.

    This is a local-demo helper that intentionally uses absolute paths for catalog + warehouse so the
    resulting metadata/manifests are consumable by non-Python runtimes (e.g. iceberg-rust).
    """
    source = source.resolve()
    if not source.exists():
        raise FileNotFoundError(f"source dir not found: {source}")

    catalog_db = catalog_db.resolve()
    warehouse = warehouse.resolve()

    catalog = load_catalog(
        "default",
        type="sql",
        uri=f"sqlite:///{catalog_db.as_posix()}",
        warehouse=warehouse.as_posix(),
    )

    namespace, _, _ = table_ident.rpartition(".")
    if not namespace:
        raise ValueError("table_ident must include namespace, e.g. default.my_table")

    try:
        catalog.create_namespace(namespace)
    except Exception:
        pass

    files = sorted([p for p in source.rglob("*.parquet") if p.is_file()])
    if not files:
        raise FileNotFoundError(f"no parquet files under {source}")
    if limit_files and limit_files > 0:
        files = files[:limit_files]

    arrow_schema = pq.read_schema(files[0])

    # Create / recreate table
    try:
        if recreate_table:
            raise Exception("recreate")
        table = catalog.load_table(table_ident)
        print(f"[bootstrap] table exists: {table_ident} (recreate_table={recreate_table})")
    except Exception:
        if recreate_table:
            try:
                catalog.drop_table(table_ident)
                print(f"[bootstrap] dropped table: {table_ident}")
            except Exception:
                pass

        target_file_bytes = int(target_file_mib) * 1024 * 1024
        props = {
            "write.parquet.compression-codec": str(write_parquet_codec),
            # Encourage realistic large data files (helps downstream scan fragmentation experiments)
            "write.target-file-size-bytes": str(target_file_bytes),
            # pyiceberg controls row groups via row count (writer.write(..., row_group_size=...))
            "write.parquet.row-group-limit": str(int(row_group_rows)),
        }
        table = catalog.create_table(table_ident, schema=arrow_schema, properties=props)
        print(f"[bootstrap] created table: {table_ident} (target_file_mib={target_file_mib})")

    # Append data. This will write Iceberg-managed parquet files into the warehouse.
    target_file_bytes = int(target_file_mib) * 1024 * 1024
    append_batch_bytes = (
        int(append_batch_mib) * 1024 * 1024 if append_batch_mib and append_batch_mib > 0 else target_file_bytes
    )

    total_rows = 0
    buf_batches: list[pa.RecordBatch] = []
    buf_bytes = 0
    appended_batches = 0

    def flush() -> None:
        nonlocal total_rows, buf_batches, buf_bytes, appended_batches
        if not buf_batches:
            return
        t = pa.Table.from_batches(buf_batches)
        table.append(t)
        total_rows += t.num_rows
        appended_batches += 1
        print(
            f"[bootstrap] {table_ident}: appended batch={appended_batches} rows={t.num_rows} approx_uncompressed_mib={t.nbytes/1024/1024:.1f}"
        )
        buf_batches = []
        buf_bytes = 0

    for fp in files:
        pf = pq.ParquetFile(fp)
        for b in pf.iter_batches(batch_size=int(row_group_rows)):
            buf_batches.append(b)
            buf_bytes += b.nbytes
            if buf_bytes >= append_batch_bytes:
                flush()
    flush()

    print(
        f"[bootstrap] {table_ident}: done source_files={len(files)} append_batches={appended_batches} total_rows={total_rows}"
    )

    if patch_catalog_for_rust:
        patch_sqlite_catalog(catalog_db)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument(
        "--table",
        help="Iceberg identifier: <namespace>.<table> (ignored if --table-base/--sizes-mib is used)",
    )
    p.add_argument(
        "--table-base",
        default="",
        help="Base Iceberg identifier: <namespace>.<base>. When set with --sizes-mib, creates <base>_<size>m tables.",
    )
    p.add_argument(
        "--sizes-mib",
        default="",
        help="Comma-separated list of target file sizes in MiB. Example: 256,512. Requires --table-base.",
    )
    p.add_argument("--source", type=Path, required=True, help="Directory containing source Parquet shards.")
    p.add_argument(
        "--catalog-db",
        default="examples/flight_recsys/catalog_abs.db",
        help="SQLite db path for sql catalog (resolved to an absolute path before creating the catalog).",
    )
    p.add_argument(
        "--warehouse",
        default="examples/flight_recsys/warehouse_abs",
        help="Warehouse directory for table data/metadata (resolved to an absolute path before creating the catalog).",
    )
    p.add_argument("--limit-files", type=int, default=0, help="If >0, only ingest the first N Parquet files.")
    p.add_argument("--recreate-table", action="store_true", help="If set, drop and recreate the Iceberg table.")
    p.add_argument(
        "--write-parquet-codec",
        default="zstd",
        help="Iceberg write.parquet.compression-codec (e.g. zstd|snappy|gzip|brotli|lz4|none)",
    )
    p.add_argument(
        "--target-file-mib",
        type=int,
        default=256,
        help="Target Iceberg data file size in MiB (sets write.target-file-size-bytes).",
    )
    p.add_argument(
        "--row-group-mib",
        type=int,
        default=128,
        help=(
            "DEPRECATED/NO-OP for current pyiceberg writer: write.parquet.row-group-size-bytes is not implemented. "
            "Use --row-group-rows instead."
        ),
    )
    p.add_argument(
        "--row-group-rows",
        type=int,
        default=65536,
        help=(
            "Row group size in rows for the *source ingest batching* (we stream source parquet as "
            "RecordBatches of this size, which pyiceberg will typically write as multiple row groups "
            "per output file)."
        ),
    )
    p.add_argument(
        "--append-batch-mib",
        type=int,
        default=0,
        help="Approx MiB of Arrow data to accumulate per append() call. 0 defaults to --target-file-mib.",
    )
    args = p.parse_args()

    source = args.source
    if not source.exists():
        raise SystemExit(f"source dir not found: {source}")

    # IMPORTANT: Use absolute paths so Iceberg metadata/manifests store absolute file locations.
    # This is required for non-Python runtimes (e.g., iceberg-rust) that expect absolute URIs/paths.
    catalog_db = Path(args.catalog_db).resolve()
    warehouse = Path(args.warehouse).resolve()

    def parse_tables() -> list[tuple[str, int]]:
        """
        Returns a list of (table_ident, target_file_mib) to create.
        """
        if args.sizes_mib:
            if not args.table_base:
                raise SystemExit("--sizes-mib requires --table-base")
            sizes = [int(x.strip()) for x in args.sizes_mib.split(",") if x.strip()]
            if not sizes:
                raise SystemExit("--sizes-mib provided but no sizes parsed")
            out: list[tuple[str, int]] = []
            for s in sizes:
                out.append((f"{args.table_base}_{s}m", s))
            return out
        if not args.table:
            raise SystemExit("Must pass either --table or (--table-base and --sizes-mib)")
        return [(args.table, int(args.target_file_mib))]

    tables_to_create = parse_tables()
    for table_ident, target_file_mib in tables_to_create:
        bootstrap_iceberg_sqlite_catalog_table(
            table_ident=table_ident,
            source=source,
            catalog_db=catalog_db,
            warehouse=warehouse,
            limit_files=int(args.limit_files),
            recreate_table=bool(args.recreate_table),
            write_parquet_codec=str(args.write_parquet_codec),
            target_file_mib=int(target_file_mib),
            row_group_rows=int(args.row_group_rows),
            append_batch_mib=int(args.append_batch_mib),
            patch_catalog_for_rust=True,
        )


if __name__ == "__main__":
    main()


