"""
Generate a small synthetic recsys-style dataset as Parquet shards.

Output layout:
  <out>/recsys/train/part-00000.parquet
  <out>/recsys/train/part-00001.parquet
  <out>/recsys/valid/part-00000.parquet
  <out>/recsys/test/part-00000.parquet

Run:
  python examples/flight_recsys/make_sample_data.py --out examples/flight_recsys/data --rows 200000
"""

from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq


def _write_split(
    out_dir: Path,
    *,
    split: str,
    rows: int,
    shards: int,
    seed: int,
    extra_int_cols: int,
    compression: str,
    row_group_size: int,
) -> None:
    rng = np.random.default_rng(seed)
    split_dir = out_dir / "recsys" / split
    split_dir.mkdir(parents=True, exist_ok=True)

    rows_per_shard = max(1, rows // shards)
    for i in range(shards):
        n = rows_per_shard if i < shards - 1 else rows - rows_per_shard * (shards - 1)
        user_id = rng.integers(0, 250_000, size=n, dtype=np.int64)
        item_id = rng.integers(0, 2_000_000, size=n, dtype=np.int64)
        ts = rng.integers(1_700_000_000, 1_750_000_000, size=n, dtype=np.int64)  # epoch seconds-ish
        # "label" is a click/purchase indicator.
        label = (rng.random(n) < 0.02).astype(np.int8)
        # event_type as a string (common for recsys logs)
        event_type = rng.choice(np.array(["impression", "click", "purchase"], dtype=object), size=n, replace=True)

        cols = {
            "user_id": pa.array(user_id),
            "item_id": pa.array(item_id),
            "ts": pa.array(ts),
            "label": pa.array(label),
            "event_type": pa.array(event_type),
        }
        # Optional wide numeric payload for throughput benchmarking.
        for j in range(extra_int_cols):
            cols[f"f{j:04d}"] = pa.array(rng.integers(0, 1_000_000, size=n, dtype=np.int64))

        table = pa.table(cols)

        out_file = split_dir / f"part-{i:05d}.parquet"
        pq.write_table(
            table,
            out_file,
            compression=None if compression == "none" else compression,
            use_dictionary=True,
            data_page_size=1 << 20,
            row_group_size=row_group_size if row_group_size > 0 else None,
        )


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--out", type=Path, required=True, help="Output directory root.")
    p.add_argument("--rows", type=int, default=200_000)
    p.add_argument("--train-shards", type=int, default=4)
    p.add_argument("--valid-shards", type=int, default=1)
    p.add_argument("--test-shards", type=int, default=1)
    p.add_argument(
        "--extra-int-cols",
        type=int,
        default=0,
        help="Add N extra int64 columns (f0000..fNNNN) to widen payload for throughput tests.",
    )
    p.add_argument(
        "--compression",
        default="zstd",
        help="Parquet compression: zstd|snappy|gzip|brotli|lz4|none",
    )
    p.add_argument(
        "--row-group-size",
        type=int,
        default=0,
        help="Parquet row group size (rows). 0 lets pyarrow choose.",
    )
    p.add_argument("--seed", type=int, default=7)
    args = p.parse_args()

    args.out.mkdir(parents=True, exist_ok=True)
    _write_split(
        args.out,
        split="train",
        rows=args.rows,
        shards=args.train_shards,
        seed=args.seed + 1,
        extra_int_cols=args.extra_int_cols,
        compression=args.compression,
        row_group_size=args.row_group_size,
    )
    _write_split(
        args.out,
        split="valid",
        rows=max(1, args.rows // 10),
        shards=args.valid_shards,
        seed=args.seed + 2,
        extra_int_cols=args.extra_int_cols,
        compression=args.compression,
        row_group_size=args.row_group_size,
    )
    _write_split(
        args.out,
        split="test",
        rows=max(1, args.rows // 10),
        shards=args.test_shards,
        seed=args.seed + 3,
        extra_int_cols=args.extra_int_cols,
        compression=args.compression,
        row_group_size=args.row_group_size,
    )
    print(f"[data] wrote parquet shards under {(args.out / 'recsys').resolve()}")


if __name__ == "__main__":
    main()


