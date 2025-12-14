"""
Idiomatic Ray Data client for the Arrow-Iceberg Flight server (Rust + iceberg-rust, Arrow 55).

Contract:
- Client calls `get_flight_info(CMD)` with a JSON request describing the *logical* Iceberg table scan.
- Server returns a `FlightInfo` with one opaque endpoint ticket per planned task.
- Ray distributes those tickets and calls `do_get(ticket)` in parallel, streaming Arrow RecordBatches.
- Client should call `do_action("CloseScan", {"scan_id": ...})` to release server-side scan state.

Run (after starting the native server):

  source .venv/bin/activate
  python examples/flight_recsys/arrow_iceberg_client_ray.py \\
    --flight-uri grpc://127.0.0.1:8821 \\
    --table-ident default.recsys_bench_192_snappy \\
    --columns user_id,item_id,ts,label \\
    --concurrency 8 \\
    --torch-batch-size 4096
"""

from __future__ import annotations

import argparse
import json
import zlib
from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import numpy as np
import pyarrow as pa
import pyarrow.flight as flight
import ray
import torch


def _stable_int_hash(s: str, *, modulo: int = 1000) -> int:
    # Python's built-in hash is salted per process; use crc32 for stable hashing.
    return int(zlib.crc32(s.encode("utf-8")) % modulo)


def _parse_scan_id(info: flight.FlightInfo) -> str:
    # Native server encodes scan_id in FlightInfo.descriptor.command as JSON.
    if info.descriptor is None:
        return ""
    cmd = info.descriptor.command
    if not cmd:
        return ""
    try:
        obj = json.loads(cmd.decode("utf-8"))
        return str(obj.get("scan_id") or "")
    except Exception:
        return ""


def plan_tickets(
    *,
    flight_uri: str,
    table_ident: str,
    columns: Optional[Sequence[str]],
    snapshot_id: Optional[int],
    batch_size: int,
    data_file_concurrency: int,
    df_target_partitions: int,
) -> Tuple[str, List[bytes]]:
    """
    Returns (scan_id, ticket_bytes_list).
    """
    client = flight.FlightClient(flight_uri)
    cmd: Dict[str, Any] = {
        "v": 1,
        "table_ident": table_ident,
        "columns": list(columns) if columns else None,
        "snapshot_id": snapshot_id,
        "batch_size": int(batch_size),
        "data_file_concurrency": int(data_file_concurrency),
    }
    if df_target_partitions and df_target_partitions > 0:
        cmd["df_target_partitions"] = int(df_target_partitions)

    info = client.get_flight_info(
        flight.FlightDescriptor.for_command(json.dumps(cmd, separators=(",", ":")).encode("utf-8"))
    )
    scan_id = _parse_scan_id(info)
    if not scan_id:
        raise RuntimeError("Server did not return scan_id in FlightInfo descriptor; cannot CloseScan.")

    tickets: List[bytes] = []
    for ep in info.endpoints:
        if ep.ticket is None:
            continue
        tickets.append(bytes(ep.ticket.ticket))

    return scan_id, tickets


def close_scan(*, flight_uri: str, scan_id: str) -> None:
    client = flight.FlightClient(flight_uri)
    body = json.dumps({"scan_id": scan_id}, separators=(",", ":")).encode("utf-8")
    list(client.do_action(flight.Action("CloseScan", body)))


def _iter_ticket_bytes(batch: Any) -> Iterable[bytes]:
    """
    Extract ticket bytes from a Ray batch produced by `ray.data.from_items([...])`.

    Depending on Ray settings, `batch` can be:
    - pandas.DataFrame (column "item")
    - dict-like (key "item")
    - pyarrow.Table (column "item")
    """
    if isinstance(batch, pa.Table):
        col = batch.column("item")
        # For binary columns, to_pylist() yields python bytes.
        for v in col.to_pylist():
            yield bytes(v)
        return

    if isinstance(batch, dict):
        items = batch.get("item", [])
        for v in items:
            yield bytes(v)
        return

    # pandas.DataFrame-like
    if hasattr(batch, "__getitem__"):
        try:
            items = batch["item"]
            if hasattr(items, "tolist"):
                for v in items.tolist():
                    yield bytes(v)
                return
        except Exception:
            pass

    raise TypeError(f"Unsupported Ray batch type for ticket extraction: {type(batch)!r}")


@dataclass
class FlightFetcher:
    """
    Callable used in Ray tasks. Keeps a persistent Flight client per worker process.
    """

    flight_uri: str

    def __post_init__(self) -> None:
        self._client: Optional[flight.FlightClient] = None

    def _get_client(self) -> flight.FlightClient:
        if self._client is None:
            self._client = flight.FlightClient(self.flight_uri)
        return self._client

    def __call__(self, batch: Any) -> pa.Table:
        client = self._get_client()
        tables: List[pa.Table] = []
        for ticket_bytes in _iter_ticket_bytes(batch):
            reader = client.do_get(flight.Ticket(ticket_bytes))
            batches = [chunk.data for chunk in reader]
            if batches:
                tables.append(pa.Table.from_batches(batches))
        if not tables:
            return pa.table({})
        return pa.concat_tables(tables, promote_options="none")


def preprocess_numpy(batch: Dict[str, np.ndarray]) -> Dict[str, np.ndarray]:
    """
    Minimal, model-friendly conversions:
    - cast ids/timestamps to int64 (fill NaNs -> -1)
    - cast label -> float32
    - if event_type is present, encode to a stable int32 id
    """

    out: Dict[str, np.ndarray] = {}

    def _as_int64(x: np.ndarray) -> np.ndarray:
        if x.dtype == np.int64:
            return x
        if np.issubdtype(x.dtype, np.floating):
            x = np.nan_to_num(x, nan=-1)
        return x.astype(np.int64, copy=False)

    for k in ("user_id", "item_id", "ts"):
        if k in batch:
            out[k] = _as_int64(batch[k])

    if "label" in batch:
        out["label"] = batch["label"].astype(np.float32, copy=False)

    if "event_type" in batch:
        col = batch["event_type"]
        if col.dtype == object:
            vals = [("" if v is None else str(v)) for v in col.tolist()]
        else:
            vals = [str(v) for v in col.tolist()]
        out["event_type_id"] = np.asarray([_stable_int_hash(v) for v in vals], dtype=np.int32)

    return out


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--flight-uri", required=True, help="e.g. grpc://127.0.0.1:8821")
    p.add_argument("--table-ident", required=True, help="e.g. default.recsys_bench_192_snappy")
    p.add_argument("--columns", default="user_id,item_id,ts,label", help="Comma-separated projection columns")
    p.add_argument("--snapshot-id", type=int, default=0, help="Optional snapshot id (0 means unset)")
    p.add_argument("--batch-size", type=int, default=262_144, help="Rows per Arrow RecordBatch on the wire")
    p.add_argument("--data-file-concurrency", type=int, default=16, help="Server-side file read concurrency limit")
    p.add_argument("--df-target-partitions", type=int, default=0, help="If >0, use DataFusion execution path")

    p.add_argument("--concurrency", type=int, default=8, help="Concurrent Ray tasks doing Flight fetches")
    p.add_argument("--fetch-batch-size", type=int, default=1, help="Tickets per Ray fetch task")
    p.add_argument("--torch-batch-size", type=int, default=4096, help="Rows per batch emitted to torch")
    p.add_argument("--device", default="cpu", help='cpu, cuda, or cuda:0')
    args = p.parse_args()

    columns = [c for c in args.columns.split(",") if c]
    snapshot_id = None if not args.snapshot_id else int(args.snapshot_id)

    scan_id, tickets = plan_tickets(
        flight_uri=args.flight_uri,
        table_ident=args.table_ident,
        columns=columns,
        snapshot_id=snapshot_id,
        batch_size=args.batch_size,
        data_file_concurrency=args.data_file_concurrency,
        df_target_partitions=args.df_target_partitions,
    )
    if not tickets:
        raise SystemExit("planned 0 endpoints (table empty, or scan planned no files)")

    ray.init(ignore_reinit_error=True)
    ds = ray.data.from_items(tickets)
    ds = ds.map_batches(
        FlightFetcher(args.flight_uri),
        batch_size=args.fetch_batch_size,
        concurrency=args.concurrency,
        batch_format="pyarrow",
        zero_copy_batch=True,
    )
    ds = ds.map_batches(preprocess_numpy, batch_format="numpy", zero_copy_batch=True)

    device = torch.device(args.device)
    total_rows = 0
    try:
        iterator = ds.iter_torch_batches(
            batch_size=args.torch_batch_size,
            dtypes={
                "user_id": torch.int64,
                "item_id": torch.int64,
                "ts": torch.int64,
                "label": torch.float32,
                # event_type_id is optional (only present if projected)
                "event_type_id": torch.int32,
            },
            device=str(device),
        )

        for i, batch in enumerate(iterator):
            # batch is already on the target device
            total_rows += int(batch["user_id"].shape[0]) if "user_id" in batch else 0
            if i == 0:
                print("[torch] first batch tensors:")
                for k, t in batch.items():
                    print(f"  - {k}: shape={tuple(t.shape)} dtype={t.dtype} device={t.device}")
            if i >= 10:
                break
    finally:
        try:
            close_scan(flight_uri=args.flight_uri, scan_id=scan_id)
            print(f"[flight] closed scan_id={scan_id}")
        except Exception as e:
            print(f"[flight] failed to close scan_id={scan_id}: {e}")

    print(f"[done] emitted ~{total_rows} rows as PyTorch-ready tensors (sampled up to 11 batches)")


if __name__ == "__main__":
    main()


