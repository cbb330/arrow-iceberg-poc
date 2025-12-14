"""
Threaded load test for the Arrow-Iceberg Flight server (iceberg-rust, Arrow 55).

It:
1) calls get_flight_info(CMD) with JSON (table_ident/columns/etc)
2) fans out do_get(ticket) across threads
3) measures throughput (MiB/s, rows/s)
4) calls CloseScan at the end (best-effort)
"""

from __future__ import annotations

import argparse
import json
import queue
import threading
import time
from dataclasses import dataclass
from typing import Any

import pyarrow as pa  # type: ignore
import pyarrow.flight as flight  # type: ignore


@dataclass
class WorkerStats:
    rows: int = 0
    bytes_: int = 0
    batches: int = 0
    errors: int = 0


def _safe_nbytes(batch: pa.RecordBatch) -> int:
    try:
        return batch.nbytes
    except Exception:
        return 0


def worker(
    flight_uri: str,
    tickets: list[flight.Ticket],
    start_idx: int,
    stop_at: float,
    stats_out: "queue.Queue[WorkerStats]",
) -> None:
    st = WorkerStats()
    try:
        client = flight.FlightClient(flight_uri)
        i = start_idx % len(tickets)
        while time.time() < stop_at:
            t = tickets[i]
            i = (i + 1) % len(tickets)
            try:
                reader = client.do_get(t)
                for chunk in reader:
                    b = chunk.data
                    st.rows += b.num_rows
                    st.bytes_ += _safe_nbytes(b)
                    st.batches += 1
            except Exception as e:
                if st.errors == 0:
                    print(f"First error: {e}")
                st.errors += 1
    finally:
        stats_out.put(st)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--flight-uri", required=True, help="e.g. grpc://127.0.0.1:8821")
    # metadata-location is no longer needed by the idiomatic server
    p.add_argument("--table-ident", required=True, help="e.g. default.recsys_events")
    p.add_argument(
        "--columns",
        default="user_id,item_id,ts,label",
        help="Comma-separated projection columns (numeric recommended for accurate nbytes)",
    )
    p.add_argument("--threads", type=int, default=32)
    p.add_argument("--duration-s", type=float, default=20.0)
    p.add_argument("--batch-size", type=int, default=65536)
    p.add_argument("--data-file-concurrency", type=int, default=16)
    # DataFusion execution (after Iceberg planning, before reading parquet). No extra fragmentation.
    p.add_argument("--df-target-partitions", type=int, default=0, help="If >0, use the DataFusion execution path (no extra scan fragmentation).")
    args = p.parse_args()

    cols = [c for c in args.columns.split(",") if c]

    client = flight.FlightClient(args.flight_uri)
    cmd: dict[str, Any] = {
        "v": 1,
        "table_ident": args.table_ident,
        "columns": cols,
        "batch_size": args.batch_size,
        "data_file_concurrency": args.data_file_concurrency,
    }
    if args.df_target_partitions and args.df_target_partitions > 0:
        cmd["df_target_partitions"] = args.df_target_partitions

    info = client.get_flight_info(
        flight.FlightDescriptor.for_command(json.dumps(cmd).encode("utf-8"))
    )
    scan_id = json.loads(info.descriptor.command.decode("utf-8"))["scan_id"]
    tickets = [ep.ticket for ep in info.endpoints]
    if not tickets:
        raise SystemExit("planned 0 endpoints")

    stop_at = time.time() + args.duration_s
    out_q: "queue.Queue[WorkerStats]" = queue.Queue()
    threads = [
        threading.Thread(
            # Each thread cycles the full ticket list; start offsets reduce lockstep contention.
            target=worker,
            args=(args.flight_uri, tickets, i, stop_at, out_q),
            daemon=True,
        )
        for i in range(args.threads)
    ]

    t0 = time.time()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    t1 = time.time()

    total = WorkerStats()
    while not out_q.empty():
        s = out_q.get_nowait()
        total.rows += s.rows
        total.bytes_ += s.bytes_
        total.batches += s.batches
        total.errors += s.errors

    dt = max(t1 - t0, 1e-9)
    mib = total.bytes_ / (1024 * 1024)
    print(
        f"duration_s={dt:.3f} endpoints={len(tickets)} threads={len(threads)} "
        f"rows={total.rows} batches={total.batches} errors={total.errors} "
        f"MiB={mib:.2f} MiB/s={mib/dt:.2f} rows/s={total.rows/dt:.2f}"
    )

    # Best-effort CloseScan
    try:
        client.do_action(
            flight.Action("CloseScan", json.dumps({"scan_id": scan_id}).encode("utf-8"))
        )
    except Exception:
        pass


if __name__ == "__main__":
    main()


