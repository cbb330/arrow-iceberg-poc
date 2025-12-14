## Handoff summary (Iceberg-over-Flight → idiomatic native server + Ray)

### Goal
Provide an **idiomatic Iceberg + Arrow Flight** “dataset API” that is:
- **Catalog-based** (no direct `metadata.json` paths)
- Streams **Arrow `RecordBatch`** over Flight using **server-minted tickets**
- **Consumable from Ray** via a standard “plan → tickets → parallel `do_get` → torch batches” pattern

---

### Current supported components (keep these)
- **Arrow-Iceberg Rust server**: `arrow_iceberg_flight_arrow55/src/main.rs`
  - Implements `get_flight_info(CMD)` → returns `FlightInfo` with endpoints whose tickets encode `{scan_id, task_id}`
  - Implements `do_get(ticket)` → streams Arrow IPC batches
  - Implements `do_action("CloseScan")` → deletes server-side scan state
  - Implements `list_actions()` → advertises `CloseScan`
  - Optional execution path: **DataFusion** via request field `df_target_partitions` (no fragmentation)
- **Bootstrap (PyIceberg SQL catalog, realistic files)**: `examples/flight_recsys/iceberg_bootstrap.py`
  - Produces Iceberg-managed Parquet with larger target file sizes and multiple row groups via `write.parquet.row-group-limit`
  - Uses **absolute paths** for catalog DB + warehouse so metadata is usable by `iceberg-rust`
  - Contains reusable function: `bootstrap_iceberg_sqlite_catalog_table(...)`
  - Patches SQLite schema for Rust compatibility: adds `iceberg_type` column if missing
- **Ray client (idiomatic)**: `examples/flight_recsys/arrow_iceberg_client_ray.py`
  - Calls `get_flight_info(CMD)` to fetch ticket bytes + `scan_id`
  - `ray.data.from_items(tickets)` → `map_batches(FlightFetcher)` (persistent `FlightClient` per worker) → preprocess → `iter_torch_batches`
  - Calls `CloseScan` best-effort in `finally`
- **Server load test**: `examples/flight_recsys/load_test_arrow_iceberg_flight.py`
  - Threaded benchmark: `get_flight_info(CMD)` → fan-out `do_get` → report MiB/s → `CloseScan`
  - Only remaining “knob”: `--df-target-partitions` for DataFusion execution path
- **Docs**: `examples/flight_recsys/README.md`
  - Focused on the supported native path only

---

### Server API contract (what clients rely on)
- **Plan step**: `get_flight_info(FlightDescriptor.for_command(<json bytes>))`
  - Request JSON fields (versioned):
    - `v=1`
    - `table_ident` (e.g. `default.recsys_bench_192_snappy_256m`)
    - `columns` (optional list)
    - `snapshot_id` (optional)
    - `batch_size` (Arrow batch size)
    - `data_file_concurrency` (server-side reader concurrency limit)
    - `df_target_partitions` (optional: enables DF execution path)
  - Response:
    - `FlightInfo.endpoint[]` contains minted `Ticket` bytes referencing `(scan_id, task_id)`
    - `FlightInfo.descriptor.command` includes JSON containing `scan_id` so clients can close it
- **Fetch step**: `do_get(ticket)` streams Arrow IPC `RecordBatch` messages matching `FlightInfo.schema`
- **Cleanup**: `do_action("CloseScan", {"scan_id": ...})` releases server-side scan state early (otherwise TTL cleanup applies)

**Server-held state per scan**: planned tasks + schema + Iceberg table handle + optional DataFusion execution plan/task ctx, stored in an in-memory map keyed by `scan_id` with TTL.

---

### Known quirks / caveats
- **SQLite catalog schema mismatch** between PyIceberg and `iceberg-catalog-sql` is handled by `patch_sqlite_catalog()` which adds `iceberg_type`.
- **Delete files**: native server currently constrains DF execution path to scans without deletes/predicates; correctness for MOR/delete-heavy tables is not guaranteed unless `iceberg-rust` applies deletes in the reader path.
- **Performance**: throughput is best tuned via **larger `batch_size`** and **client parallelism**; deliberate “fragmentation” (row groups / row ranges) was removed because it reduced MiB/s in local benchmarks.


