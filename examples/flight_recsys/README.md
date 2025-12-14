## Arrow Flight + Ray + Iceberg (native server)

This example gives you:
- **Bootstrap**: create an Iceberg table in a local SQLite catalog using `pyiceberg`.
- **Server (native)**: Rust + `iceberg-rust` + Arrow Flight that loads the table from the **catalog** (no metadata.json paths) and streams Arrow RecordBatches.
- **Client (Ray)**: an idiomatic Ray Data ingest pipeline that plans tickets via `get_flight_info(CMD)` and fetches them in parallel via `do_get(ticket)`.
- **Load test**: thread-based throughput runner against the native server.

### Setup

Create a virtualenv and install deps:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r examples/flight_recsys/requirements.txt
```

### 1) Generate sample Parquet shards

```bash
python examples/flight_recsys/make_sample_data.py --out examples/flight_recsys/data --rows 200000
```

This writes:
- `examples/flight_recsys/data/recsys/train/part-*.parquet`
- `examples/flight_recsys/data/recsys/valid/part-*.parquet`
- `examples/flight_recsys/data/recsys/test/part-*.parquet`

---

## Bootstrap a local Iceberg table (SQLite catalog)

First generate sample Parquet, then ingest into an Iceberg table:

```bash
python examples/flight_recsys/make_sample_data.py --out examples/flight_recsys/data --rows 200000
python examples/flight_recsys/iceberg_bootstrap.py \
  --table default.recsys_events \
  --source examples/flight_recsys/data/recsys/train \
  --catalog-db examples/flight_recsys/catalog_abs.db \
  --warehouse examples/flight_recsys/warehouse_abs
```

Note: `iceberg_bootstrap.py` now uses **absolute paths** for the catalog DB + warehouse so the resulting Iceberg
metadata/manifests are usable from native runtimes (e.g. iceberg-rust).

### 2) Start the Arrow-Iceberg Flight server

```bash
cd arrow_iceberg_flight_arrow55
cargo build --release

export RUST_LOG=info
./target/release/arrow_iceberg_flight_arrow55 \
  --host 127.0.0.1 \
  --port 8821 \
  --catalog-url "sqlite://$(pwd)/../examples/flight_recsys/catalog_abs.db" \
  --warehouse "$(pwd)/../examples/flight_recsys/warehouse_abs"
```

### 3) Run the Ray client

```bash
source .venv/bin/activate
python examples/flight_recsys/arrow_iceberg_client_ray.py \
  --flight-uri grpc://127.0.0.1:8821 \
  --table-ident default.recsys_events \
  --columns user_id,item_id,ts,label \
  --concurrency 8
```

---

## Load test (Arrow-Iceberg-over-Flight)

Start the native server in one terminal, then run the load test in another:

```bash
source .venv/bin/activate
python examples/flight_recsys/load_test_arrow_iceberg_flight.py \
  --flight-uri grpc://127.0.0.1:8821 \
  --table-ident default.recsys_events \
  --columns "user_id,item_id,ts,label" \
  --threads 32 \
  --duration-s 20 \
  --batch-size 262144
```

