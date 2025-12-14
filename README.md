## Arrow + Iceberg over Flight (native server) — POC

This repo is a focused proof-of-concept for an **Iceberg + Arrow Flight “dataset API”**:
- **Catalog-based** (no direct `metadata.json` paths)
- Streams **Arrow `RecordBatch`** over Flight using **server-minted tickets**
- **Ray-friendly** “plan → tickets → parallel `do_get` → torch batches” pattern

### What’s included
- **Arrow-Iceberg Rust Flight server**: `arrow_iceberg_flight_arrow55/`
- **End-to-end example (bootstrap + ray client + load test)**: `examples/flight_recsys/`
- **Original handoff summary**: `docs/HANDOFF.md`

### Quickstart
Follow the step-by-step instructions in:

- `examples/flight_recsys/README.md`


