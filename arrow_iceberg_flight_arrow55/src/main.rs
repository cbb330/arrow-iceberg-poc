use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Context as _;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::flight_descriptor::DescriptorType;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo,
    HandshakeRequest, HandshakeResponse, PutResult, SchemaAsIpc, SchemaResult, Ticket,
};
use futures::{StreamExt, TryStreamExt};
use iceberg::Catalog;
use iceberg::io::FileIO;
use iceberg::spec::{prune_columns, Schema, Type};
use iceberg::table::Table;
use iceberg::TableIdent;
use iceberg_catalog_sql::SqlCatalog;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use tonic::transport::Server;
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

// DataFusion (used after Iceberg planning, before reading parquet)
use chrono::Utc;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
use datafusion_datasource::source::DataSourceExec;
use datafusion_datasource::PartitionedFile;
use datafusion_datasource_parquet::source::ParquetSource;
use datafusion_execution::object_store::ObjectStoreUrl;
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::ExecutionPlanProperties;
use object_store::path::Path as ObjectStorePath;
use object_store::ObjectMeta;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TableRequestV1 {
    v: i32,
    // Logical table identifier, e.g. "default.recsys_events"
    table_ident: String,
    // Optional projection column names
    columns: Option<Vec<String>>,
    // Optional snapshot id
    snapshot_id: Option<i64>,
    // Batch size for Arrow reader
    batch_size: Option<usize>,
    // Max concurrent data files in ArrowReader
    data_file_concurrency: Option<usize>,
    // ---- DataFusion knobs (optional) ----
    // If set, DataFusion will be used *after Iceberg planning* (plan_files) to execute the Parquet
    // scan plan (no extra fragmentation). Useful for benchmarking/tuning.
    df_target_partitions: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TicketV1 {
    v: i32,
    scan_id: String,
    task_id: usize,
}

#[derive(Debug, Clone)]
enum PlannedGet {
    IcebergTask {
        task: iceberg::scan::FileScanTask,
        batch_size: Option<usize>,
    },
    DataFusionPartition {
        partition: usize,
    },
}

#[derive(Debug, Clone)]
struct ScanState {
    expires_at_s: u64,
    table: Table,
    planned: Vec<PlannedGet>,
    arrow_schema: Arc<arrow::datatypes::Schema>,
    // Present only when DataFusion is used for this scan
    df_exec: Option<Arc<dyn ExecutionPlan>>,
    df_task_ctx: Option<Arc<datafusion_execution::TaskContext>>,
}

#[derive(Clone)]
struct IcebergFlightServer {
    location: String,
    scan_ttl_s: u64,
    catalog: Arc<dyn Catalog>,
    scans: Arc<parking_lot::Mutex<HashMap<String, ScanState>>>,
}

impl IcebergFlightServer {
    fn now_s() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
    }

    fn cleanup(&self) {
        let now = Self::now_s();
        self.scans.lock().retain(|_, st| st.expires_at_s > now);
    }
    // Intentionally no row-group or row-range fragmentation helpers in the native server.
    // Benchmarking showed the extra endpoints/coordination overhead reduced throughput locally.
}

#[tonic::async_trait]
impl FlightService for IcebergFlightServer {
    type HandshakeStream = futures::stream::BoxStream<'static, Result<HandshakeResponse, Status>>;
    type ListFlightsStream = futures::stream::BoxStream<'static, Result<FlightInfo, Status>>;
    type DoGetStream = futures::stream::BoxStream<'static, Result<FlightData, Status>>;
    type DoPutStream = futures::stream::BoxStream<'static, Result<PutResult, Status>>;
    type DoActionStream = futures::stream::BoxStream<'static, Result<arrow_flight::Result, Status>>;
    type ListActionsStream = futures::stream::BoxStream<'static, Result<ActionType, Status>>;
    type DoExchangeStream = futures::stream::BoxStream<'static, Result<FlightData, Status>>;

    async fn get_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.cleanup();

        let descriptor = request.into_inner();
        if descriptor.r#type != DescriptorType::Cmd as i32 || descriptor.cmd.is_empty() {
            return Err(Status::invalid_argument(
                "Expected CMD FlightDescriptor with JSON command",
            ));
        }

        let req: TableRequestV1 = serde_json::from_slice(&descriptor.cmd)
            .map_err(|e| Status::invalid_argument(format!("Bad command JSON: {e}")))?;
        if req.v != 1 {
            return Err(Status::invalid_argument("Unsupported request version"));
        }
        let table_ident = TableIdent::from_strs(req.table_ident.split('.'))
            .map_err(|e| Status::invalid_argument(format!("Bad table_ident: {e:?}")))?;

        let table = self
            .catalog
            .load_table(&table_ident)
            .await
            .map_err(|e| Status::internal(format!("catalog.load_table failed: {e:?}")))?;

        let mut scan_builder = match req.snapshot_id {
            Some(id) => table.scan().snapshot_id(id),
            None => table.scan(),
        };
        scan_builder = if let Some(cols) = &req.columns {
            scan_builder.select(cols.clone())
        } else {
            scan_builder.select_all()
        };
        if let Some(bs) = req.batch_size {
            scan_builder = scan_builder.with_batch_size(Some(bs));
        }
        if let Some(limit) = req.data_file_concurrency {
            scan_builder = scan_builder.with_data_file_concurrency_limit(limit);
        }

        let scan = scan_builder
            .build()
            .map_err(|e| Status::internal(format!("scan.build failed: {e:?}")))?;

        let tasks: Vec<iceberg::scan::FileScanTask> = scan
            .plan_files()
            .await
            .map_err(|e| Status::internal(format!("plan_files failed: {e:?}")))?
            .try_collect()
            .await
            .map_err(|e| Status::internal(format!("collect tasks failed: {e:?}")))?;

        if tasks.is_empty() {
            return Err(Status::invalid_argument("Scan planned 0 tasks"));
        }

        // Derive Arrow schema from the first task's projected schema.
        // We use Iceberg's `prune_columns` to correctly handle nested field projection
        // before converting to Arrow.
        let t0 = tasks.first().ok_or_else(|| Status::internal("No tasks found"))?;

        let projected_iceberg_schema = if !t0.project_field_ids.is_empty() {
            let field_ids: HashSet<i32> = t0.project_field_ids.iter().cloned().collect();
            let struct_type =
                prune_columns(&t0.schema(), field_ids, false)
                    .map_err(|e| Status::internal(format!("prune_columns failed: {e:?}")))?;

            match struct_type {
                Type::Struct(s) => Schema::builder()
                    .with_fields(s.fields().to_vec())
                    .build()
                    .map_err(|e| Status::internal(format!("Schema build failed: {e:?}")))?,
                _ => return Err(Status::internal("prune_columns returned non-struct type")),
            }
        } else {
            (*t0.schema()).clone()
        };

        let arrow_schema = Arc::new(
            iceberg::arrow::schema_to_arrow_schema(&projected_iceberg_schema)
                .map_err(|e| Status::internal(format!("schema_to_arrow_schema failed: {e:?}")))?,
        );

        // Optional: route the planned file list through DataFusion *after Iceberg planning* (plan_files).
        // This does not change Iceberg planning semantics; it only changes execution.
        let use_datafusion = req.df_target_partitions.is_some();
        log::info!(
            "[get_flight_info] use_datafusion={} df_target_partitions={:?}",
            use_datafusion,
            req.df_target_partitions
        );

        let mut planned: Vec<PlannedGet> = vec![];
        let mut df_exec: Option<Arc<dyn ExecutionPlan>> = None;
        let mut df_task_ctx: Option<Arc<datafusion_execution::TaskContext>> = None;

        if use_datafusion {
            // For now, only allow scans without deletes/predicates (same constraint as our manual splitting paths).
            if !tasks.iter().all(|t| t.deletes.is_empty() && t.predicate.is_none()) {
                return Err(Status::invalid_argument(
                    "DataFusion splitting currently only supports scans without delete files and without predicates",
                ));
            }

            // Build file groups from Iceberg planned tasks (1 file group per file, no extra fragmentation).
            let mut file_groups: Vec<FileGroup> = Vec::with_capacity(tasks.len());
            for t in &tasks {
                let location =
                    ObjectStorePath::from_filesystem_path(&t.data_file_path).map_err(|e| {
                        Status::internal(format!(
                            "ObjectStorePath::from_filesystem_path failed for {}: {e:?}",
                            t.data_file_path
                        ))
                    })?;

                // Iceberg's FileScanTask.length is typically the file size, but some writers/catalogs
                // may not populate it.
                let file_size = std::fs::metadata(&t.data_file_path)
                    .map(|m| m.len())
                    .unwrap_or_else(|_| t.length as u64);

                let obj_meta = ObjectMeta {
                    location,
                    last_modified: Utc::now(),
                    size: file_size,
                    e_tag: None,
                    version: None,
                };
                let pf = PartitionedFile {
                    object_meta: obj_meta,
                    partition_values: vec![],
                    range: None,
                    statistics: None,
                    extensions: None,
                    metadata_size_hint: None,
                };
                file_groups.push(FileGroup::new(vec![pf]));
            }
            log::info!(
                "[get_flight_info] df file_groups_len={} (tasks_len={})",
                file_groups.len(),
                tasks.len()
            );

            let df_target_partitions = req
                .df_target_partitions
                .or(req.data_file_concurrency)
                .unwrap_or(16);

            // Keep SessionConfig target_partitions for downstream operators; scan partitioning is driven by file_groups.
            let df_session_cfg = SessionConfig::new()
                .with_batch_size(req.batch_size.unwrap_or(65536))
                .with_target_partitions(std::cmp::max(1, df_target_partitions));
            let df_ctx = SessionContext::new_with_config(df_session_cfg);
            let task_ctx = df_ctx.task_ctx();

            // Configure ParquetSource with our projected schema and batch size.
            let parquet_source = ParquetSource::default();
            let parquet_source = parquet_source
                .with_schema(Arc::clone(&arrow_schema))
                .with_batch_size(req.batch_size.unwrap_or(65536));

            let config = FileScanConfigBuilder::new(
                ObjectStoreUrl::local_filesystem(),
                Arc::clone(&arrow_schema),
                parquet_source,
            )
            .with_file_groups(file_groups)
            .build();
            // DataSourceExec::from_data_source returns an Arc<DataSourceExec>
            let exec: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);

            let partitions = exec.output_partitioning().partition_count();
            planned = (0..partitions)
                .map(|partition| PlannedGet::DataFusionPartition { partition })
                .collect();
            df_exec = Some(exec);
            df_task_ctx = Some(task_ctx);
        }

        if planned.is_empty() {
            // Default / fast path: one endpoint per Iceberg-planned FileScanTask.
            planned = tasks
                .iter()
                .cloned()
                .map(|task| PlannedGet::IcebergTask {
                    task,
                    batch_size: req.batch_size,
                })
                .collect();
        }

        let scan_id = Uuid::new_v4().simple().to_string();
        let expires_at_s = Self::now_s() + self.scan_ttl_s.max(1);
        
        let schema_result: SchemaResult =
            SchemaAsIpc::new(&arrow_schema, &arrow::ipc::writer::IpcWriteOptions::default())
                .try_into()
                .map_err(|e| Status::internal(format!("schema encoding failed: {e:?}")))?;

        self.scans.lock().insert(
            scan_id.clone(),
            ScanState {
                expires_at_s,
                table: table.clone(),
                planned: planned.clone(),
                arrow_schema: Arc::clone(&arrow_schema),
                df_exec,
                df_task_ctx,
            },
        );

        let endpoints = (0..planned.len())
            .map(|task_id| {
                let ticket = Ticket {
                    ticket: serde_json::to_vec(&TicketV1 {
                        v: 1,
                        scan_id: scan_id.clone(),
                        task_id,
                    })
                    .unwrap()
                    .into(),
                };
                FlightEndpoint {
                    ticket: Some(ticket),
                    location: vec![arrow_flight::Location { uri: self.location.clone() }],
                    expiration_time: None,
                    app_metadata: Default::default(),
                }
            })
            .collect::<Vec<_>>();

        let info = FlightInfo {
            schema: schema_result.schema,
            flight_descriptor: Some(FlightDescriptor {
                r#type: DescriptorType::Cmd as i32,
                cmd: serde_json::to_vec(&serde_json::json!({"v":1,"scan_id":scan_id})).unwrap().into(),
                path: vec![],
            }),
            endpoint: endpoints,
            total_records: -1,
            total_bytes: -1,
            ordered: false,
            app_metadata: Default::default(),
        };

        Ok(Response::new(info))
    }

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        self.cleanup();

        let ticket = request.into_inner();
        let t: TicketV1 = serde_json::from_slice(&ticket.ticket)
            .map_err(|e| Status::invalid_argument(format!("Bad ticket JSON: {e}")))?;
        if t.v != 1 {
            return Err(Status::invalid_argument("Unsupported ticket version"));
        }

        let st = self
            .scans
            .lock()
            .get(&t.scan_id)
            .cloned()
            .ok_or_else(|| Status::invalid_argument("Unknown or expired scan_id"))?;
        if t.task_id >= st.planned.len() {
            return Err(Status::invalid_argument("Invalid task_id"));
        }
        let planned = st.planned[t.task_id].clone();

        let flight_stream = match planned {
            PlannedGet::IcebergTask { task, batch_size } => {
                let mut builder = st.table.reader_builder();
                if let Some(bs) = batch_size {
                    builder = builder.with_batch_size(bs);
                }
                let reader = builder.build();
                let rb_stream = reader
                    .read(futures::stream::iter(vec![Ok(task)]).boxed())
                    .map_err(|e| Status::internal(format!("ArrowReader read failed: {e:?}")))?;

                FlightDataEncoderBuilder::new()
                    .with_schema(Arc::clone(&st.arrow_schema))
                    .build(
                        rb_stream.map_err(|e| {
                            arrow_flight::error::FlightError::ExternalError(Box::new(e))
                        }),
                    )
                    .map_err(tonic::Status::from)
            }
            PlannedGet::DataFusionPartition { partition } => {
                let exec = st
                    .df_exec
                    .as_ref()
                    .cloned()
                    .ok_or_else(|| Status::internal("DataFusion exec missing from scan state"))?;
                let task_ctx = st
                    .df_task_ctx
                    .as_ref()
                    .cloned()
                    .ok_or_else(|| Status::internal("DataFusion task context missing from scan state"))?;

                let df_stream = exec
                    .execute(partition, task_ctx)
                    .map_err(|e| Status::internal(format!("DataFusion execute failed: {e:?}")))?;

                FlightDataEncoderBuilder::new()
                    .with_schema(Arc::clone(&st.arrow_schema))
                    .build(df_stream.map_err(|e| {
                        arrow_flight::error::FlightError::ExternalError(Box::new(e))
                    }))
                    .map_err(tonic::Status::from)
            }
        };

        Ok(Response::new(Box::pin(flight_stream) as Self::DoGetStream))
    }

    async fn do_action(
        &self,
        request: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        let action = request.into_inner();
        if action.r#type == "CloseScan" {
            #[derive(Deserialize)]
            struct CloseReq {
                scan_id: String,
            }
            let req: CloseReq = serde_json::from_slice(&action.body)
                .map_err(|e| Status::invalid_argument(format!("Bad CloseScan body: {e}")))?;
            self.scans.lock().remove(&req.scan_id);
            let out = arrow_flight::Result {
                body: b"{\"ok\":true}".to_vec().into(),
            };
            let stream = futures::stream::iter(vec![Ok(out)]);
            return Ok(Response::new(Box::pin(stream) as Self::DoActionStream));
        }
        Err(Status::invalid_argument(format!(
            "Unknown action: {}",
            action.r#type
        )))
    }

    async fn handshake(
        &self,
        _request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        Err(Status::unimplemented("handshake not implemented"))
    }
    async fn list_flights(
        &self,
        _request: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        Err(Status::unimplemented("list_flights not implemented"))
    }
    async fn get_schema(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        Err(Status::unimplemented("get_schema not implemented"))
    }
    async fn do_put(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        Err(Status::unimplemented("do_put not implemented"))
    }
    async fn list_actions(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        let actions = vec![ActionType {
            r#type: "CloseScan".to_string(),
            description: "Release server-side scan state for a previously planned scan_id".to_string(),
        }];
        let stream = futures::stream::iter(actions.into_iter().map(Ok));
        Ok(Response::new(Box::pin(stream) as Self::ListActionsStream))
    }
    async fn do_exchange(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        Err(Status::unimplemented("do_exchange not implemented"))
    }
    async fn poll_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<arrow_flight::PollInfo>, Status> {
        Err(Status::unimplemented("poll_flight_info not implemented"))
    }
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> anyhow::Result<()> {
    env_logger::init();

    // Minimal argv parsing
    let mut host = "127.0.0.1".to_string();
    let mut port: u16 = 8821;
    let mut catalog_url = "".to_string();
    let mut warehouse = "".to_string();
    let mut scan_ttl_s: u64 = 600;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--host" => host = args.next().context("--host requires value")?,
            "--port" => port = args.next().context("--port requires value")?.parse()?,
            "--catalog-url" => catalog_url = args.next().context("--catalog-url requires value")?,
            "--warehouse" => warehouse = args.next().context("--warehouse requires value")?,
            "--scan-ttl-s" => scan_ttl_s = args.next().context("--scan-ttl-s requires value")?.parse()?,
            "--help" | "-h" => {
                eprintln!("Usage:\n  --host 127.0.0.1 --port 8821 --catalog-url sqlite://... --warehouse /path/to/warehouse\n\nClient should call get_flight_info(CMD) with JSON:\n  {{\"v\":1,\"table_ident\":\"ns.table\",\"columns\":[...],\"snapshot_id\":123,\"batch_size\":65536,\"data_file_concurrency\":16,\"df_target_partitions\":32}}\n\nClient should call do_action CloseScan with JSON:\n  {{\"scan_id\":\"...\"}}\n");
                return Ok(());
            }
            other => anyhow::bail!("Unknown arg: {other}"),
        }
    }
    anyhow::ensure!(!catalog_url.is_empty(), "--catalog-url is required");
    anyhow::ensure!(!warehouse.is_empty(), "--warehouse is required");

    let addr = format!("{host}:{port}").parse()?;
    let location = format!("grpc://{host}:{port}");

    let file_io = FileIO::from_path(&warehouse)
        .map_err(|e| anyhow::anyhow!("FileIO::from_path failed: {e:?}"))?
        .build()
        .map_err(|e| anyhow::anyhow!("FileIO build failed: {e:?}"))?;

    let catalog = SqlCatalog::new(
        iceberg_catalog_sql::SqlCatalogConfig::builder()
            .name("default".to_string())
            .uri(catalog_url)
            .warehouse_location(warehouse)
            .file_io(file_io)
            .sql_bind_style(iceberg_catalog_sql::SqlBindStyle::QMark)
            .build(),
    )
    .await?;

    let service = IcebergFlightServer {
        location,
        scan_ttl_s,
        catalog: Arc::new(catalog),
        scans: Arc::new(parking_lot::Mutex::new(HashMap::new())),
    };

    eprintln!("[native-iceberg-flight-arrow55] Listening on {addr}");
    Server::builder()
        .add_service(FlightServiceServer::new(service))
        .serve(addr)
        .await?;
    Ok(())
}


