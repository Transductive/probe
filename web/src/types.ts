export type QueryStatus =
  | "received"
  | "queued"
  | "planning"
  | "streaming"
  | "awaiting_cursor"
  | "completed"
  | "failed"
  | "cancelled"
  | "rejected";

export interface QueryActivity {
  metadata_only?: boolean;
  cache_hit?: boolean;
  cache?: CachePopulation;
  id: string;
  transport: string;
  catalog: string;
  database: string;
  status: QueryStatus;
  engine_id: number | null;
  engine_uuid?: string | null;
  backend_uuid?: string;
  received_at_ms: number;
  updated_at_ms: number;
  queue_ms: number | null;
  duration_ms: number | null;
  stop_reason?: string | null;
  slot?: SlotTiming | null;
  rows: number;
  batches: number;
  delivered_rows: number;
  delivered_batches: number;
  delivery_channel: DeliveryChannel | null;
  delivery_status?: "not_started" | "pending" | "awaiting_cursor" | "streaming" | "completed" | "interrupted" | "abandoned";
  delivery_finished_at_ms?: number | null;
}

export interface CachePopulation {
  status: "not_requested" | "bypassed" | "hit" | "pending" | "stored" | "rejected";
  reason: string | null;
  requested_ttl_seconds: number | null;
}

export function isQueryActive(query: QueryActivity) {
  return ["received", "queued", "planning", "streaming", "awaiting_cursor"].includes(query.status)
    || ["pending", "awaiting_cursor", "streaming"].includes(query.delivery_status ?? "");
}

export type SlotPhase = "planning" | "execution" | "cursor_wait" | "delivery_wait";

export interface SlotTiming {
  phase: SlotPhase | null;
  planning_ms: number;
  execution_ms: number;
  cursor_wait_ms: number;
  delivery_wait_ms: number;
}

export type DeliveryChannel =
  "http" | "graphql" | "graphql_subscription" | "flight";

export interface QueryDetail {
  query: QueryActivity;
  sql: string;
  sql_truncated: boolean;
  client: {
    remote_addr: string | null;
    client_id: string | null;
    user_agent: string | null;
  };
  profile?: QueryProfile | null;
  trace_id?: string | null;
  trace_sampled?: boolean;
}

export interface QueryProfile {
  physical_plan: string;
  truncated: boolean;
  finalized: boolean;
  operators: {
    id: number;
    parent_id: number | null;
    name: string;
    metrics: { name: string; value: number; display: string; unit: string | null }[];
  }[];
  iceberg_scans: {
    operator_id: number;
    catalog: string;
    database: string;
    table: string;
    table_uuid: string;
    snapshot_id: string | null;
    snapshot_data_files: number | null;
    scans_started: number;
    files_selected: number;
    files_pruned: number | null;
    selected_file_bytes: number;
    bytes_read: number | null;
    read_wait_ms: number;
  }[];
}

export type FlowEvent =
  | { kind: "state"; query: QueryActivity }
  | { kind: "batch"; query: QueryActivity; rows: number; batches: number }
  | {
      kind: "delivery";
      query: QueryActivity;
      channel: DeliveryChannel;
      rows: number;
      batches: number;
    };

export type ObservedFlowEvent = FlowEvent & {
  sequence: number;
  observedAt: number;
};

export interface Engine {
  id: number;
  uuid: string;
  kind: "datafusion";
  active_queries: number;
  total_queries: number;
  concurrency_limit: number;
  target_partitions: number;
  batch_size: number;
  memory_reserved_bytes: number;
  memory_limit_bytes: number;
  memory_utilization: number;
  memory_threshold: number;
  cpu_threads: number;
  cpu_sampled_threads: number;
  cpu_utilization: number | null;
  cpu_seconds: number;
  cpu_threshold: number;
  resource_pressure?: number;
  awaiting_cpu_sample?: boolean;
  saturation: number;
  saturated: boolean;
  saturation_reasons: string[];
  accepting_queries: boolean;
  buffered_result_bytes?: number;
  storage?: StorageLoad;
}

interface CacheLoad {
  bytes: number;
  limit_bytes: number;
  entries: number;
}

interface StorageLoad {
  metadata_cache: CacheLoad;
  statistics_cache: CacheLoad;
  file_list_cache: CacheLoad;
  spilling_enabled: boolean;
  spill_bytes: number;
  spill_limit_bytes: number;
  spill_files: number;
  io_in_flight?: number;
  io_limit?: number;
  io_waiting?: number;
  io_shared_waiting?: number;
  io_circuits_open?: number;
}

interface BackendResourceLoad {
  cpu: {scope: string; used_cores: number; limit_cores: number; utilization: number; throttled_period_fraction: number | null} | null;
  memory: {scope: string; used_bytes: number; pressure_bytes: number; limit_bytes: number; utilization: number} | null;
  cpu_threshold: number;
  memory_threshold: number;
  cpu_headroom_cores: number | null;
  memory_headroom_bytes: number | null;
  process: {
    rss_bytes: number | null;
    peak_rss_bytes: number | null;
    anonymous_rss_bytes: number | null;
    file_rss_bytes: number | null;
    shared_rss_bytes: number | null;
    swap_bytes: number | null;
    private_committed_bytes: number | null;
    rust_heap_live_bytes: number | null;
  };
  cgroup: {
    current_bytes: number | null;
    limit_bytes: number | null;
    anonymous_bytes: number | null;
    file_cache_bytes: number | null;
    inactive_file_bytes: number | null;
    mapped_file_bytes: number | null;
    shared_bytes: number | null;
    kernel_bytes: number | null;
  } | null;
  datafusion_reserved_bytes: number;
  datafusion_memory_limit_bytes: number;
  buffered_result_bytes: number;
  storage: StorageLoad;
  disk?: {
    filesystem_capacity_bytes: number | null;
    filesystem_available_bytes: number | null;
    minimum_free_bytes: number;
    spill_budget_bytes: number;
    spill_headroom_bytes: number;
    spill_admission_limit_bytes?: number;
    spill_admission_headroom_bytes?: number;
    saturated: boolean;
  } | null;
  resource_domain?: string | null;
  saturated: boolean;
  saturation_reasons: string[];
  accepting_queries: boolean;
}

export interface AdminSnapshot {
  node_count: number;
  cluster_mode: string;
  policy: string;
  engines: Engine[];
  resources?: BackendResourceLoad | null;
  pending_cursors: number;
  catalog_writes_in_flight?: number;
  query_cache?: { enabled: false } | { enabled: true; memory_bytes: number; memory_limit_bytes: number; disk_limit_bytes: number; hits: number; misses: number; bypasses: number; tracked_entries: number; tracked_batches?: number };
  workload?: { counters: { submitted: number; ingress_query_rejected?: number; ingress_cursor_rejected?: number; ingress_other_rejected?: number; catalog_busy_rejected?: number; catalog_unavailable_rejected?: number }; metadata?: { submitted: number; active: number; queued: number; capacity_rejected: number; unavailable_rejected: number } } | null;
  result_memory?: {
    reserved_bytes: number;
    limit_bytes: number;
    batch_limit_bytes: number;
    cursor_limit_bytes: number;
    encoded_limit_bytes: number;
  };
  admission: {
    enabled: boolean;
    queued: number;
    queue_capacity: number;
    client_queue_capacity?: number;
    queue_backend?: string;
    saturation_policy: string;
    saturated_engines: number;
    sampling_engines?: number;
    concurrency_per_engine: number;
    rejected: number;
    queue_deadline_ms: number;
    cpu_threshold: number;
    memory_threshold: number;
  };
  traffic: {
    submitted: number;
    admitted: number;
    completed: number;
    failed: number;
    cancelled: number;
    rejected: number;
    abandoned_cursors?: number;
    rows: number;
    batches: number;
    recent: QueryActivity[];
    active: QueryActivity[];
    history?: { capacity: number; ttl_seconds: number | null; retained_completed: number };
    delivery: { channel: DeliveryChannel; rows: number; batches: number; completed?: number; interrupted?: number }[];
  };
}
