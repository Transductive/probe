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
  admission: {
    enabled: boolean;
    queued: number;
    queue_capacity: number;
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
    rows: number;
    batches: number;
    recent: QueryActivity[];
    active: QueryActivity[];
    delivery: { channel: DeliveryChannel; rows: number; batches: number }[];
  };
}
