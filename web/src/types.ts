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
  received_at_ms: number;
  updated_at_ms: number;
  queue_ms: number | null;
  duration_ms: number | null;
  rows: number;
  batches: number;
}

export interface Engine {
  id: number;
  active_queries: number;
  total_queries: number;
  memory_reserved_bytes: number;
  memory_limit_bytes: number;
  memory_utilization: number;
  cpu_threads: number;
  cpu_utilization: number | null;
  cpu_seconds: number;
  saturation: number;
  saturated: boolean;
  saturation_reasons: string[];
}

export interface AdminSnapshot {
  node_count: number;
  cluster_mode: string;
  policy: string;
  engines: Engine[];
  pending_cursors: number;
  admission: {
    enabled: boolean;
    queued: number;
    queue_capacity: number;
    saturation_policy: string;
    saturated_engines: number;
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
  };
}
