export type RuleMode = "shadow" | "enforce";

export type Rule = {
  id: string;
  name: string;
  mode: RuleMode;
  severity: string;
  route: string;
  current_version: number;
  sql_text: string;
};

export type RuleVersion = {
  version: number;
  sql_text: string;
  created_at: string;
};

export type Condition = { field: string; op: string; value: unknown };

export type RuleFormValues = {
  rule_name: string;
  entity: string;
  /** Rule mới luôn shadow; enforce là bước riêng sau khi xem hit. */
  mode: RuleMode;
  severity: string;
  route: string;
  window: { type: "sliding" | "tumbling"; size: string };
  all: Condition[];
  aggregate: { count?: { gte: number }; sum?: { field: string; gte: number } };
};

export type PreviewResponse = { sql: string; statements: string[] };

export type EntityType = { id: string; name: string };

export type Alert = {
  verdict_id: string;
  rule_id: string | null;
  rule_version: number | null;
  entity_id: string | null;
  event_id: string | null;
  severity: string | null;
  decision: string;
  confidence: number | null;
  reasons: string[];
  status: string;
  created_at: string | null;
};

export type Traffic = {
  minutes: number;
  events_per_minute: { minute: string; source: string; events: number }[];
  hits_per_minute: { minute: string; hits: number }[];
  jobs: { id: string | null; name: string | null; state: string | null }[];
  flink_error: string | null;
  /** Chưa có nguồn Fluss metrics ở v1 (Ruling Task 9) — luôn null. */
  backlog: number | null;
};
