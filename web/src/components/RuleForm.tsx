"use client";

import { useState } from "react";

import type { RuleFormValues } from "@/lib/types";

const OPS = [
  { value: "eq", label: "=" },
  { value: "neq", label: "≠" },
  { value: "gt", label: ">" },
  { value: "gte", label: "≥" },
  { value: "lt", label: "<" },
  { value: "lte", label: "≤" },
];

const SEVERITIES = ["low", "medium", "high", "critical"];
const ROUTES = ["agent", "queue", "block"];

type ConditionRow = { field: string; op: string; value: string };

type Props = {
  entities: string[];
  onPreview: (form: RuleFormValues) => void | Promise<void>;
  onSubmit: (form: RuleFormValues) => void | Promise<void>;
  busy?: boolean;
};

/** "20000000" → số, còn lại giữ chuỗi: coerce_scalar của control ép kiểu theo schema entity. */
function conditionValue(raw: string): string | number {
  const trimmed = raw.trim();
  if (trimmed !== "" && Number.isFinite(Number(trimmed))) return Number(trimmed);
  return trimmed;
}

export function RuleForm({ entities, onPreview, onSubmit, busy = false }: Props) {
  const [name, setName] = useState("");
  const [entity, setEntity] = useState(entities[0] ?? "");
  const [mode, setMode] = useState<"shadow" | "enforce">("shadow");
  const [windowType, setWindowType] = useState<"sliding" | "tumbling">("sliding");
  const [windowSize, setWindowSize] = useState("10m");
  const [conditions, setConditions] = useState<ConditionRow[]>([
    { field: "amount", op: "gt", value: "" },
  ]);
  const [countGte, setCountGte] = useState("3");
  const [severity, setSeverity] = useState("high");
  const [route, setRoute] = useState("agent");

  function values(): RuleFormValues {
    return {
      rule_name: name.trim(),
      entity,
      // control/api/rules.py ép mọi rule mới về shadow; giữ luôn ở payload để không
      // phụ thuộc server — đổi sang enforce là một lần POST /mode riêng sau khi xem hit.
      mode: "shadow",
      severity,
      route,
      window: { type: windowType, size: windowSize.trim() },
      all: conditions
        .filter((row) => row.field.trim() !== "")
        .map((row) => ({ field: row.field.trim(), op: row.op, value: conditionValue(row.value) })),
      aggregate: { count: { gte: Number(countGte) } },
    };
  }

  function updateCondition(index: number, patch: Partial<ConditionRow>) {
    setConditions((rows) => rows.map((row, i) => (i === index ? { ...row, ...patch } : row)));
  }

  return (
    <form
      className="card"
      onSubmit={(event) => {
        event.preventDefault();
        void onSubmit(values());
      }}
    >
      <h2>Rule mới</h2>

      <div className="grid">
        <label>
          Tên rule
          <input value={name} onChange={(e) => setName(e.target.value)} required />
        </label>

        <label>
          Entity
          <select value={entity} onChange={(e) => setEntity(e.target.value)}>
            {entities.map((item) => (
              <option key={item} value={item}>
                {item}
              </option>
            ))}
          </select>
        </label>

        <label>
          Cửa sổ
          <select
            aria-label="Kiểu cửa sổ"
            value={windowType}
            onChange={(e) => setWindowType(e.target.value as "sliding" | "tumbling")}
          >
            <option value="sliding">sliding</option>
            <option value="tumbling">tumbling</option>
          </select>
        </label>

        <label>
          Kích thước
          <input
            aria-label="Kích thước cửa sổ"
            value={windowSize}
            onChange={(e) => setWindowSize(e.target.value)}
            pattern="[1-9][0-9]*[smh]"
            title="ví dụ 30s, 10m, 24h"
            required
          />
        </label>

        <label>
          Ngưỡng count
          <input
            aria-label="Ngưỡng count"
            type="number"
            min={1}
            value={countGte}
            onChange={(e) => setCountGte(e.target.value)}
            required
          />
        </label>

        <label>
          Severity
          <select value={severity} onChange={(e) => setSeverity(e.target.value)}>
            {SEVERITIES.map((item) => (
              <option key={item} value={item}>
                {item}
              </option>
            ))}
          </select>
        </label>

        <label>
          Route
          <select value={route} onChange={(e) => setRoute(e.target.value)}>
            {ROUTES.map((item) => (
              <option key={item} value={item}>
                {item}
              </option>
            ))}
          </select>
        </label>

        <label>
          Chế độ
          <select
            value={mode}
            onChange={(e) => setMode(e.target.value as "shadow" | "enforce")}
          >
            <option value="shadow">shadow</option>
            <option value="enforce">enforce</option>
          </select>
        </label>
      </div>

      {mode === "enforce" ? (
        <p className="note">
          Rule mới vẫn chạy shadow. Bật enforce bằng nút riêng sau khi xem hit.
        </p>
      ) : null}

      <fieldset>
        <legend>Điều kiện</legend>
        {conditions.map((row, index) => (
          <div className="row" key={index}>
            <input
              aria-label={`Cột ${index + 1}`}
              placeholder="event_type"
              value={row.field}
              onChange={(e) => updateCondition(index, { field: e.target.value })}
            />
            <select
              aria-label={`Toán tử ${index + 1}`}
              value={row.op}
              onChange={(e) => updateCondition(index, { op: e.target.value })}
            >
              {OPS.map((op) => (
                <option key={op.value} value={op.value}>
                  {op.label}
                </option>
              ))}
            </select>
            <input
              aria-label={`Giá trị ${index + 1}`}
              placeholder="payment"
              value={row.value}
              onChange={(e) => updateCondition(index, { value: e.target.value })}
            />
          </div>
        ))}
        <button
          type="button"
          onClick={() => setConditions((rows) => [...rows, { field: "", op: "gt", value: "" }])}
        >
          Thêm điều kiện
        </button>
      </fieldset>

      <div className="row">
        <button type="button" disabled={busy} onClick={() => void onPreview(values())}>
          Xem SQL
        </button>
        <button type="submit" disabled={busy}>
          Tạo rule
        </button>
      </div>
    </form>
  );
}
