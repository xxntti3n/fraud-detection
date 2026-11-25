"use client";

import { useEffect, useState } from "react";

import { AlertQueue } from "@/components/AlertQueue";
import { api } from "@/lib/api";
import type { Alert } from "@/lib/types";

const STATUSES = ["", "new", "ack", "dismiss", "resolved"];
const DECISIONS = ["", "confirm", "dismiss", "needs_review"];

export default function AlertsPage() {
  const [alerts, setAlerts] = useState<Alert[]>([]);
  const [status, setStatus] = useState("");
  const [decision, setDecision] = useState("");
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    // API lọc theo status; decision lọc ở client (control chưa có tham số đó).
    api
      .alerts(status === "" ? undefined : status)
      .then(setAlerts)
      .catch((err: Error) => setError(err.message));
  }, [status]);

  const visible =
    decision === "" ? alerts : alerts.filter((alert) => alert.decision === decision);

  return (
    <section>
      <h1>Alerts</h1>
      <div className="row" style={{ marginBottom: 12 }}>
        <label>
          Trạng thái
          <select value={status} onChange={(e) => setStatus(e.target.value)}>
            {STATUSES.map((value) => (
              <option key={value} value={value}>
                {value === "" ? "tất cả" : value}
              </option>
            ))}
          </select>
        </label>
        <label>
          Decision
          <select value={decision} onChange={(e) => setDecision(e.target.value)}>
            {DECISIONS.map((value) => (
              <option key={value} value={value}>
                {value === "" ? "tất cả" : value}
              </option>
            ))}
          </select>
        </label>
      </div>

      {error !== null ? <p className="error">{error}</p> : null}

      <AlertQueue
        alerts={visible}
        onStatusChange={(verdictId, next) => {
          api
            .setAlertStatus(verdictId, next)
            .then(() =>
              setAlerts((rows) =>
                rows.map((alert) =>
                  alert.verdict_id === verdictId ? { ...alert, status: next } : alert,
                ),
              ),
            )
            .catch((err: Error) => setError(err.message));
        }}
      />
    </section>
  );
}
