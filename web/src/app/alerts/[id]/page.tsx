"use client";

import Link from "next/link";
import { use, useEffect, useState } from "react";

import { api } from "@/lib/api";
import type { Alert } from "@/lib/types";

const DECISIONS = [
  { status: "ack", label: "Đã xem" },
  { status: "resolved", label: "Chốt: đúng" },
  { status: "dismiss", label: "Chốt: bỏ qua" },
];

export default function AlertDetailPage({ params }: { params: Promise<{ id: string }> }) {
  const { id } = use(params);
  const [alert, setAlert] = useState<Alert | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    api
      .alert(id)
      .then(setAlert)
      .catch((err: Error) => setError(err.message));
  }, [id]);

  function decide(status: string) {
    api
      .setAlertStatus(id, status)
      .then(() => setAlert((current) => (current === null ? current : { ...current, status })))
      .catch((err: Error) => setError(err.message));
  }

  return (
    <section className="card">
      <p>
        <Link href="/alerts">← Alerts</Link>
      </p>
      {error !== null ? <p className="error">{error}</p> : null}
      {alert === null ? (
        <p className="muted">Đang tải…</p>
      ) : (
        <>
          <h1>Alert {alert.verdict_id}</h1>
          <table>
            <tbody>
              <tr>
                <th>Entity</th>
                <td>{alert.entity_id ?? "—"}</td>
              </tr>
              <tr>
                <th>Event</th>
                <td>{alert.event_id ?? "—"}</td>
              </tr>
              <tr>
                <th>Rule</th>
                <td>
                  {alert.rule_id ?? "—"} (v{alert.rule_version ?? "?"})
                </td>
              </tr>
              <tr>
                <th>Severity</th>
                <td>{alert.severity ?? "—"}</td>
              </tr>
              <tr>
                <th>Verdict</th>
                <td>{alert.decision}</td>
              </tr>
              <tr>
                <th>Tin cậy</th>
                <td>{alert.confidence === null ? "—" : alert.confidence.toFixed(2)}</td>
              </tr>
              <tr>
                <th>Trạng thái</th>
                <td>{alert.status}</td>
              </tr>
              <tr>
                <th>Tạo lúc</th>
                <td>{alert.created_at ?? "—"}</td>
              </tr>
            </tbody>
          </table>

          <h2>Bằng chứng (reasons của hit/verdict)</h2>
          <ul>
            {alert.reasons.map((reason) => (
              <li key={reason}>{reason}</li>
            ))}
          </ul>

          <div className="row">
            {DECISIONS.map((item) => (
              <button key={item.status} type="button" onClick={() => decide(item.status)}>
                {item.label}
              </button>
            ))}
          </div>
        </>
      )}
    </section>
  );
}
