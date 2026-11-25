import Link from "next/link";

import type { Alert } from "@/lib/types";

/** Verdict hỏng của LLM thành needs_review kèm lý do `llm_error:` — badge riêng để không lẫn. */
function badge(alert: Alert): string {
  if (alert.decision === "needs_review" && alert.reasons.some((r) => r.startsWith("llm_error"))) {
    return "llm_error";
  }
  return alert.decision;
}

export function AlertQueue({
  alerts,
  onStatusChange,
}: {
  alerts: Alert[];
  onStatusChange?: (verdictId: string, status: string) => void;
}) {
  if (alerts.length === 0) return <p>Chưa có alert.</p>;

  return (
    <table>
      <thead>
        <tr>
          <th>Thời gian</th>
          <th>Entity</th>
          <th>Event</th>
          <th>Severity</th>
          <th>Decision</th>
          <th>Tin cậy</th>
          <th>Lý do</th>
          <th>Trạng thái</th>
          <th />
        </tr>
      </thead>
      <tbody>
        {alerts.map((alert) => (
          <tr key={alert.verdict_id}>
            <td>{alert.created_at ?? "—"}</td>
            <td>{alert.entity_id ?? "—"}</td>
            <td>
              <Link href={`/alerts/${encodeURIComponent(alert.verdict_id)}`}>
                {alert.event_id ?? alert.verdict_id}
              </Link>
            </td>
            <td>{alert.severity ?? "—"}</td>
            <td>
              <span className={`badge badge-${badge(alert)}`}>{badge(alert)}</span>
            </td>
            <td>{alert.confidence === null ? "—" : alert.confidence.toFixed(2)}</td>
            <td className="reasons">{alert.reasons.join("; ")}</td>
            <td>
              {onStatusChange ? (
                <select
                  aria-label={`Trạng thái ${alert.verdict_id}`}
                  value={alert.status}
                  onChange={(e) => onStatusChange(alert.verdict_id, e.target.value)}
                >
                  {["new", "ack", "dismiss", "resolved"].map((status) => (
                    <option key={status} value={status}>
                      {status}
                    </option>
                  ))}
                </select>
              ) : (
                alert.status
              )}
            </td>
            <td>
              <Link href={`/alerts/${encodeURIComponent(alert.verdict_id)}`}>Chi tiết</Link>
            </td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}
