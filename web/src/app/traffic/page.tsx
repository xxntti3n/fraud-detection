"use client";

import { useEffect, useState } from "react";

import { api } from "@/lib/api";
import type { Traffic } from "@/lib/types";

const REFRESH_MS = 10_000;

function perMinute(points: number[]): number {
  if (points.length === 0) return 0;
  return points.reduce((sum, value) => sum + value, 0) / points.length;
}

export default function TrafficPage() {
  const [traffic, setTraffic] = useState<Traffic | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [minutes, setMinutes] = useState(15);

  useEffect(() => {
    let cancelled = false;
    const load = () => {
      api
        .traffic(minutes)
        .then((body) => {
          if (cancelled) return;
          setTraffic(body);
          setError(null);
        })
        .catch((err: Error) => {
          if (!cancelled) setError(err.message);
        });
    };
    void load();
    const timer = window.setInterval(load, REFRESH_MS);
    return () => {
      cancelled = true;
      window.clearInterval(timer);
    };
  }, [minutes]);

  return (
    <section>
      <div className="row" style={{ marginBottom: 12 }}>
        <h1>Traffic</h1>
        <label>
          Cửa sổ (phút)
          <select value={minutes} onChange={(e) => setMinutes(Number(e.target.value))}>
            {[5, 15, 60].map((value) => (
              <option key={value} value={value}>
                {value}
              </option>
            ))}
          </select>
        </label>
      </div>

      {error !== null ? <p className="error">{error}</p> : null}

      {traffic !== null ? (
        <>
          <div className="stats">
            <div className="stat">
              <span className="muted">event/phút</span>
              <strong>
                {perMinute(traffic.events_per_minute.map((point) => point.events)).toFixed(1)}
              </strong>
            </div>
            <div className="stat">
              <span className="muted">hit/phút</span>
              <strong>
                {perMinute(traffic.hits_per_minute.map((point) => point.hits)).toFixed(1)}
              </strong>
            </div>
            <div className="stat">
              <span className="muted">backlog Fluss</span>
              <strong>{traffic.backlog === null ? "—" : traffic.backlog}</strong>
            </div>
            <div className="stat">
              <span className="muted">job đang chạy</span>
              <strong>{traffic.jobs.filter((job) => job.state === "RUNNING").length}</strong>
            </div>
          </div>

          {traffic.flink_error !== null ? (
            <p className="note">Flink REST: {traffic.flink_error}</p>
          ) : null}

          <h2 style={{ marginTop: 24 }}>Event theo source</h2>
          <table>
            <thead>
              <tr>
                <th>Phút</th>
                <th>Source</th>
                <th>Số event</th>
              </tr>
            </thead>
            <tbody>
              {traffic.events_per_minute.map((point) => (
                <tr key={`${point.source}-${point.minute}`}>
                  <td>{point.minute}</td>
                  <td>{point.source}</td>
                  <td>{point.events}</td>
                </tr>
              ))}
            </tbody>
          </table>

          <h2 style={{ marginTop: 24 }}>Job Flink</h2>
          <table>
            <thead>
              <tr>
                <th>Job</th>
                <th>Tên</th>
                <th>Trạng thái</th>
              </tr>
            </thead>
            <tbody>
              {traffic.jobs.map((job) => (
                <tr key={job.id ?? job.name ?? "job"}>
                  <td>{job.id ?? "—"}</td>
                  <td>{job.name ?? "—"}</td>
                  <td>{job.state ?? "—"}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </>
      ) : (
        <p className="muted">Đang tải…</p>
      )}
    </section>
  );
}
