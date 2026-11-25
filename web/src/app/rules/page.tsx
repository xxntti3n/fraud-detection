"use client";

import { useEffect, useState } from "react";

import { RuleForm } from "@/components/RuleForm";
import { SqlPreview } from "@/components/SqlPreview";
import { api } from "@/lib/api";
import type { PreviewResponse, Rule, RuleFormValues, RuleVersion } from "@/lib/types";

export default function RulesPage() {
  const [entities, setEntities] = useState<string[]>([]);
  const [rules, setRules] = useState<Rule[]>([]);
  const [preview, setPreview] = useState<PreviewResponse | null>(null);
  const [versions, setVersions] = useState<{ rule: string; items: RuleVersion[] } | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  function refresh() {
    api
      .rules()
      .then(setRules)
      .catch((err: Error) => setError(err.message));
  }

  useEffect(() => {
    api
      .entities()
      .then((list) => setEntities(list.map((entity) => entity.name)))
      .catch((err: Error) => setError(err.message));
    refresh();
  }, []);

  async function run(action: () => Promise<void>) {
    setBusy(true);
    setError(null);
    try {
      await action();
    } catch (err) {
      setError((err as Error).message);
    } finally {
      setBusy(false);
    }
  }

  return (
    <section>
      <h1>Rules</h1>
      {error !== null ? <p className="error">{error}</p> : null}

      <RuleForm
        entities={entities.length > 0 ? entities : ["driver"]}
        busy={busy}
        onPreview={(form: RuleFormValues) =>
          run(async () => {
            setPreview(await api.preview(form));
          })
        }
        onSubmit={(form: RuleFormValues) =>
          run(async () => {
            await api.createRule(form);
            setPreview(null);
            refresh();
          })
        }
      />

      {preview !== null ? <SqlPreview sql={preview.sql} /> : null}

      <h2 style={{ marginTop: 24 }}>Đã khai báo</h2>
      <table>
        <thead>
          <tr>
            <th>Tên</th>
            <th>Mode</th>
            <th>Version</th>
            <th>Severity</th>
            <th />
          </tr>
        </thead>
        <tbody>
          {rules.map((rule) => (
            <tr key={rule.id}>
              <td>{rule.name}</td>
              <td>{rule.mode}</td>
              <td>{rule.current_version}</td>
              <td>{rule.severity}</td>
              <td className="row">
                <button
                  type="button"
                  disabled={busy}
                  onClick={() => run(async () => void (await api.publish(rule.id)))}
                >
                  Publish
                </button>
                <button
                  type="button"
                  disabled={busy}
                  onClick={() => run(async () => void (await api.stop(rule.id)))}
                >
                  Stop
                </button>
                {rule.mode === "shadow" ? (
                  <button
                    type="button"
                    disabled={busy}
                    onClick={() =>
                      run(async () => {
                        await api.setMode(rule.id, "enforce");
                        refresh();
                      })
                    }
                  >
                    Bật enforce
                  </button>
                ) : null}
                <button
                  type="button"
                  disabled={busy}
                  onClick={() =>
                    run(async () => {
                      const items = await api.versions(rule.id);
                      setVersions({ rule: rule.name, items });
                    })
                  }
                >
                  Versions
                </button>
              </td>
            </tr>
          ))}
        </tbody>
      </table>

      {versions !== null ? (
        <section className="card">
          <h2>Version · {versions.rule}</h2>
          <ul>
            {versions.items.map((item) => (
              <li key={item.version}>
                v{item.version} · {item.created_at}
                <pre className="sql-preview">{item.sql_text}</pre>
              </li>
            ))}
          </ul>
        </section>
      ) : null}
    </section>
  );
}
