import { useState } from "react";
import { Link, useNavigate } from "react-router-dom";
import { Play, Plus } from "lucide-react";
import { api } from "../lib/api";
import { useAuth } from "../lib/auth";
import { fmtDate, fmtNum, useApi } from "../lib/hooks";
import { Async, Badge, Button, Card, ErrorBox, PageHeader, statusTone } from "../components/ui";

export default function Pipelines() {
  const { data, loading, error, reload } = useApi<any[]>("/pipelines", 5000);
  const { hasRole } = useAuth();
  const canRun = hasRole("owner", "engineer");
  const nav = useNavigate();
  const [err, setErr] = useState<string | null>(null);
  const run = async (id: number) => {
    setErr(null);
    try { const r = await api<any>(`/pipelines/${id}/run`, { method: "POST" }); nav(`/runs/${r.id}`); } catch (e: any) { setErr(e.message); }
  };
  return (
    <div>
      <PageHeader title="Pipelines" subtitle="Batch pipelines (orchestrated by Airflow when configured) and streaming pipelines (Kafka → Spark/Python engine)."
        actions={canRun && <Link to="/pipelines/new"><Button><Plus className="h-4 w-4" /> New pipeline</Button></Link>} />
      {err && <div className="mb-3"><ErrorBox error={err} /></div>}
      <Async loading={loading} error={error} data={data} onRetry={reload}>
        {(rows) => (
          <div className="grid gap-4 md:grid-cols-2 xl:grid-cols-3">
            {rows.map((p) => (
              <Card key={p.id} title={<Link to={`/pipelines/${p.id}`} className="hover:underline">{p.name}</Link>} actions={<Badge tone={p.mode === "batch" ? "blue" : "violet"}>{p.mode}</Badge>}>
                <p className="mb-3 line-clamp-2 text-xs text-slate-500">{p.description}</p>
                <dl className="space-y-1 text-xs">
                  <div className="flex justify-between"><dt className="text-slate-500">Target</dt><dd><code>{p.target}</code></dd></div>
                  {p.mode === "batch" ? (<>
                    <div className="flex justify-between"><dt className="text-slate-500">Schedule</dt><dd>{p.schedule || "manual"}</dd></div>
                    <div className="flex justify-between"><dt className="text-slate-500">Quality rules</dt><dd>{p.quality_rules.length} · on failure: {p.failure_action}</dd></div>
                    <div className="flex justify-between"><dt className="text-slate-500">Retries</dt><dd>{p.retries} × {p.retry_delay_s}s</dd></div>
                    {p.last_run && <div className="flex justify-between"><dt className="text-slate-500">Last run</dt><dd><Link to={`/runs/${p.last_run.id}`}><Badge tone={statusTone(p.last_run.status)}>{p.last_run.status}</Badge></Link> {fmtDate(p.last_run.started_at)}</dd></div>}
                  </>) : (<>
                    <div className="flex justify-between"><dt className="text-slate-500">Topic</dt><dd>{p.stream_config.topic}</dd></div>
                    <div className="flex justify-between"><dt className="text-slate-500">Window / watermark</dt><dd>{p.stream_config.window_seconds}s / {p.stream_config.watermark_seconds}s</dd></div>
                    <div className="flex justify-between"><dt className="text-slate-500">Status</dt><dd><Badge tone={statusTone(p.stream_status?.status || "stopped")}>{p.stream_status?.status || "not started"}</Badge> {p.stream_status && `${fmtNum(p.stream_status.events_per_sec, 1)} ev/s`}</dd></div>
                  </>)}
                </dl>
                {canRun && p.mode === "batch" && <Button size="sm" className="mt-3" onClick={() => run(p.id)}><Play className="h-3 w-3" /> Run now</Button>}
              </Card>
            ))}
          </div>
        )}
      </Async>
    </div>
  );
}
