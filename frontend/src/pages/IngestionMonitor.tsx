import { useState } from "react";
import { Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { Play, Square } from "lucide-react";
import { api } from "../lib/api";
import { useAuth } from "../lib/auth";
import { fmtDate, fmtMs, fmtNum, useApi } from "../lib/hooks";
import { Async, Badge, Button, Card, DemoBanner, PageHeader, Table, statusTone } from "../components/ui";

function StreamSpark({ pid }: { pid: number }) {
  const { data } = useApi<any[]>(`/stream/${pid}/series?minutes=15`, 5000);
  const byMin: Record<string, number> = {};
  (data || []).forEach((r) => { const k = r.window_start.slice(11, 16); byMin[k] = (byMin[k] || 0) + (r.events ?? r.readings ?? 0); });
  const rows = Object.entries(byMin).map(([m, v]) => ({ m, v }));
  return <div className="h-16"><ResponsiveContainer><LineChart data={rows}><XAxis dataKey="m" hide /><YAxis hide /><Tooltip /><Line dataKey="v" stroke="#0891b2" dot={false} strokeWidth={2} name="events/window" /></LineChart></ResponsiveContainer></div>;
}

export default function IngestionMonitor() {
  const { data, loading, error, reload } = useApi<any>("/ingestion/monitor", 3000);
  const { hasRole } = useAuth();
  const canAct = hasRole("owner", "engineer");
  const [rates, setRates] = useState<Record<string, number>>({ sales: 4, web: 8, iot: 6 });
  const gen = async (kind: string, action: string) => { await api(`/generators/${kind}/${action}`, { method: "POST", json: { rate_per_sec: rates[kind] } }); reload(true); };
  const stream = async (pid: number, action: string) => { await api(`/pipelines/${pid}/stream/${action}`, { method: "POST" }); reload(true); };
  return (
    <div>
      <PageHeader title="Ingestion monitor" subtitle="Batch ingestion runs, streaming consumers and synthetic event producers." />
      <Async loading={loading} error={error} data={data} onRetry={reload}>
        {(d) => (
          <div className="space-y-4">
            <DemoBanner>Event producers generate <b>synthetic</b> sales, web and IoT events, including ~2% duplicates, ~3% late events and ~1% malformed messages, so dedupe, late-data handling and dead-lettering are exercised. Engine: <b>{d.engine}</b> · transport: <b>{d.kafka_enabled ? "Kafka" : "in-memory queue"}</b>.</DemoBanner>
            <div className="grid gap-4 md:grid-cols-3">
              {Object.entries(d.generators).map(([k, g]: any) => (
                <Card key={k} title={`${k} producer`} actions={<Badge tone={g.running ? "green" : "slate"}>{g.running ? "running" : "stopped"}</Badge>}>
                  <div className="text-xs text-slate-500">Topic <code>{g.topic}</code> · sent {fmtNum(g.sent)}</div>
                  {canAct && (
                    <div className="mt-3 flex items-center gap-2">
                      <input aria-label={`${k} rate`} type="number" min={0.5} max={500} className="w-20 rounded border px-2 py-1 text-sm" value={rates[k]} onChange={(e) => setRates({ ...rates, [k]: Number(e.target.value) })} />
                      <span className="text-xs text-slate-500">events/s</span>
                      {g.running ? <Button size="sm" variant="danger" onClick={() => gen(k, "stop")}><Square className="h-3 w-3" /> Stop</Button> : <Button size="sm" onClick={() => gen(k, "start")}><Play className="h-3 w-3" /> Start</Button>}
                    </div>
                  )}
                </Card>
              ))}
            </div>
            <Card title="Streaming pipelines">
              <div className="grid gap-4 lg:grid-cols-3">
                {d.streams.map((s: any) => (
                  <div key={s.pipeline_id} className="rounded-lg border border-slate-200 p-3">
                    <div className="flex items-center justify-between"><div className="font-medium">{s.name}</div><Badge tone={statusTone(s.status?.status || "stopped")}>{s.status?.status || "not started"}</Badge></div>
                    <div className="text-xs text-slate-500">{s.topic} · {s.status?.engine || d.engine} engine</div>
                    <StreamSpark pid={s.pipeline_id} />
                    {s.status && (
                      <dl className="grid grid-cols-2 gap-x-3 text-xs">
                        <dt className="text-slate-500">Events/sec</dt><dd className="text-right tabular-nums">{fmtNum(s.status.events_per_sec, 1)}</dd>
                        <dt className="text-slate-500">Total events</dt><dd className="text-right tabular-nums">{fmtNum(s.status.events_total)}</dd>
                        <dt className="text-slate-500">Consumer lag</dt><dd className="text-right tabular-nums">{s.status.consumer_lag ?? "n/a"}</dd>
                        <dt className="text-slate-500">Late / dupes / DLQ</dt><dd className="text-right tabular-nums">{s.status.late_events} / {s.status.duplicates} / {s.status.dead_letters}</dd>
                        <dt className="text-slate-500">Watermark</dt><dd className="text-right">{s.status.watermark?.slice(11, 19) || "—"}</dd>
                        <dt className="text-slate-500">Checkpoint</dt><dd className="text-right">{s.status.checkpoint_saved_at?.slice(11, 19) || "—"}</dd>
                      </dl>
                    )}
                    {s.status?.error && <div className="mt-1 text-xs text-rose-700">{s.status.error}</div>}
                    {canAct && <div className="mt-2">{s.active ? <Button size="sm" variant="secondary" onClick={() => stream(s.pipeline_id, "stop")}>Stop consumer</Button> : <Button size="sm" onClick={() => stream(s.pipeline_id, "start")}>Start consumer</Button>}</div>}
                  </div>
                ))}
              </div>
            </Card>
            <Card title="Batch ingestion runs">
              <Table rows={d.runs} empty="No ingestion runs" columns={[
                { key: "id", label: "#" }, { key: "source", label: "Source" }, { key: "source_type", label: "Type" },
                { key: "status", label: "Status", render: (r) => <Badge tone={statusTone(r.status === "skipped_unchanged" ? "success" : r.status)}>{r.status.replace("_", " ")}</Badge> },
                { key: "records_read", label: "Read" }, { key: "duplicates", label: "Dupes" }, { key: "quarantined", label: "Quarantined" }, { key: "records_written", label: "Written" },
                { key: "attempts", label: "Attempts" }, { key: "duration_ms", label: "Duration", render: (r) => fmtMs(r.duration_ms) }, { key: "started_at", label: "Started", render: (r) => fmtDate(r.started_at) },
              ]} />
              <p className="mt-2 text-[11px] text-slate-500">"skipped unchanged" = idempotent ingestion: identical data produced no new dataset version.</p>
            </Card>
          </div>
        )}
      </Async>
    </div>
  );
}
