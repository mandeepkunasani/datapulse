import { Link } from "react-router-dom";
import { Bar, BarChart, CartesianGrid, Legend, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { fmtDate, fmtMs, fmtNum, useApi } from "../lib/hooks";
import { Async, Badge, Card, DemoBanner, Empty, PageHeader, Stat, statusTone } from "../components/ui";
import { PALETTE } from "../components/Chart";

export function bytes(n: number) {
  if (!n) return "0 B";
  const u = ["B", "KB", "MB", "GB"];
  const i = Math.min(Math.floor(Math.log(n) / Math.log(1024)), 3);
  return `${(n / 1024 ** i).toFixed(1)} ${u[i]}`;
}

export default function Overview() {
  const { data, loading, error, reload } = useApi<any>("/overview", 5000);
  return (
    <div>
      <PageHeader title="Platform overview" subtitle="Live view of ingestion, pipelines, streaming throughput and data quality in this workspace." />
      <Async loading={loading} error={error} data={data} onRetry={reload}>
        {(d) => (
          <div className="space-y-6">
            <DemoBanner>{d.data_label}</DemoBanner>
            <div className="grid grid-cols-2 gap-3 md:grid-cols-4 xl:grid-cols-8">
              <Stat label="Sources" value={d.counts.sources} />
              <Stat label="Datasets" value={d.counts.datasets} hint={bytes(d.counts.lake_bytes) + " in lake"} />
              <Stat label="Rows in lake" value={fmtNum(d.counts.rows_in_lake)} />
              <Stat label="Pipelines" value={d.counts.pipelines} hint={`${d.counts.streaming_pipelines} streaming`} />
              <Stat label="Runs (24h)" value={d.last_24h.runs} hint={`${d.last_24h.succeeded} ok · ${d.last_24h.failed} failed`} tone={d.last_24h.failed ? "warn" : "good"} />
              <Stat label="Records written (24h)" value={fmtNum(d.last_24h.records_written)} hint={`${fmtNum(d.last_24h.records_quarantined)} quarantined`} />
              <Stat label="Stream events/sec" value={fmtNum(d.streaming.events_per_sec, 1)} hint={`${d.streaming.running} streams running`} tone="good" />
              <Stat label="Quality score" value={d.quality_score ?? "—"} tone={d.quality_score >= 95 ? "good" : "warn"} />
            </div>
            <div className="grid gap-4 lg:grid-cols-3">
              <Card title="Streaming throughput (events per minute, last 30 min)" className="lg:col-span-2">
                {d.throughput.length === 0 ? <Empty title="No stream windows yet" hint="Start the event generators on the Ingestion monitor page." /> : (
                  <div className="h-64">
                    <ResponsiveContainer>
                      <BarChart data={d.throughput}>
                        <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" /><XAxis dataKey="minute" fontSize={11} /><YAxis fontSize={11} /><Tooltip /><Legend />
                        {["sales", "web", "iot"].map((k, i) => <Bar key={k} dataKey={k} stackId="a" fill={PALETTE[i]} />)}
                      </BarChart>
                    </ResponsiveContainer>
                  </div>
                )}
                <div className="mt-2 flex gap-4 text-xs text-slate-500">
                  <span>Late events dropped: {fmtNum(d.streaming.late_events)}</span><span>Duplicates removed: {fmtNum(d.streaming.duplicates)}</span><span>Dead letters: {fmtNum(d.streaming.dead_letters)}</span>
                </div>
              </Card>
              <Card title="Alerts & notifications">
                {d.notifications.length === 0 ? <Empty title="No alerts" hint="Pipeline failures appear here." /> : (
                  <ul className="space-y-2 text-xs">
                    {d.notifications.map((n: any) => (
                      <li key={n.id} className="rounded border border-slate-100 p-2">
                        <div className="flex items-center gap-2"><Badge tone={n.level === "error" ? "red" : "amber"}>{n.level}</Badge>{n.link ? <Link className="font-medium text-brand-700" to={n.link}>{n.title}</Link> : n.title}</div>
                        <div className="mt-1 line-clamp-2 text-slate-500">{n.body}</div>
                      </li>
                    ))}
                  </ul>
                )}
                {d.stale_datasets.length > 0 && <div className="mt-3 text-xs text-amber-700">Stale curated datasets: {d.stale_datasets.map((s: any) => s.name).join(", ")}</div>}
              </Card>
            </div>
            <Card title="Recent pipeline runs" actions={<Link to="/runs" className="text-xs text-brand-700">All runs →</Link>}>
              {d.recent_runs.length === 0 ? <Empty title="No runs in the last 24h" /> : (
                <table className="min-w-full text-sm">
                  <thead><tr className="text-left text-xs uppercase text-slate-500"><th className="py-1">Run</th><th>Pipeline</th><th>Status</th><th>Trigger</th><th>Read</th><th>Written</th><th>Quality</th><th>Duration</th><th>Started</th></tr></thead>
                  <tbody>{d.recent_runs.map((r: any) => (
                    <tr key={r.id} className="border-t border-slate-100">
                      <td className="py-1.5"><Link className="text-brand-700" to={`/runs/${r.id}`}>#{r.id}</Link></td><td>{r.pipeline}</td><td><Badge tone={statusTone(r.status)}>{r.status}</Badge></td>
                      <td>{r.trigger}</td><td>{fmtNum(r.records_read)}</td><td>{fmtNum(r.records_written)}</td><td>{r.quality_score ?? "—"}</td><td>{fmtMs(r.duration_ms)}</td><td className="text-xs text-slate-500">{fmtDate(r.started_at)}</td>
                    </tr>))}</tbody>
                </table>
              )}
            </Card>
          </div>
        )}
      </Async>
    </div>
  );
}
