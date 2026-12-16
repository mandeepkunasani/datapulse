import { Link } from "react-router-dom";
import { CartesianGrid, Legend, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { fmtDate, fmtNum, useApi } from "../lib/hooks";
import { Async, Badge, Card, Empty, PageHeader, Stat, Table } from "../components/ui";
import { PALETTE } from "../components/Chart";

export default function Quality() {
  const { data, loading, error, reload } = useApi<any>("/quality/summary", 10000);
  const reports = useApi<any[]>("/quality/reports?limit=30");
  return (
    <div>
      <PageHeader title="Data quality centre" subtitle="Rule results, scores and trends per pipeline. Configure rules and the stop-or-quarantine behaviour in each pipeline." />
      <Async loading={loading} error={error} data={data} onRetry={reload}>
        {(d) => {
          const pipelines = Array.from(new Set(d.trend.map((t: any) => t.pipeline))) as string[];
          const series: Record<string, any> = {};
          d.trend.forEach((t: any) => { const k = t.t.slice(5, 16).replace("T", " "); series[k] = { ...(series[k] || { t: k }), [t.pipeline]: t.score }; });
          return (
            <div className="space-y-4">
              <div className="grid grid-cols-2 gap-3 md:grid-cols-4">
                <Stat label="Overall score" value={d.overall_score ?? "—"} tone={d.overall_score >= 95 ? "good" : "warn"} />
                <Stat label="Pipelines checked" value={d.pipelines.length} />
                <Stat label="Failing rules" value={d.failing_rules.length} tone={d.failing_rules.length ? "bad" : "good"} />
                <Stat label="Rows failed (latest)" value={fmtNum(d.pipelines.reduce((a: number, p: any) => a + p.rows_failed, 0))} tone="warn" />
              </div>
              <div className="grid gap-4 lg:grid-cols-3">
                <Card title="Quality trend" className="lg:col-span-2">
                  {d.trend.length === 0 ? <Empty title="No quality reports yet" /> : (
                    <div className="h-64"><ResponsiveContainer><LineChart data={Object.values(series)}>
                      <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" /><XAxis dataKey="t" fontSize={10} /><YAxis domain={[(min: number) => Math.max(0, Math.floor(min - 5)), 100]} fontSize={11} /><Tooltip /><Legend />
                      {pipelines.map((p, i) => <Line key={p} dataKey={p} stroke={PALETTE[i % PALETTE.length]} connectNulls strokeWidth={2} />)}
                    </LineChart></ResponsiveContainer></div>
                  )}
                </Card>
                <Card title="Latest score per pipeline">
                  <ul className="space-y-2">{d.pipelines.map((p: any) => (
                    <li key={p.pipeline_id} className="flex items-center justify-between text-sm">
                      <Link to={`/pipelines/${p.pipeline_id}`} className="text-brand-700">{p.pipeline}</Link>
                      <span><Badge tone={p.score >= 99 ? "green" : p.score >= 90 ? "amber" : "red"}>{p.score}</Badge> <span className="text-xs text-slate-400">{p.failed_rules}/{p.rules} failing</span></span>
                    </li>))}</ul>
                </Card>
              </div>
              <Card title="Failing rules & failed-record samples">
                {d.failing_rules.length === 0 ? <Empty title="All rules passing" /> : (
                  <ul className="space-y-3">{d.failing_rules.map((f: any, i: number) => (
                    <li key={i} className="rounded-lg border border-rose-100 bg-rose-50/40 p-3 text-sm">
                      <div className="font-medium">{f.pipeline}: <code className="text-xs">{f.rule}</code></div>
                      <div className="text-xs text-slate-600">{f.message}</div>
                      {f.samples.length > 0 && <pre className="mt-1 max-h-32 overflow-auto rounded bg-white p-2 text-[10px]">{JSON.stringify(f.samples, null, 1)}</pre>}
                    </li>))}</ul>
                )}
              </Card>
              <Card title="Pipeline-level quality reports">
                <Table rows={reports.data || []} columns={[
                  { key: "created_at", label: "When", render: (r) => fmtDate(r.created_at) }, { key: "pipeline", label: "Pipeline" }, { key: "dataset", label: "Dataset" },
                  { key: "score", label: "Score", render: (r) => <Badge tone={r.score >= 99 ? "green" : r.score >= 90 ? "amber" : "red"}>{r.score}</Badge> },
                  { key: "rows_checked", label: "Rows checked", render: (r) => fmtNum(r.rows_checked) }, { key: "rows_failed", label: "Quarantined", render: (r) => fmtNum(r.rows_failed) },
                  { key: "rules", label: "Rules", render: (r) => `${r.results.filter((x: any) => x.passed).length}/${r.results.length} pass` },
                  { key: "run", label: "Run", render: (r) => r.run_id ? <Link className="text-brand-700" to={`/runs/${r.run_id}`}>#{r.run_id}</Link> : "—" },
                ]} />
              </Card>
            </div>
          );
        }}
      </Async>
    </div>
  );
}
