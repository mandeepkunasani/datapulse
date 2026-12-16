import { Link, useParams } from "react-router-dom";
import { CheckCircle2, Circle, Loader2, XCircle } from "lucide-react";
import { fmtDate, fmtMs, fmtNum, useApi } from "../lib/hooks";
import { Async, Badge, Card, ErrorBox, PageHeader, Stat, statusTone } from "../components/ui";

const icon = (s: string) => s === "success" ? <CheckCircle2 className="h-5 w-5 text-emerald-500" /> : s === "failed" ? <XCircle className="h-5 w-5 text-rose-500" /> : s === "running" ? <Loader2 className="h-5 w-5 animate-spin text-sky-500" /> : <Circle className="h-5 w-5 text-slate-300" />;

export default function RunDetail() {
  const { id } = useParams();
  const { data, loading, error, reload } = useApi<any>(`/runs/${id}`, 2000);
  return (
    <Async loading={loading} error={error} data={data} onRetry={reload}>
      {(r) => (
        <div className="space-y-4">
          <PageHeader title={`Run #${r.id} — ${r.pipeline}`} subtitle={`Triggered by ${r.trigger} · orchestrated by ${r.orchestrator}${r.airflow_run_id ? ` (${r.airflow_run_id})` : ""} · attempt ${r.attempt}`}
            actions={<><Badge tone={statusTone(r.status)}>{r.status}</Badge><Link to={`/pipelines/${r.pipeline_id}`} className="text-sm text-brand-700">Pipeline →</Link></>} />
          {r.error && <ErrorBox error={r.error} />}
          <div className="grid grid-cols-2 gap-3 md:grid-cols-5">
            <Stat label="Records read" value={fmtNum(r.records_read)} /><Stat label="Written" value={fmtNum(r.records_written)} tone="good" />
            <Stat label="Quarantined" value={fmtNum(r.records_quarantined)} tone={r.records_quarantined ? "warn" : "default"} />
            <Stat label="Quality score" value={r.quality_score ?? "—"} /><Stat label="Duration" value={fmtMs(r.duration_ms)} hint={fmtDate(r.started_at)} />
          </div>
          <Card title="Stages & logs">
            <ol className="space-y-3">
              {r.stage_logs.map((s: any) => (
                <li key={s.stage} className="flex gap-3">
                  {icon(s.status)}
                  <div className="flex-1">
                    <div className="flex items-center gap-2 text-sm font-medium">{s.stage.replace("_", " ")} <Badge tone={statusTone(s.status)}>{s.status}</Badge>{s.ms != null && <span className="text-xs text-slate-400">{fmtMs(s.ms)}</span>}</div>
                    {s.message && <pre className={`mt-1 whitespace-pre-wrap rounded p-2 text-xs ${s.status === "failed" ? "bg-rose-50 text-rose-800" : "bg-slate-50 text-slate-600"}`}>{s.message}</pre>}
                  </div>
                </li>
              ))}
            </ol>
          </Card>
          {r.quality && (
            <Card title={`Quality report — ${r.quality.score}/100`}>
              <table className="min-w-full text-sm">
                <thead><tr className="text-left text-xs uppercase text-slate-500"><th>Rule</th><th>Result</th><th>Pass rate</th><th>Detail</th></tr></thead>
                <tbody>{r.quality.results.map((q: any, i: number) => (
                  <tr key={i} className="border-t border-slate-100 align-top">
                    <td className="py-1.5 font-mono text-xs">{q.rule}</td><td><Badge tone={q.passed ? "green" : "red"}>{q.passed ? "pass" : "fail"}</Badge></td>
                    <td className="tabular-nums">{(q.pass_rate * 100).toFixed(2)}%</td>
                    <td className="text-xs text-slate-600">{q.message}{q.samples?.length > 0 && <details><summary className="cursor-pointer text-brand-700">failed samples</summary><pre className="text-[10px]">{JSON.stringify(q.samples, null, 1)}</pre></details>}</td>
                  </tr>))}</tbody>
              </table>
            </Card>
          )}
        </div>
      )}
    </Async>
  );
}
