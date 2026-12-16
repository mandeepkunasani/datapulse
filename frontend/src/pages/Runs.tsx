import { useNavigate, useSearchParams } from "react-router-dom";
import { fmtDate, fmtMs, fmtNum, useApi } from "../lib/hooks";
import { Async, Badge, Card, inputCls, PageHeader, Table, statusTone } from "../components/ui";

export default function Runs() {
  const [sp, setSp] = useSearchParams();
  const pid = sp.get("pipeline_id") || "";
  const status = sp.get("status") || "";
  const pipes = useApi<any[]>("/pipelines");
  const q = new URLSearchParams();
  if (pid) q.set("pipeline_id", pid);
  if (status) q.set("status", status);
  const { data, loading, error, reload } = useApi<any[]>(`/runs?${q}`, 4000);
  const nav = useNavigate();
  return (
    <div>
      <PageHeader title="Pipeline execution history" subtitle="Every run with status, trigger, attempts, record counts, quality score and duration." />
      <Card actions={<div className="flex gap-2">
        <select aria-label="Pipeline" className={inputCls + " w-56"} value={pid} onChange={(e) => setSp(e.target.value ? { pipeline_id: e.target.value, ...(status ? { status } : {}) } : status ? { status } : {})}>
          <option value="">All pipelines</option>{(pipes.data || []).filter((p) => p.mode === "batch").map((p) => <option key={p.id} value={p.id}>{p.name}</option>)}
        </select>
        <select aria-label="Status" className={inputCls + " w-36"} value={status} onChange={(e) => setSp({ ...(pid ? { pipeline_id: pid } : {}), ...(e.target.value ? { status: e.target.value } : {}) })}>
          <option value="">Any status</option>{["queued", "running", "success", "failed"].map((s) => <option key={s}>{s}</option>)}
        </select></div>}>
        <Async loading={loading} error={error} data={data} onRetry={reload}>
          {(rows) => (
            <Table rows={rows} onRowClick={(r) => nav(`/runs/${r.id}`)} empty="No runs" columns={[
              { key: "id", label: "Run" }, { key: "pipeline", label: "Pipeline" },
              { key: "status", label: "Status", render: (r) => <Badge tone={statusTone(r.status)}>{r.status}</Badge> },
              { key: "trigger", label: "Trigger" }, { key: "orchestrator", label: "Orchestrator" }, { key: "attempt", label: "Attempt" },
              { key: "records_read", label: "Read", render: (r) => fmtNum(r.records_read) }, { key: "records_written", label: "Written", render: (r) => fmtNum(r.records_written) },
              { key: "records_quarantined", label: "Quarantined", render: (r) => fmtNum(r.records_quarantined) }, { key: "quality_score", label: "Quality" },
              { key: "duration_ms", label: "Duration", render: (r) => fmtMs(r.duration_ms) }, { key: "started_at", label: "Started", render: (r) => fmtDate(r.started_at) },
            ]} />
          )}
        </Async>
      </Card>
    </div>
  );
}
