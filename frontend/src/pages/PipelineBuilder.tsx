import { useEffect, useState } from "react";
import { Link, useNavigate, useParams } from "react-router-dom";
import { Plus, Trash2 } from "lucide-react";
import { api } from "../lib/api";
import { useAuth } from "../lib/auth";
import { useApi } from "../lib/hooks";
import { Badge, Button, Card, ErrorBox, Field, inputCls, PageHeader, Spinner, statusTone } from "../components/ui";

const EMPTY = { name: "", description: "", mode: "batch", template: "batch_etl", source_id: "", transformation_id: "", quality_rules: [] as any[], failure_action: "quarantine",
  target_dataset: "", target_zone: "curated", partition_by: "", schedule: "@hourly", retries: 2, retry_delay_s: 30, stream_config: { kind: "sales", topic: "sales.events", window_seconds: 60, watermark_seconds: 120 }, active: true };

export default function PipelineBuilder() {
  const { id } = useParams();
  const nav = useNavigate();
  const { hasRole } = useAuth();
  const canEdit = hasRole("owner", "engineer");
  const meta = useApi<any>("/pipelines/templates");
  const sources = useApi<any[]>("/sources");
  const trs = useApi<any>("/transformations");
  const existing = useApi<any>(id ? `/pipelines/${id}` : null);
  const af = useApi<any>(id ? `/pipelines/${id}/airflow` : null);
  const [f, setF] = useState<any>(EMPTY);
  const [err, setErr] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    if (existing.data) {
      const p = existing.data;
      setF({ ...EMPTY, ...p, source_id: p.source_id ?? "", transformation_id: p.transformation_id ?? "", partition_by: p.partition_by ?? "", schedule: p.schedule ?? "" });
    }
  }, [existing.data]);

  if (id && existing.loading && !existing.data) return <Spinner />;
  const set = (k: string, v: any) => setF((x: any) => ({ ...x, [k]: v }));
  const setRule = (i: number, patch: any) => set("quality_rules", f.quality_rules.map((r: any, j: number) => (j === i ? { ...r, ...patch } : r)));

  const save = async () => {
    setBusy(true); setErr(null);
    try {
      const body = { ...f, source_id: f.source_id ? Number(f.source_id) : null, transformation_id: f.transformation_id ? Number(f.transformation_id) : null,
        partition_by: f.partition_by || null, schedule: f.schedule || null, retries: Number(f.retries), retry_delay_s: Number(f.retry_delay_s),
        target_zone: f.mode === "streaming" ? "stream" : f.target_zone,
        stream_config: f.mode === "streaming" ? { ...f.stream_config, topic: meta.data?.stream_kinds?.[f.stream_config.kind]?.topic, window_seconds: Number(f.stream_config.window_seconds), watermark_seconds: Number(f.stream_config.watermark_seconds) } : {} };
      const p = id ? await api<any>(`/pipelines/${id}`, { method: "PUT", json: body }) : await api<any>("/pipelines", { method: "POST", json: body });
      nav(`/pipelines/${p.id}`);
      existing.reload(true);
    } catch (e: any) { setErr(e.message); } finally { setBusy(false); }
  };
  const del = async () => { if (confirm("Delete this pipeline? Its datasets are kept.")) { await api(`/pipelines/${id}`, { method: "DELETE" }); nav("/pipelines"); } };

  const stages = meta.data?.templates?.[f.template]?.stages || [];
  return (
    <div className="space-y-4">
      <PageHeader title={id ? `Pipeline: ${f.name}` : "Pipeline builder"} subtitle="Choose a template, wire a source and transformation, add quality rules and a schedule."
        actions={id && <><Link to={`/runs?pipeline_id=${id}`}><Button variant="secondary">Run history</Button></Link>{canEdit && <Button variant="danger" onClick={del}>Delete</Button>}</>} />
      {err && <ErrorBox error={err} />}
      <div className="grid gap-4 lg:grid-cols-3">
        <div className="space-y-4 lg:col-span-2">
          <Card title="Definition">
            <div className="grid gap-3 md:grid-cols-2">
              <Field label="Name"><input className={inputCls} value={f.name} onChange={(e) => set("name", e.target.value)} /></Field>
              <Field label="Mode"><select className={inputCls} value={f.mode} disabled={!!id} onChange={(e) => set("mode", e.target.value)}><option value="batch">Batch (scheduled ETL)</option><option value="streaming">Streaming (real-time)</option></select></Field>
              <div className="md:col-span-2"><Field label="Description"><input className={inputCls} value={f.description} onChange={(e) => set("description", e.target.value)} /></Field></div>
              {f.mode === "batch" ? (<>
                <Field label="Template"><select className={inputCls} value={f.template} onChange={(e) => set("template", e.target.value)}>{Object.entries(meta.data?.templates || {}).map(([k, t]: any) => <option key={k} value={k}>{t.label}</option>)}</select></Field>
                <Field label="Source"><select className={inputCls} value={f.source_id} onChange={(e) => set("source_id", e.target.value)}><option value="">Choose…</option>{(sources.data || []).map((s) => <option key={s.id} value={s.id}>{s.name}</option>)}</select></Field>
                <Field label="Transformation"><select className={inputCls} value={f.transformation_id} onChange={(e) => set("transformation_id", e.target.value)}><option value="">None (pass-through)</option>{(trs.data?.items || []).map((t: any) => <option key={t.id} value={t.id}>{t.name} (v{t.version})</option>)}</select></Field>
                <Field label="Target dataset"><div className="flex gap-2"><select className={inputCls + " w-32"} value={f.target_zone} onChange={(e) => set("target_zone", e.target.value)}><option>curated</option><option>cleaned</option></select><input className={inputCls} value={f.target_dataset} onChange={(e) => set("target_dataset", e.target.value)} placeholder="sales_orders" /></div></Field>
                <Field label="Partition by (optional column)"><input className={inputCls} value={f.partition_by} onChange={(e) => set("partition_by", e.target.value)} placeholder="order_date" /></Field>
                <Field label="Schedule" hint="@hourly, @daily, @every_15m or a cron expression; blank = manual only"><input className={inputCls} value={f.schedule} onChange={(e) => set("schedule", e.target.value)} /></Field>
                <Field label="Retries"><input type="number" min={0} max={10} className={inputCls} value={f.retries} onChange={(e) => set("retries", e.target.value)} /></Field>
                <Field label="Retry delay (s)"><input type="number" min={0} className={inputCls} value={f.retry_delay_s} onChange={(e) => set("retry_delay_s", e.target.value)} /></Field>
              </>) : (<>
                <Field label="Stream"><select className={inputCls} value={f.stream_config.kind} onChange={(e) => set("stream_config", { ...f.stream_config, kind: e.target.value })}>{Object.entries(meta.data?.stream_kinds || {}).map(([k, v]: any) => <option key={k} value={k}>{k} — {v.topic} (by {v.group_by})</option>)}</select></Field>
                <Field label="Output dataset"><input className={inputCls} value={f.target_dataset} onChange={(e) => set("target_dataset", e.target.value)} placeholder="stream_sales_by_category" /></Field>
                <Field label="Window (s)"><input type="number" min={5} className={inputCls} value={f.stream_config.window_seconds} onChange={(e) => set("stream_config", { ...f.stream_config, window_seconds: e.target.value })} /></Field>
                <Field label="Watermark / allowed lateness (s)"><input type="number" min={0} className={inputCls} value={f.stream_config.watermark_seconds} onChange={(e) => set("stream_config", { ...f.stream_config, watermark_seconds: e.target.value })} /></Field>
              </>)}
            </div>
          </Card>
          {f.mode === "batch" && (
            <Card title="Data quality rules" actions={<Button size="sm" variant="secondary" onClick={() => set("quality_rules", [...f.quality_rules, { type: "not_null", column: "", params: {} }])}><Plus className="h-3 w-3" /> Rule</Button>}>
              <div className="mb-3 flex items-center gap-3 text-sm">
                <span>When rules fail:</span>
                <label className="flex items-center gap-1"><input type="radio" checked={f.failure_action === "quarantine"} onChange={() => set("failure_action", "quarantine")} /> quarantine failing rows and continue</label>
                <label className="flex items-center gap-1"><input type="radio" checked={f.failure_action === "stop"} onChange={() => set("failure_action", "stop")} /> stop the pipeline</label>
              </div>
              {f.quality_rules.length === 0 && <p className="text-sm text-slate-500">No rules. Add checks such as not_null, unique, range, referential or distribution.</p>}
              <div className="space-y-2">
                {f.quality_rules.map((r: any, i: number) => (
                  <div key={i} className="grid grid-cols-12 items-center gap-2">
                    <select aria-label="Rule type" className={inputCls + " col-span-3"} value={r.type} onChange={(e) => setRule(i, { type: e.target.value })}>{(meta.data?.rule_types || []).map((t: string) => <option key={t}>{t}</option>)}</select>
                    <input aria-label="Rule column" className={inputCls + " col-span-2"} placeholder="column" value={r.column || ""} onChange={(e) => setRule(i, { column: e.target.value })} />
                    <input aria-label="Rule params" className={inputCls + " col-span-4 font-mono text-xs"} placeholder='{"min": 0, "max": 100}' defaultValue={JSON.stringify(r.params || {})} onBlur={(e) => { try { setRule(i, { params: JSON.parse(e.target.value || "{}") }); } catch { setErr("Rule params must be JSON"); } }} />
                    <select aria-label="When" className={inputCls + " col-span-2 text-xs"} value={r.when || "after_transform"} onChange={(e) => setRule(i, { when: e.target.value })}><option value="before_transform">before transform</option><option value="after_transform">after transform</option></select>
                    <button className="col-span-1 text-slate-400 hover:text-rose-600" aria-label="Remove rule" onClick={() => set("quality_rules", f.quality_rules.filter((_: any, j: number) => j !== i))}><Trash2 className="h-4 w-4" /></button>
                  </div>
                ))}
              </div>
              <p className="mt-2 text-[11px] text-slate-500">Params: range {"{min,max}"} · allowed_values {"{values:[...]}"} · regex {"{pattern}"} · referential {"{dataset, ref_column}"} · distribution {"{max_mean_shift_pct}"} · schema {"{columns:[...], strict}"} · row_count {"{min}"} · type {"{type}"} · any rule {"{min_pass_rate: 0.99}"}</p>
            </Card>
          )}
          {canEdit && <Button loading={busy} onClick={save}>{id ? "Save changes" : "Create pipeline"}</Button>}
        </div>
        <div className="space-y-4">
          {f.mode === "batch" && (
            <Card title="Stages (task dependencies)">
              <ol className="space-y-1">{stages.map((s: string, i: number) => <li key={s} className="flex items-center gap-2 text-sm"><span className="flex h-5 w-5 items-center justify-center rounded-full bg-brand-100 text-[11px] text-brand-700">{i + 1}</span>{s.replace("_", " ")}</li>)}</ol>
              <p className="mt-2 text-xs text-slate-500">{meta.data?.templates?.[f.template]?.description}</p>
            </Card>
          )}
          {id && f.mode === "batch" && (
            <Card title="Airflow">
              {!af.data ? <Spinner /> : !af.data.configured ? <p className="text-xs text-slate-500">{af.data.detail}</p> : af.data.error ? <p className="text-xs text-rose-600">{af.data.error}</p> : (
                <div className="space-y-2 text-xs">
                  <div>DAG <code>{af.data.dag_id}</code> {af.data.exists ? <Badge tone={af.data.is_paused ? "amber" : "green"}>{af.data.is_paused ? "paused" : "active"}</Badge> : <Badge tone="amber">not parsed yet</Badge>}</div>
                  {(af.data.runs || []).map((r: any) => (
                    <div key={r.dag_run_id} className="rounded border p-2">
                      <div className="flex justify-between"><span className="truncate">{r.dag_run_id}</span><Badge tone={statusTone(r.state)}>{r.state}</Badge></div>
                      <div className="mt-1 flex flex-wrap gap-1">{r.tasks.map((t: any) => <Badge key={t.task_id} tone={statusTone(t.state || "pending")}>{t.task_id}{t.try_number > 1 ? ` (try ${t.try_number})` : ""}</Badge>)}</div>
                    </div>
                  ))}
                  <a className="text-brand-700" href="http://localhost:8080" target="_blank" rel="noreferrer">Open Airflow UI →</a>
                </div>
              )}
            </Card>
          )}
        </div>
      </div>
    </div>
  );
}
