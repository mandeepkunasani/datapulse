import { useEffect, useState } from "react";
import { useNavigate, useParams, useSearchParams } from "react-router-dom";
import { Pencil, Plus, RefreshCw, Trash2 } from "lucide-react";
import { api } from "../lib/api";
import { useAuth } from "../lib/auth";
import { fmtDate, useApi } from "../lib/hooks";
import { Async, Badge, Button, Card, ErrorBox, Field, inputCls, PageHeader } from "../components/ui";
import { ResultChart } from "../components/Chart";

const SPAN: Record<number, string> = { 1: "", 2: "lg:col-span-2", 3: "lg:col-span-3" };

export default function DashboardView() {
  const { id } = useParams();
  const [sp, setSp] = useSearchParams();
  const editing = sp.get("edit") === "1";
  const [auto, setAuto] = useState(true);
  const { data, loading, error, reload } = useApi<any>(`/dashboards/${id}/data`, auto && !editing ? 10000 : undefined);
  const { hasRole } = useAuth();
  const canEdit = hasRole("owner", "engineer", "analyst");
  const nav = useNavigate();
  const [widgets, setWidgets] = useState<any[]>([]);
  const [meta, setMeta] = useState({ name: "", description: "" });
  const [err, setErr] = useState<string | null>(null);
  useEffect(() => { if (data && editing) { setWidgets(data.dashboard.widgets); setMeta({ name: data.dashboard.name, description: data.dashboard.description }); } }, [editing, data?.dashboard?.id]);

  const upd = (i: number, patch: any) => setWidgets(widgets.map((w, j) => (j === i ? { ...w, ...patch } : w)));
  const save = async () => {
    setErr(null);
    try { await api(`/dashboards/${id}`, { method: "PUT", json: { ...meta, widgets } }); setSp({}); reload(); } catch (e: any) { setErr(e.message); }
  };
  const del = async () => { if (confirm("Delete dashboard?")) { await api(`/dashboards/${id}`, { method: "DELETE" }); nav("/dashboards"); } };

  return (
    <Async loading={loading} error={error} data={data} onRetry={reload}>
      {(d) => (
        <div className="space-y-4">
          <PageHeader title={d.dashboard.name} subtitle={<>{d.dashboard.description} · refreshed {fmtDate(d.generated_at)} {d.dashboard.is_demo && <Badge tone="violet">synthetic demo data</Badge>}</>}
            actions={<>
              {!editing && <label className="flex items-center gap-1 text-xs"><input type="checkbox" checked={auto} onChange={(e) => setAuto(e.target.checked)} /> auto-refresh 10s</label>}
              {!editing && <Button variant="secondary" onClick={() => reload()}><RefreshCw className="h-4 w-4" /></Button>}
              {canEdit && !editing && <Button variant="secondary" onClick={() => setSp({ edit: "1" })}><Pencil className="h-4 w-4" /> Edit</Button>}
              {editing && <><Button variant="secondary" onClick={() => setSp({})}>Cancel</Button><Button onClick={save}>Save dashboard</Button><Button variant="danger" onClick={del}>Delete</Button></>}
            </>} />
          {err && <ErrorBox error={err} />}
          {editing ? (
            <div className="space-y-3">
              <Card title="Dashboard">
                <div className="grid gap-2 md:grid-cols-2">
                  <Field label="Name"><input className={inputCls} value={meta.name} onChange={(e) => setMeta({ ...meta, name: e.target.value })} /></Field>
                  <Field label="Description"><input className={inputCls} value={meta.description} onChange={(e) => setMeta({ ...meta, description: e.target.value })} /></Field>
                </div>
              </Card>
              {widgets.map((w, i) => (
                <Card key={w.id} title={`Widget ${i + 1}`} actions={<button aria-label="Remove widget" onClick={() => setWidgets(widgets.filter((_, j) => j !== i))}><Trash2 className="h-4 w-4 text-slate-400 hover:text-rose-600" /></button>}>
                  <div className="grid gap-2 md:grid-cols-6">
                    <div className="md:col-span-2"><Field label="Title"><input className={inputCls} value={w.title} onChange={(e) => upd(i, { title: e.target.value })} /></Field></div>
                    <Field label="Type"><select className={inputCls} value={w.type} onChange={(e) => upd(i, { type: e.target.value })}>{["kpi", "bar", "line", "area", "pie", "table"].map((t) => <option key={t}>{t}</option>)}</select></Field>
                    <Field label="Width"><select className={inputCls} value={w.w || 1} onChange={(e) => upd(i, { w: Number(e.target.value) })}>{[1, 2, 3].map((n) => <option key={n} value={n}>{n}/3</option>)}</select></Field>
                    <Field label="X column"><input className={inputCls} value={w.x || ""} onChange={(e) => upd(i, { x: e.target.value || null })} /></Field>
                    <Field label="Y columns (comma)"><input className={inputCls} value={(w.y || []).join(",")} onChange={(e) => upd(i, { y: e.target.value.split(",").map((s) => s.trim()).filter(Boolean) })} /></Field>
                    <div className="md:col-span-6"><Field label="SQL (read-only DuckDB)"><textarea className={inputCls + " font-mono text-xs"} rows={3} value={w.sql} onChange={(e) => upd(i, { sql: e.target.value })} /></Field></div>
                  </div>
                </Card>
              ))}
              <Button variant="secondary" onClick={() => setWidgets([...widgets, { id: `w${Date.now()}`, title: "New widget", type: "bar", sql: "SELECT category, sum(revenue) AS revenue FROM sales_orders GROUP BY 1", x: "category", y: ["revenue"], w: 1 }])}><Plus className="h-4 w-4" /> Add widget</Button>
            </div>
          ) : (
            <div className="grid gap-4 lg:grid-cols-3">
              {d.dashboard.widgets.map((w: any) => (
                <Card key={w.id} title={w.title} className={SPAN[w.w || 1]}>
                  <ResultChart result={d.results[w.id] || { columns: [], rows: [] }} type={w.type} x={w.x} y={w.y} />
                </Card>
              ))}
            </div>
          )}
        </div>
      )}
    </Async>
  );
}
