import { useState } from "react";
import { Download, Play, Save } from "lucide-react";
import { api, download } from "../lib/api";
import { fmtDate, useApi } from "../lib/hooks";
import { Badge, Button, Card, ErrorBox, inputCls, PageHeader } from "../components/ui";
import { QueryResult, ResultChart } from "../components/Chart";

const START = "SELECT category, region, round(sum(revenue), 2) AS revenue, count(*) AS orders\nFROM sales_orders\nGROUP BY 1, 2\nORDER BY revenue DESC\nLIMIT 20";

export default function SqlWorkspace() {
  const tables = useApi<any[]>("/analytics/tables");
  const history = useApi<any[]>("/analytics/history");
  const saved = useApi<any[]>("/analytics/saved");
  const [sql, setSql] = useState(START);
  const [res, setRes] = useState<QueryResult | null>(null);
  const [view, setView] = useState("table");
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState<string | null>(null);
  const [name, setName] = useState("");

  const run = async (q = sql) => {
    setBusy(true); setErr(null);
    try { setRes(await api("/analytics/query", { method: "POST", json: { sql: q } })); history.reload(true); }
    catch (e: any) { setErr(e.message); setRes(null); history.reload(true); } finally { setBusy(false); }
  };
  const save = async () => { if (!name) return; try { await api("/analytics/saved", { method: "POST", json: { name, sql, chart: { type: view } } }); setName(""); saved.reload(true); } catch (e: any) { setErr(e.message); } };

  return (
    <div className="space-y-4">
      <PageHeader title="SQL analytics workspace" subtitle="Read-only DuckDB over this workspace's Parquet datasets. One SELECT per query, 15s timeout, row-limited; file and system access is disabled." />
      <div className="grid gap-4 lg:grid-cols-4">
        <div className="space-y-4">
          <Card title="Tables">
            <ul className="max-h-72 space-y-1 overflow-y-auto text-xs">
              {(tables.data || []).map((t) => (
                <li key={t.table}><details><summary className="cursor-pointer"><code className="text-brand-700">{t.table}</code> <span className="text-slate-400">{t.zone}{t.rows != null ? ` · ${t.rows}` : ""}</span></summary>
                  <div className="ml-3 text-slate-500">{t.columns.join(", ")}</div>
                  <button className="ml-3 text-brand-700" onClick={() => setSql(`SELECT * FROM ${t.table} LIMIT 100`)}>query →</button></details></li>
              ))}
            </ul>
          </Card>
          <Card title="Saved queries">
            <ul className="space-y-1 text-xs">{(saved.data || []).map((s) => <li key={s.id}><button className="text-left text-brand-700 hover:underline" onClick={() => { setSql(s.sql); run(s.sql); }}>{s.name}</button></li>)}</ul>
          </Card>
        </div>
        <div className="space-y-4 lg:col-span-3">
          <Card>
            <textarea aria-label="SQL" spellCheck={false} className={inputCls + " h-44 font-mono text-xs"} value={sql} onChange={(e) => setSql(e.target.value)}
              onKeyDown={(e) => { if ((e.metaKey || e.ctrlKey) && e.key === "Enter") run(); }} />
            <div className="mt-2 flex flex-wrap items-center gap-2">
              <Button loading={busy} onClick={() => run()}><Play className="h-4 w-4" /> Run (⌘↵)</Button>
              <Button variant="secondary" disabled={!res} onClick={() => download("/analytics/export", "query_result.csv", { json: { sql } }).catch((e) => setErr(e.message))}><Download className="h-4 w-4" /> Export CSV</Button>
              <input aria-label="Query name" className={inputCls + " w-48"} placeholder="Name to save as…" value={name} onChange={(e) => setName(e.target.value)} />
              <Button variant="secondary" disabled={!name} onClick={save}><Save className="h-4 w-4" /> Save</Button>
              {res && <span className="ml-auto text-xs text-slate-500">{res.row_count} rows{res.truncated ? " (truncated)" : ""} · {res.duration_ms} ms</span>}
            </div>
            {err && <div className="mt-3"><ErrorBox error={err} /></div>}
          </Card>
          {res && (
            <Card title="Result" actions={<div className="flex gap-1">{["table", "bar", "line", "area", "pie"].map((v) => <Button key={v} size="sm" variant={view === v ? "primary" : "ghost"} onClick={() => setView(v)}>{v}</Button>)}</div>}>
              <ResultChart result={res} type={view} height={320} />
              {view !== "table" && <p className="mt-1 text-[11px] text-slate-400">Charts use the first column as the x-axis and numeric columns as series.</p>}
            </Card>
          )}
          <Card title="Query history">
            <ul className="max-h-56 space-y-1 overflow-y-auto text-xs">
              {(history.data || []).map((h) => (
                <li key={h.id} className="flex items-center gap-2 border-b border-slate-50 py-1">
                  <Badge tone={h.status === "success" ? "green" : "red"}>{h.status}</Badge>
                  <button className="flex-1 truncate text-left font-mono hover:text-brand-700" onClick={() => setSql(h.sql)} title={h.error || h.sql}>{h.sql.replace(/\s+/g, " ")}</button>
                  <span className="text-slate-400">{h.rows} rows · {Math.round(h.duration_ms)} ms · {fmtDate(h.created_at)}</span>
                </li>
              ))}
            </ul>
          </Card>
        </div>
      </div>
    </div>
  );
}
