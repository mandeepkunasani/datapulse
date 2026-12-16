import { useEffect, useState } from "react";
import { ArrowDown, ArrowUp, Plus, Trash2 } from "lucide-react";
import { api } from "../lib/api";
import { useAuth } from "../lib/auth";
import { useApi } from "../lib/hooks";
import { Badge, Button, Card, ErrorBox, Field, inputCls, PageHeader, Spinner, Table } from "../components/ui";

const STEP_TEMPLATES: Record<string, any> = {
  select: { columns: ["col_a", "col_b"] },
  rename: { mapping: { old_name: "new_name" } },
  filter: { logic: "and", conditions: [{ column: "amount", op: "gt", value: 0 }] },
  cast: { column: "amount", to: "float" },
  fill_null: { column: "amount", strategy: "constant", value: 0 },
  drop_null: { columns: ["id"] },
  dedupe: { keys: ["id"], keep: "first" },
  join: { dataset: "product_catalog", left_on: "product_id", right_on: "product_id", how: "left", columns: ["product_name"] },
  group_by: { keys: ["category"], aggregations: [{ column: "revenue", func: "sum", alias: "total_revenue" }] },
  derive: { name: "revenue", expression: "round(quantity * unit_price, 2)" },
  datetime: { column: "event_time", parts: ["date", "hour"], prefix: "event", truncate: null },
  sort: { by: ["revenue"], ascending: false },
  limit: { n: 100 },
};
const HELP: Record<string, string> = {
  filter: "ops: eq ne gt gte lt lte in not_in contains starts_with is_null not_null between",
  derive: "Safe expressions: + - * / % comparisons and/or, functions round abs upper lower trim length concat coalesce log sqrt if_else is_null to_number to_date col('name'). No code execution.",
  group_by: "funcs: sum mean min max count nunique median std first last",
  datetime: "parts: year month day hour weekday week date quarter · truncate: minute hour day",
  fill_null: "strategy: constant mean median mode ffill",
  join: "dataset: name or zone.name of a dataset in this workspace",
};

export default function Transformations() {
  const list = useApi<any>("/transformations");
  const datasets = useApi<any[]>("/datasets");
  const { hasRole } = useAuth();
  const canEdit = hasRole("owner", "engineer");
  const [sel, setSel] = useState<any>(null);
  const [name, setName] = useState("");
  const [desc, setDesc] = useState("");
  const [steps, setSteps] = useState<any[]>([]);
  const [texts, setTexts] = useState<string[]>([]);
  const [input, setInput] = useState("");
  const [preview, setPreview] = useState<any>(null);
  const [err, setErr] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  const load = (t: any) => {
    setSel(t); setName(t?.name || ""); setDesc(t?.description || ""); const st = t?.steps || []; setSteps(st);
    setTexts(st.map((s: any) => JSON.stringify(Object.fromEntries(Object.entries(s).filter(([k]) => k !== "type")), null, 1))); setPreview(null); setErr(null);
  };
  useEffect(() => { if (list.data?.items?.length && !sel) load(list.data.items[0]); }, [list.data]);
  useEffect(() => { if (!input && datasets.data?.length) setInput(`${datasets.data.find((d) => d.zone === "raw")?.zone}.${datasets.data.find((d) => d.zone === "raw")?.name}`); }, [datasets.data]);

  const parsed = (): any[] => steps.map((s, i) => {
    try { return { type: s.type, ...JSON.parse(texts[i] || "{}") }; } catch { throw new Error(`Step ${i + 1}: settings must be valid JSON`); }
  });
  const run = async () => {
    setBusy(true); setErr(null);
    try { setPreview(await api("/transformations/preview", { method: "POST", json: { dataset: input, steps: parsed() } })); } catch (e: any) { setErr(e.message); setPreview(null); } finally { setBusy(false); }
  };
  const save = async () => {
    setBusy(true); setErr(null);
    try {
      const body = { name, description: desc, steps: parsed() };
      const t = sel?.id ? await api(`/transformations/${sel.id}`, { method: "PUT", json: body }) : await api("/transformations", { method: "POST", json: body });
      await list.reload(true); load(t);
    } catch (e: any) { setErr(e.message); } finally { setBusy(false); }
  };
  const add = (type: string) => { setSteps([...steps, { type }]); setTexts([...texts, JSON.stringify(STEP_TEMPLATES[type], null, 1)]); };
  const move = (i: number, d: number) => {
    const j = i + d; if (j < 0 || j >= steps.length) return;
    const s = [...steps], t = [...texts]; [s[i], s[j]] = [s[j], s[i]]; [t[i], t[j]] = [t[j], t[i]]; setSteps(s); setTexts(t);
  };
  const remove = (i: number) => { setSteps(steps.filter((_, j) => j !== i)); setTexts(texts.filter((_, j) => j !== i)); };

  if (list.loading && !list.data) return <Spinner />;
  return (
    <div className="space-y-4">
      <PageHeader title="Transformation workspace" subtitle="Build declarative, versioned transformations and preview them on real data before saving." />
      <div className="grid gap-4 lg:grid-cols-4">
        <Card title="Saved transformations" actions={canEdit && <Button size="sm" variant="secondary" onClick={() => load({ name: "New transformation", steps: [] })}><Plus className="h-3 w-3" /></Button>}>
          <ul className="space-y-1">
            {(list.data?.items || []).map((t: any) => (
              <li key={t.id}><button onClick={() => load(t)} className={`w-full rounded px-2 py-1.5 text-left text-sm ${sel?.id === t.id ? "bg-brand-50 text-brand-700" : "hover:bg-slate-50"}`}>{t.name}<div className="text-[11px] text-slate-400">v{t.version} · {t.steps.length} steps</div></button></li>
            ))}
          </ul>
        </Card>
        <div className="space-y-4 lg:col-span-3">
          <Card title="Steps" actions={<div className="flex items-center gap-2">
            <select aria-label="Add step" className="rounded border px-2 py-1 text-xs" value="" onChange={(e) => e.target.value && add(e.target.value)}>
              <option value="">+ add step…</option>{(list.data?.step_types || Object.keys(STEP_TEMPLATES)).map((t: string) => <option key={t} value={t}>{t}</option>)}
            </select></div>}>
            <div className="mb-3 grid gap-2 md:grid-cols-2">
              <Field label="Name"><input className={inputCls} value={name} onChange={(e) => setName(e.target.value)} disabled={!canEdit} /></Field>
              <Field label="Description"><input className={inputCls} value={desc} onChange={(e) => setDesc(e.target.value)} disabled={!canEdit} /></Field>
            </div>
            {steps.length === 0 && <p className="text-sm text-slate-500">No steps yet. Add select, filter, cast, join, group_by, derive and more.</p>}
            <ol className="space-y-2">
              {steps.map((s, i) => (
                <li key={i} className="rounded-lg border border-slate-200 p-2">
                  <div className="mb-1 flex items-center gap-2">
                    <span className="flex h-5 w-5 items-center justify-center rounded-full bg-brand-100 text-[11px] text-brand-700">{i + 1}</span><Badge tone="blue">{s.type}</Badge>
                    {preview?.trace?.[i] && <span className="text-[11px] text-slate-500">{preview.trace[i].rows_in} → {preview.trace[i].rows_out} rows</span>}
                    <div className="ml-auto flex gap-1">
                      <button aria-label="Up" onClick={() => move(i, -1)}><ArrowUp className="h-3.5 w-3.5 text-slate-400" /></button>
                      <button aria-label="Down" onClick={() => move(i, 1)}><ArrowDown className="h-3.5 w-3.5 text-slate-400" /></button>
                      <button aria-label="Remove step" onClick={() => remove(i)}><Trash2 className="h-3.5 w-3.5 text-slate-400 hover:text-rose-600" /></button>
                    </div>
                  </div>
                  <textarea aria-label={`Step ${i + 1} settings`} className={inputCls + " font-mono text-[11px]"} rows={Math.min(8, (texts[i] || "").split("\n").length + 1)} value={texts[i]} onChange={(e) => setTexts(texts.map((t, j) => (j === i ? e.target.value : t)))} />
                  {HELP[s.type] && <p className="mt-1 text-[11px] text-slate-500">{HELP[s.type]}</p>}
                </li>
              ))}
            </ol>
            <div className="mt-4 flex flex-wrap items-end gap-2">
              <Field label="Preview on dataset">
                <select className={inputCls + " w-72"} value={input} onChange={(e) => setInput(e.target.value)}>{(datasets.data || []).filter((d) => d.storage === "lake" && d.zone !== "quarantine").map((d) => <option key={d.id} value={`${d.zone}.${d.name}`}>{d.zone}.{d.name} ({d.row_count} rows)</option>)}</select>
              </Field>
              <Button variant="secondary" loading={busy} onClick={run}>Preview</Button>
              {canEdit && <Button loading={busy} onClick={save}>{sel?.id ? `Save as v${(sel.version || 0) + 1}` : "Save"}</Button>}
            </div>
            {err && <div className="mt-3"><ErrorBox error={err} /></div>}
          </Card>
          {preview && (
            <Card title={`Preview: ${preview.input_rows} → ${preview.output_rows} rows (first 50 shown)`}>
              <div className="mb-2 flex flex-wrap gap-1">{preview.columns.map((c: string) => <Badge key={c}>{c}: {preview.dtypes[c]}</Badge>)}</div>
              <div className="max-h-96 overflow-auto"><Table rows={preview.rows.map((r: any, i: number) => ({ ...r, id: i }))} columns={preview.columns.map((c: string) => ({ key: c, label: c }))} /></div>
            </Card>
          )}
        </div>
      </div>
    </div>
  );
}
