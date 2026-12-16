import { useEffect, useRef, useState } from "react";
import { useNavigate, useParams } from "react-router-dom";
import { api, upload } from "../lib/api";
import { useAuth } from "../lib/auth";
import { fmtDate, fmtMs, useApi } from "../lib/hooks";
import { Badge, Button, Card, ErrorBox, Field, inputCls, PageHeader, Spinner, Table, statusTone } from "../components/ui";
import { TYPE_LABEL } from "./Sources";

const TEMPLATES: Record<string, any> = {
  rest_api: { url: "https://api.example.com/v1/orders", records_path: "data", page_param: "page", max_pages: 3, params: {}, dedupe_keys: [] },
  synthetic: { kind: "sales", rows: 2000, hours: 24, dedupe_keys: ["event_id"] },
  postgres: { host: "postgres", port: 5432, database: "crm", user: "crm_reader", table: "public.accounts" },
  kafka: { topic: "sales.events", max_messages: 5000, dedupe_keys: ["event_id"] },
};
const SECRET_TEMPLATES: Record<string, any> = { rest_api: { headers: { Authorization: "Bearer …" } }, postgres: { password: "" } };

export default function SourceConfig() {
  const { id } = useParams();
  const isNew = !id;
  const nav = useNavigate();
  const { hasRole } = useAuth();
  const canEdit = hasRole("owner", "engineer");
  const types = useApi<any>("/sources/types");
  const src = useApi<any>(isNew ? null : `/sources/${id}`);
  const runs = useApi<any[]>(isNew ? null : `/sources/${id}/runs`, 4000);
  const [mode, setMode] = useState<"upload" | "connector">("upload");
  const [form, setForm] = useState<any>({ name: "", description: "", source_type: "rest_api", config: JSON.stringify(TEMPLATES.rest_api, null, 2), secrets: "", refresh_schedule: "" });
  const [file, setFile] = useState<File | null>(null);
  const [recordsPath, setRecordsPath] = useState("");
  const [preview, setPreview] = useState<any>(null);
  const [mapping, setMapping] = useState<Record<string, string>>({});
  const [schema, setSchema] = useState<any[]>([]);
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState<string | null>(null);
  const [msg, setMsg] = useState<string | null>(null);
  const fileRef = useRef<HTMLInputElement>(null);

  useEffect(() => {
    if (src.data) {
      setMapping(src.data.field_mapping || {});
      setSchema((src.data.schema || []).map((c: any) => ({ name: c.name, type: c.type })));
    }
  }, [src.data]);

  const act = async (fn: () => Promise<any>) => {
    setBusy(true); setErr(null); setMsg(null);
    try { return await fn(); } catch (e: any) { setErr(e.message); } finally { setBusy(false); }
  };

  const create = () => act(async () => {
    let s;
    if (mode === "upload") {
      if (!file) throw new Error("Choose a file");
      s = await upload("/sources/upload", file, { name: form.name, description: form.description, records_path: recordsPath });
    } else {
      s = await api("/sources", { method: "POST", json: { name: form.name, description: form.description, source_type: form.source_type, config: JSON.parse(form.config || "{}"),
        secrets: form.secrets.trim() ? JSON.parse(form.secrets) : null, refresh_schedule: form.refresh_schedule || null } });
    }
    nav(`/sources/${s.id}`);
  });

  const doPreview = () => act(async () => {
    const p = await api(`/sources/${id}/preview`, { method: "POST" });
    setPreview(p);
    if (!schema.length) setSchema(p.schema.map((c: any) => ({ name: c.name, type: c.type })));
  });
  const saveMapping = () => act(async () => {
    await api(`/sources/${id}`, { method: "PATCH", json: { field_mapping: mapping, schema } });
    setMsg("Mapping and schema saved. Preview again to check the result.");
    src.reload(true);
  });
  const activate = () => act(async () => { await api(`/sources/${id}/activate`, { method: "POST" }); setMsg("Source activated; first ingestion started."); src.reload(true); runs.reload(true); });
  const ingestNow = () => act(async () => { await api(`/sources/${id}/ingest`, { method: "POST" }); setMsg("Ingestion started."); setTimeout(() => runs.reload(true), 1500); });

  if (isNew) {
    return (
      <div className="max-w-3xl">
        <PageHeader title="Register a data source" subtitle="Upload a file or configure a connector. You will preview the data before activating it." />
        <Card>
          <div className="mb-4 flex gap-2">
            <Button variant={mode === "upload" ? "primary" : "secondary"} size="sm" onClick={() => setMode("upload")}>File upload (CSV / JSON)</Button>
            <Button variant={mode === "connector" ? "primary" : "secondary"} size="sm" onClick={() => setMode("connector")}>Connector (REST, PostgreSQL, Kafka, synthetic)</Button>
          </div>
          <div className="space-y-3">
            <Field label="Name"><input className={inputCls} value={form.name} onChange={(e) => setForm({ ...form, name: e.target.value })} /></Field>
            <Field label="Description"><input className={inputCls} value={form.description} onChange={(e) => setForm({ ...form, description: e.target.value })} /></Field>
            {mode === "upload" ? (
              <>
                <input ref={fileRef} type="file" accept=".csv,.json,.ndjson,.jsonl" className="hidden" onChange={(e) => setFile(e.target.files?.[0] || null)} />
                <div className="flex items-center gap-3"><Button variant="secondary" onClick={() => fileRef.current?.click()}>Choose file…</Button><span className="text-sm text-slate-600">{file ? `${file.name} (${(file.size / 1024).toFixed(1)} KB)` : "CSV, JSON or NDJSON, UTF-8, max 25 MB"}</span></div>
                <Field label="JSON records path (optional)" hint="e.g. data.items when records are nested"><input className={inputCls} value={recordsPath} onChange={(e) => setRecordsPath(e.target.value)} /></Field>
              </>
            ) : (
              <>
                <Field label="Connector type">
                  <select className={inputCls} value={form.source_type} onChange={(e) => setForm({ ...form, source_type: e.target.value, config: JSON.stringify(TEMPLATES[e.target.value] || {}, null, 2), secrets: SECRET_TEMPLATES[e.target.value] ? JSON.stringify(SECRET_TEMPLATES[e.target.value], null, 2) : "" })}>
                    {["rest_api", "postgres", "kafka", "synthetic"].map((t) => <option key={t} value={t} disabled={t === "kafka" && types.data && !types.data.kafka_enabled}>{TYPE_LABEL[t]}</option>)}
                  </select>
                </Field>
                <Field label="Connection configuration (JSON, no credentials)"><textarea className={inputCls + " h-40 font-mono text-xs"} value={form.config} onChange={(e) => setForm({ ...form, config: e.target.value })} /></Field>
                {SECRET_TEMPLATES[form.source_type] && (
                  <Field label="Credentials (JSON)" hint="Encrypted with Fernet before storage. Never shown again, never logged. For PostgreSQL use a read-only role; sessions also run READ ONLY.">
                    <textarea className={inputCls + " h-20 font-mono text-xs"} value={form.secrets} onChange={(e) => setForm({ ...form, secrets: e.target.value })} />
                  </Field>
                )}
                <Field label="Refresh schedule (optional)" hint="Used by pipelines built on this source, e.g. @hourly or 0 */6 * * *"><input className={inputCls} value={form.refresh_schedule} onChange={(e) => setForm({ ...form, refresh_schedule: e.target.value })} /></Field>
              </>
            )}
            {err && <ErrorBox error={err} />}
            <Button loading={busy} disabled={!canEdit || form.name.length < 2} onClick={create}>Create (as draft)</Button>
          </div>
        </Card>
      </div>
    );
  }

  if (src.loading && !src.data) return <Spinner />;
  if (src.error) return <ErrorBox error={src.error} />;
  const s = src.data;
  return (
    <div className="space-y-4">
      <PageHeader title={s.name} subtitle={<>{TYPE_LABEL[s.source_type]} · lands in <code>{s.target_dataset}</code></>}
        actions={<>
          <Badge tone={statusTone(s.status)}>{s.status}</Badge>
          {canEdit && <Button variant="secondary" loading={busy} onClick={doPreview}>Preview</Button>}
          {canEdit && s.status === "draft" && <Button loading={busy} onClick={activate}>Activate & ingest</Button>}
          {canEdit && s.status !== "draft" && <Button loading={busy} onClick={ingestNow}>Ingest now</Button>}
        </>} />
      {err && <ErrorBox error={err} />}
      {msg && <div className="rounded-lg bg-emerald-50 px-3 py-2 text-sm text-emerald-800">{msg}</div>}
      {s.last_error && <ErrorBox error={`Last error: ${s.last_error}`} />}
      <div className="grid gap-4 lg:grid-cols-3">
        <Card title="Configuration">
          <pre className="max-h-56 overflow-auto rounded bg-slate-50 p-2 text-[11px]">{JSON.stringify(s.config, null, 2)}</pre>
          <div className="mt-2 text-xs text-slate-500">Secrets stored: {s.secrets_set.length ? s.secrets_set.join(", ") + " (encrypted, write-only)" : "none"}</div>
          <div className="mt-1 text-xs text-slate-500">Schedule: {s.refresh_schedule || "manual"} · Last success: {fmtDate(s.last_success_at)}</div>
        </Card>
        <Card title="Field mapping & schema" className="lg:col-span-2" actions={canEdit && schema.length > 0 && <Button size="sm" loading={busy} onClick={saveMapping}>Save</Button>}>
          {schema.length === 0 ? <p className="text-sm text-slate-500">Run a preview to infer the schema.</p> : (
            <table className="min-w-full text-sm">
              <thead><tr className="text-left text-xs uppercase text-slate-500"><th>Source column</th><th>Target column</th><th>Type</th></tr></thead>
              <tbody>
                {(preview?.source_columns || schema.map((c) => c.name)).map((col: string) => {
                  const target = mapping[col] ?? col;
                  const sc = schema.find((c) => c.name === (target || col)) || { type: "string" };
                  return (
                    <tr key={col} className="border-t border-slate-100">
                      <td className="py-1 font-mono text-xs">{col}</td>
                      <td><input aria-label={`Map ${col}`} className="w-48 rounded border px-2 py-0.5 text-xs" value={target} placeholder="(drop)" disabled={!canEdit} onChange={(e) => setMapping({ ...mapping, [col]: e.target.value })} /></td>
                      <td><select className="rounded border px-1 py-0.5 text-xs" disabled={!canEdit} value={sc.type} onChange={(e) => setSchema([...schema.filter((c) => c.name !== (target || col)), { name: target || col, type: e.target.value }])}>
                        {(types.data?.column_types || ["string", "integer", "float", "boolean", "timestamp", "date"]).map((t: string) => <option key={t}>{t}</option>)}
                      </select></td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          )}
          <p className="mt-2 text-[11px] text-slate-500">Clear a target name to drop the column. Rows whose values cannot be cast to the declared type are quarantined during ingestion.</p>
        </Card>
      </div>
      {preview && (
        <Card title={`Ingestion preview → ${preview.target_dataset}`}>
          <div className="mb-3 flex flex-wrap gap-2 text-xs">
            <Badge>read {preview.stats.read}</Badge><Badge tone="green">valid {preview.stats.valid}</Badge><Badge tone="red">invalid {preview.stats.invalid}</Badge>
            <Badge tone="amber">duplicates {preview.stats.duplicates}</Badge>{preview.stats.malformed_messages > 0 && <Badge tone="red">malformed {preview.stats.malformed_messages}</Badge>}
            {Object.entries(preview.stats.column_errors || {}).map(([k, v]: any) => <Badge key={k} tone="red">{k}: {v} type errors</Badge>)}
          </div>
          <div className="max-h-96 overflow-auto"><Table rows={preview.rows.map((r: any, i: number) => ({ ...r, id: i }))} columns={(preview.rows[0] ? Object.keys(preview.rows[0]) : []).map((c) => ({ key: c, label: c }))} /></div>
        </Card>
      )}
      <Card title="Ingestion runs">
        <Table rows={runs.data || []} empty="No ingestion runs yet" columns={[
          { key: "id", label: "#" }, { key: "status", label: "Status", render: (r) => <Badge tone={statusTone(r.status === "skipped_unchanged" ? "success" : r.status)}>{r.status.replace("_", " ")}</Badge> },
          { key: "records_read", label: "Read" }, { key: "records_valid", label: "Valid" }, { key: "duplicates", label: "Dupes" }, { key: "quarantined", label: "Quarantined" },
          { key: "records_written", label: "Written" }, { key: "attempts", label: "Attempts" }, { key: "duration_ms", label: "Duration", render: (r) => fmtMs(r.duration_ms) },
          { key: "started_at", label: "Started", render: (r) => fmtDate(r.started_at) }, { key: "error", label: "Error", render: (r) => <span className="text-xs text-rose-700">{r.error}</span> },
        ]} />
      </Card>
    </div>
  );
}
