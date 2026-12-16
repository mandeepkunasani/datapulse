import { useState } from "react";
import { Link, useParams } from "react-router-dom";
import { Download } from "lucide-react";
import { api, download } from "../lib/api";
import { useAuth } from "../lib/auth";
import { fmtDate, fmtNum, useApi } from "../lib/hooks";
import { Async, Badge, Button, Card, ErrorBox, Field, inputCls, PageHeader, Table } from "../components/ui";
import { bytes } from "./Overview";

export default function DatasetDetail() {
  const { id } = useParams();
  const { data, loading, error, reload } = useApi<any>(`/datasets/${id}`);
  const [version, setVersion] = useState<number | null>(null);
  const prev = useApi<any>(`/datasets/${id}/preview?limit=100${version ? `&version=${version}` : ""}`);
  const { hasRole } = useAuth();
  const [ret, setRet] = useState<any>(null);
  const [err, setErr] = useState<string | null>(null);
  const saveRet = async () => {
    try { await api(`/datasets/${id}`, { method: "PATCH", json: { retention_days: Number(ret.retention_days), keep_versions: Number(ret.keep_versions) } }); setRet(null); reload(true); }
    catch (e: any) { setErr(e.message); }
  };
  return (
    <Async loading={loading} error={error} data={data} onRetry={reload}>
      {(d) => (
        <div className="space-y-4">
          <PageHeader title={`${d.zone}.${d.name}`} subtitle={<>{d.description} · query as <code>{d.name}</code> or <code>{d.sql_name}</code></>}
            actions={hasRole("owner", "engineer", "analyst") && d.storage === "lake" && <>
              <Button variant="secondary" onClick={() => download(`/datasets/${id}/download?format=csv${version ? `&version=${version}` : ""}`, `${d.name}.csv`)}><Download className="h-4 w-4" /> CSV</Button>
              <Button variant="secondary" onClick={() => download(`/datasets/${id}/download?format=parquet${version ? `&version=${version}` : ""}`, `${d.name}.parquet`)}><Download className="h-4 w-4" /> Parquet</Button>
            </>} />
          {err && <ErrorBox error={err} />}
          <div className="grid gap-4 lg:grid-cols-3">
            <Card title="Schema">
              <table className="min-w-full text-xs">
                <thead><tr className="text-left uppercase text-slate-500"><th>Column</th><th>Type</th><th>Nulls</th><th>Distinct</th></tr></thead>
                <tbody>{(d.schema || []).map((c: any) => <tr key={c.name} className="border-t border-slate-100"><td className="py-1 font-mono">{c.name}</td><td>{c.type}</td><td>{c.null_fraction != null ? `${(c.null_fraction * 100).toFixed(1)}%` : ""}</td><td>{c.distinct}</td></tr>)}</tbody>
              </table>
            </Card>
            <Card title="Storage, retention & lineage">
              <dl className="space-y-1 text-sm">
                <div className="flex justify-between"><dt className="text-slate-500">Rows</dt><dd>{d.storage === "stream" ? "live" : fmtNum(d.row_count)}</dd></div>
                <div className="flex justify-between"><dt className="text-slate-500">Size</dt><dd>{bytes(d.size_bytes)}</dd></div>
                <div className="flex justify-between"><dt className="text-slate-500">Partitioning</dt><dd>{d.partition_by ? `${d.partition_by} (${d.partitions.length})` : "none"}</dd></div>
                <div className="flex justify-between"><dt className="text-slate-500">Retention</dt><dd>{d.retention_days} days · keep {d.keep_versions} versions</dd></div>
                <div className="flex justify-between"><dt className="text-slate-500">Freshness</dt><dd>{d.freshness.status}{d.freshness.age_s != null && ` (${Math.round(d.freshness.age_s / 60)} min)`}</dd></div>
              </dl>
              {hasRole("owner", "engineer") && (ret ? (
                <div className="mt-3 grid grid-cols-2 gap-2">
                  <Field label="Retention days"><input className={inputCls} type="number" value={ret.retention_days} onChange={(e) => setRet({ ...ret, retention_days: e.target.value })} /></Field>
                  <Field label="Keep versions"><input className={inputCls} type="number" value={ret.keep_versions} onChange={(e) => setRet({ ...ret, keep_versions: e.target.value })} /></Field>
                  <Button size="sm" onClick={saveRet}>Save</Button>
                </div>) : <Button size="sm" variant="secondary" className="mt-3" onClick={() => setRet({ retention_days: d.retention_days, keep_versions: d.keep_versions })}>Edit retention</Button>)}
              <div className="mt-3 text-xs"><div className="text-slate-500">Upstream: {d.upstream.join(", ") || "—"}</div><div className="text-slate-500">Downstream: {d.downstream.join(", ") || "—"}</div>
                <Link className="text-brand-700" to={`/lineage?focus=dataset:${d.id}`}>View lineage →</Link></div>
            </Card>
            <Card title="Versions">
              {d.versions.length === 0 ? <p className="text-sm text-slate-500">{d.storage === "stream" ? "Stream outputs are live tables (no versions)." : "No versions yet."}</p> : (
                <ul className="space-y-1 text-xs">{d.versions.map((v: any) => (
                  <li key={v.version}><button className={`w-full rounded px-2 py-1 text-left ${(version ?? d.current_version) === v.version ? "bg-brand-50" : "hover:bg-slate-50"}`} onClick={() => setVersion(v.version)}>
                    <b>v{v.version}</b> · {fmtNum(v.rows)} rows · {bytes(v.size_bytes)} · {v.produced_by}<div className="text-slate-400">{fmtDate(v.created_at)} · {v.path}</div></button></li>))}</ul>
              )}
            </Card>
          </div>
          <Card title={`Preview${version ? ` (v${version})` : ""}`}>
            <Async loading={prev.loading} error={prev.error} data={prev.data}>
              {(p) => <div className="max-h-[28rem] overflow-auto"><Table rows={p.rows.map((r: any[], i: number) => ({ id: i, ...Object.fromEntries(p.columns.map((c: string, j: number) => [c, r[j]])) }))} columns={p.columns.map((c: string) => ({ key: c, label: c }))} /></div>}
            </Async>
          </Card>
        </div>
      )}
    </Async>
  );
}
