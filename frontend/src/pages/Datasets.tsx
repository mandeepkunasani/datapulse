import { useState } from "react";
import { useNavigate } from "react-router-dom";
import { fmtDate, fmtNum, useApi } from "../lib/hooks";
import { Async, Badge, Card, inputCls, PageHeader, Table } from "../components/ui";
import { bytes } from "./Overview";

const ZONE_TONE: Record<string, any> = { raw: "slate", cleaned: "blue", curated: "green", quarantine: "red", stream: "violet" };

export default function Datasets() {
  const [zone, setZone] = useState("");
  const [q, setQ] = useState("");
  const { data, loading, error, reload } = useApi<any[]>(`/datasets${zone ? `?zone=${zone}` : ""}`, 10000);
  const nav = useNavigate();
  return (
    <div>
      <PageHeader title="Dataset catalogue" subtitle="Parquet datasets in the lake (raw → cleaned → curated, plus quarantine) and live stream outputs." />
      <Card actions={<div className="flex gap-2">
        <input aria-label="Search datasets" className={inputCls + " w-56"} placeholder="Search…" value={q} onChange={(e) => setQ(e.target.value)} />
        <select aria-label="Zone" className={inputCls + " w-40"} value={zone} onChange={(e) => setZone(e.target.value)}><option value="">All zones</option>{["raw", "cleaned", "curated", "quarantine", "stream"].map((z) => <option key={z}>{z}</option>)}</select>
      </div>}>
        <Async loading={loading} error={error} data={data} onRetry={reload}>
          {(rows) => (
            <Table rows={rows.filter((d) => !q || d.name.includes(q.toLowerCase()))} onRowClick={(r) => nav(`/datasets/${r.id}`)} empty="No datasets" columns={[
              { key: "name", label: "Dataset", render: (d) => <div><div className="font-medium">{d.name} {d.is_demo && <Badge tone="violet">demo</Badge>}</div><div className="text-[11px] text-slate-400">SQL: {d.sql_name}</div></div> },
              { key: "zone", label: "Zone", render: (d) => <Badge tone={ZONE_TONE[d.zone]}>{d.zone}</Badge> },
              { key: "current_version", label: "Version", render: (d) => d.storage === "stream" ? "live" : `v${d.current_version}` },
              { key: "row_count", label: "Rows", render: (d) => d.storage === "stream" ? "—" : fmtNum(d.row_count) },
              { key: "size_bytes", label: "Size", render: (d) => d.storage === "stream" ? "Postgres" : bytes(d.size_bytes) },
              { key: "schema", label: "Columns", render: (d) => d.schema?.length || "—" },
              { key: "partitions", label: "Partitions", render: (d) => d.partition_by ? `${d.partitions.length} by ${d.partition_by}` : "—" },
              { key: "freshness", label: "Freshness", render: (d) => <Badge tone={d.freshness.status === "fresh" ? "green" : d.freshness.status === "stale" ? "amber" : "slate"}>{d.freshness.status}</Badge> },
              { key: "last_updated", label: "Updated", render: (d) => fmtDate(d.last_updated) },
            ]} />
          )}
        </Async>
      </Card>
    </div>
  );
}
