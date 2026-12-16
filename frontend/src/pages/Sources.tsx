import { Link, useNavigate } from "react-router-dom";
import { Plus } from "lucide-react";
import { useAuth } from "../lib/auth";
import { fmtDate, useApi } from "../lib/hooks";
import { Async, Badge, Button, Card, PageHeader, Table, statusTone } from "../components/ui";

export const TYPE_LABEL: Record<string, string> = { csv_upload: "CSV upload", json_upload: "JSON upload", rest_api: "REST API", synthetic: "Synthetic generator", postgres: "PostgreSQL (read-only)", kafka: "Kafka topic" };

export default function Sources() {
  const { data, loading, error, reload } = useApi<any[]>("/sources");
  const { hasRole } = useAuth();
  const nav = useNavigate();
  return (
    <div>
      <PageHeader title="Data source catalogue" subtitle="Registered sources. Credentials are encrypted at rest and never returned to the browser."
        actions={hasRole("owner", "engineer") && <Link to="/sources/new"><Button><Plus className="h-4 w-4" /> New source</Button></Link>} />
      <Card>
        <Async loading={loading} error={error} data={data} onRetry={reload}>
          {(rows) => (
            <Table rows={rows} onRowClick={(r) => nav(`/sources/${r.id}`)} empty="No sources yet" columns={[
              { key: "name", label: "Name", render: (r) => <div><div className="font-medium text-slate-800">{r.name} {r.is_demo && <Badge tone="violet">demo</Badge>}</div><div className="max-w-xs truncate text-xs text-slate-500">{r.description}</div></div> },
              { key: "source_type", label: "Type", render: (r) => TYPE_LABEL[r.source_type] || r.source_type },
              { key: "status", label: "Status", render: (r) => <Badge tone={statusTone(r.status)}>{r.status}</Badge> },
              { key: "schema", label: "Columns", render: (r) => r.schema?.length ?? "—" },
              { key: "refresh_schedule", label: "Schedule", render: (r) => r.refresh_schedule || "manual" },
              { key: "target_dataset", label: "Lands in", render: (r) => <code className="text-xs">{r.target_dataset}</code> },
              { key: "last_success_at", label: "Last success", render: (r) => fmtDate(r.last_success_at) },
              { key: "secrets_set", label: "Secrets", render: (r) => r.secrets_set.length ? <Badge tone="green">{r.secrets_set.join(", ")} (encrypted)</Badge> : "—" },
            ]} />
          )}
        </Async>
      </Card>
    </div>
  );
}
