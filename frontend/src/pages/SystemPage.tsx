import { useApi } from "../lib/hooks";
import { Async, Badge, Card, PageHeader, statusTone } from "../components/ui";

const LINKS: Record<string, string> = { airflow: "http://localhost:8080", kafka: "http://localhost:8082", data_lake: "http://localhost:9001", stream_engine: "http://localhost:4040" };

export default function SystemPage() {
  const { data, loading, error, reload } = useApi<any>("/system/health", 5000);
  return (
    <div>
      <PageHeader title="System monitoring" subtitle="Service health across the stack. Prometheus scrapes /metrics; Grafana (port 3001) has a provisioned DataPulse dashboard." />
      <Async loading={loading} error={error} data={data} onRetry={reload}>
        {(h) => (
          <div className="grid gap-4 md:grid-cols-2 xl:grid-cols-3">
            {Object.entries(h).map(([k, v]: any) => (
              <Card key={k} title={k.replace("_", " ")} actions={<Badge tone={statusTone(v.status === "not_configured" ? "pending" : v.status === "idle" ? "pending" : v.status)}>{v.status.replace("_", " ")}</Badge>}>
                <pre className="max-h-48 overflow-auto text-[11px] text-slate-600">{JSON.stringify(Object.fromEntries(Object.entries(v).filter(([kk]) => kk !== "status")), null, 2)}</pre>
                {LINKS[k] && <a className="text-xs text-brand-700" href={LINKS[k]} target="_blank" rel="noreferrer">Open UI →</a>}
              </Card>
            ))}
            <Card title="Observability endpoints">
              <ul className="space-y-1 text-xs">
                <li><a className="text-brand-700" href="http://localhost:3001" target="_blank" rel="noreferrer">Grafana</a> — pipeline, streaming, quality and query metrics</li>
                <li><a className="text-brand-700" href="http://localhost:9090" target="_blank" rel="noreferrer">Prometheus</a> — raw metrics</li>
                <li><a className="text-brand-700" href="http://localhost:8000/metrics" target="_blank" rel="noreferrer">/metrics</a> — API exporter</li>
              </ul>
            </Card>
          </div>
        )}
      </Async>
    </div>
  );
}
