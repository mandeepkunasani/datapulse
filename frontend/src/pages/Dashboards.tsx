import { useState } from "react";
import { Link, useNavigate } from "react-router-dom";
import { Plus } from "lucide-react";
import { api } from "../lib/api";
import { useAuth } from "../lib/auth";
import { fmtDate, useApi } from "../lib/hooks";
import { Async, Badge, Button, Card, Field, inputCls, Modal, PageHeader } from "../components/ui";

export default function Dashboards() {
  const { data, loading, error, reload } = useApi<any[]>("/dashboards");
  const { hasRole } = useAuth();
  const nav = useNavigate();
  const [open, setOpen] = useState(false);
  const [name, setName] = useState("");
  const create = async () => {
    const d = await api<any>("/dashboards", { method: "POST", json: { name, widgets: [{ id: "w1", title: "Row count", type: "kpi", sql: "SELECT count(*) AS n FROM sales_orders", y: ["n"], w: 1 }] } });
    nav(`/dashboards/${d.id}?edit=1`);
  };
  return (
    <div>
      <PageHeader title="Dashboards" subtitle="Charts are live queries over processed datasets — nothing is hard-coded." actions={hasRole("owner", "engineer", "analyst") && <Button onClick={() => setOpen(true)}><Plus className="h-4 w-4" /> New dashboard</Button>} />
      <Async loading={loading} error={error} data={data} onRetry={reload}>
        {(rows) => (
          <div className="grid gap-4 md:grid-cols-2 xl:grid-cols-4">
            {rows.map((d) => (
              <Link key={d.id} to={`/dashboards/${d.id}`}>
                <Card className="h-full transition hover:border-brand-500" title={d.name} actions={d.is_demo && <Badge tone="violet">demo</Badge>}>
                  <p className="text-sm text-slate-600">{d.description || "—"}</p>
                  <p className="mt-2 text-xs text-slate-400">{d.widgets.length} widgets · updated {fmtDate(d.updated_at)}</p>
                </Card>
              </Link>
            ))}
          </div>
        )}
      </Async>
      <Modal open={open} onClose={() => setOpen(false)} title="New dashboard">
        <Field label="Name"><input className={inputCls} value={name} onChange={(e) => setName(e.target.value)} /></Field>
        <Button className="mt-3" disabled={!name} onClick={create}>Create</Button>
      </Modal>
    </div>
  );
}
