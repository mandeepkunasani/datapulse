import { useState } from "react";
import { api } from "../lib/api";
import { useAuth } from "../lib/auth";
import { fmtDate, useApi } from "../lib/hooks";
import { Async, Badge, Button, Card, ErrorBox, inputCls, PageHeader, Table } from "../components/ui";

export default function Admin() {
  const { user, hasRole } = useAuth();
  const isOwner = hasRole("owner");
  const members = useApi<any[]>(isOwner ? "/workspace/members" : null);
  const logs = useApi<any[]>(isOwner ? "/audit-logs" : null);
  const notes = useApi<any[]>("/notifications");
  const [f, setF] = useState({ email: "", full_name: "", role: "analyst", password: "" });
  const [err, setErr] = useState<string | null>(null);
  const run = async (fn: () => Promise<any>) => { setErr(null); try { await fn(); members.reload(true); logs.reload(true); } catch (e: any) { setErr(e.message); } };
  const ws = user?.workspaces?.find((w: any) => w.id === user.workspace_id);
  return (
    <div className="space-y-4">
      <PageHeader title="Admin settings" subtitle={<>Workspace <b>{ws?.name}</b> · your role: <Badge>{user?.role}</Badge></>} />
      {err && <ErrorBox error={err} />}
      <div className="grid gap-4 lg:grid-cols-3">
        <Card title="Roles">
          <ul className="space-y-1 text-xs text-slate-600">
            <li><b>owner</b> — everything, members, audit log</li>
            <li><b>engineer</b> — sources, credentials, pipelines, transformations, streams</li>
            <li><b>analyst</b> — SQL workspace, downloads, dashboards</li>
            <li><b>viewer</b> — read catalogues, dashboards and monitoring</li>
          </ul>
          <p className="mt-3 text-[11px] text-slate-500">Workspaces are isolated: datasets, queries and lineage never cross workspace boundaries. Secrets come from environment variables (.env); source credentials are Fernet-encrypted.</p>
        </Card>
        <Card title="Notifications" className="lg:col-span-2" actions={<Button size="sm" variant="ghost" onClick={() => api("/notifications/read", { method: "POST" }).then(() => notes.reload(true))}>Mark all read</Button>}>
          <ul className="max-h-56 space-y-1 overflow-y-auto text-xs">{(notes.data || []).map((n) => <li key={n.id} className={n.read ? "text-slate-400" : ""}><Badge tone={n.level === "error" ? "red" : "amber"}>{n.level}</Badge> {n.title} · {fmtDate(n.created_at)}</li>)}
            {notes.data?.length === 0 && <li className="text-slate-500">No notifications.</li>}</ul>
        </Card>
      </div>
      {isOwner ? (
        <>
          <Card title="Workspace members">
            <Async loading={members.loading} error={members.error} data={members.data}>
              {(rows) => <Table rows={rows.map((r) => ({ ...r, id: r.user_id }))} columns={[
                { key: "full_name", label: "Name" }, { key: "email", label: "Email" },
                { key: "role", label: "Role", render: (m) => <select aria-label={`Role of ${m.email}`} disabled={m.user_id === user?.id} className="rounded border px-1 text-xs" value={m.role} onChange={(e) => run(() => api("/workspace/members", { method: "POST", json: { email: m.email, role: e.target.value } }))}>{["owner", "engineer", "analyst", "viewer"].map((r) => <option key={r}>{r}</option>)}</select> },
                { key: "x", label: "", render: (m) => m.user_id !== user?.id && <Button size="sm" variant="ghost" onClick={() => run(() => api(`/workspace/members/${m.user_id}`, { method: "DELETE" }))}>Remove</Button> },
              ]} />}
            </Async>
            <div className="mt-3 grid gap-2 md:grid-cols-5">
              <input className={inputCls} placeholder="email" value={f.email} onChange={(e) => setF({ ...f, email: e.target.value })} />
              <input className={inputCls} placeholder="full name (new users)" value={f.full_name} onChange={(e) => setF({ ...f, full_name: e.target.value })} />
              <select className={inputCls} value={f.role} onChange={(e) => setF({ ...f, role: e.target.value })}>{["owner", "engineer", "analyst", "viewer"].map((r) => <option key={r}>{r}</option>)}</select>
              <input className={inputCls} type="password" placeholder="password (new users, 10+)" value={f.password} onChange={(e) => setF({ ...f, password: e.target.value })} />
              <Button onClick={() => run(() => api("/workspace/members", { method: "POST", json: { ...f, full_name: f.full_name || null, password: f.password || null } }))}>Add / update</Button>
            </div>
          </Card>
          <Card title="Audit log">
            <Async loading={logs.loading} error={logs.error} data={logs.data}>
              {(rows) => <div className="max-h-96 overflow-auto"><Table rows={rows} columns={[
                { key: "created_at", label: "Time", render: (r) => fmtDate(r.created_at) }, { key: "user", label: "User" }, { key: "action", label: "Action", render: (r) => <code className="text-xs">{r.action}</code> },
                { key: "entity", label: "Entity" }, { key: "details", label: "Details (credentials redacted)", render: (r) => <code className="block max-w-md truncate text-[11px]">{r.details ? JSON.stringify(r.details) : ""}</code> },
              ]} /></div>}
            </Async>
          </Card>
        </>
      ) : <p className="text-sm text-slate-500">Member management and the audit log are available to workspace owners.</p>}
    </div>
  );
}
