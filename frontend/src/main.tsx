import "./lib/backend";
import React from "react";
import ReactDOM from "react-dom/client";
import { BrowserRouter, Route, Routes } from "react-router-dom";
import { Activity, BarChart3, Database, FileSearch, GitBranch, Inbox, LayoutDashboard, LayoutGrid, Plug, Settings, ShieldCheck, Terminal, Wand2, Workflow, Zap } from "lucide-react";
import "./index.css";
import { AuthProvider, useAuth } from "./lib/auth";
import { workspace } from "./lib/api";
import { NavGroup, Shell } from "./components/Shell";
import { LoginPage } from "./components/LoginPage";
import Overview from "./pages/Overview";
import Sources from "./pages/Sources";
import SourceConfig from "./pages/SourceConfig";
import IngestionMonitor from "./pages/IngestionMonitor";
import Pipelines from "./pages/Pipelines";
import PipelineBuilder from "./pages/PipelineBuilder";
import Runs from "./pages/Runs";
import RunDetail from "./pages/RunDetail";
import Transformations from "./pages/Transformations";
import Quality from "./pages/Quality";
import Datasets from "./pages/Datasets";
import DatasetDetail from "./pages/DatasetDetail";
import SqlWorkspace from "./pages/SqlWorkspace";
import Dashboards from "./pages/Dashboards";
import DashboardView from "./pages/DashboardView";
import Lineage from "./pages/Lineage";
import SystemPage from "./pages/SystemPage";
import Admin from "./pages/Admin";

const groups: NavGroup[] = [
  { items: [{ to: "/", label: "Overview", icon: <LayoutDashboard /> }] },
  { title: "Ingest", items: [
    { to: "/sources", label: "Data sources", icon: <Plug /> },
    { to: "/ingestion", label: "Ingestion monitor", icon: <Inbox /> },
  ] },
  { title: "Process", items: [
    { to: "/pipelines", label: "Pipelines", icon: <Workflow /> },
    { to: "/runs", label: "Execution history", icon: <Zap /> },
    { to: "/transformations", label: "Transformations", icon: <Wand2 /> },
    { to: "/quality", label: "Data quality", icon: <ShieldCheck /> },
  ] },
  { title: "Analyse", items: [
    { to: "/datasets", label: "Dataset catalogue", icon: <Database /> },
    { to: "/sql", label: "SQL workspace", icon: <Terminal />, roles: ["owner", "engineer", "analyst"] },
    { to: "/dashboards", label: "Dashboards", icon: <LayoutGrid /> },
    { to: "/lineage", label: "Lineage", icon: <GitBranch /> },
  ] },
  { title: "Platform", items: [
    { to: "/system", label: "System monitoring", icon: <Activity /> },
    { to: "/admin", label: "Admin settings", icon: <Settings /> },
  ] },
];

function WorkspaceSwitcher() {
  const { user } = useAuth();
  if (!user?.workspaces || user.workspaces.length < 2) return user?.workspaces?.length ? <span className="text-xs text-slate-500">{user.workspaces[0].name}</span> : null;
  return (
    <select aria-label="Workspace" className="rounded-lg border border-slate-300 px-2 py-1 text-xs" value={user.workspace_id ?? ""}
      onChange={(e) => { workspace.set(Number(e.target.value)); window.location.href = "/"; }}>
      {user.workspaces.map((w: any) => <option key={w.id} value={w.id}>{w.name} ({w.role})</option>)}
    </select>
  );
}

const demo = [
  { email: "admin@datapulse.local", password: "Admin@12345", role: "Owner (both workspaces)" },
  { email: "engineer@datapulse.local", password: "Engineer@12345", role: "Data engineer" },
  { email: "analyst@datapulse.local", password: "Analyst@12345", role: "Analyst" },
  { email: "viewer@datapulse.local", password: "Viewer@12345", role: "Viewer" },
];

ReactDOM.createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <BrowserRouter>
      <AuthProvider>
        <Routes>
          <Route path="/login" element={<LoginPage appName="DataPulse" tagline="Streaming ETL, data lake & analytics" logo={<BarChart3 className="h-5 w-5" />} demoAccounts={demo} />} />
          <Route element={<Shell appName="DataPulse" tagline="Data engineering platform" logo={<BarChart3 className="h-4 w-4" />} groups={groups} headerExtra={<WorkspaceSwitcher />} footer={<><FileSearch className="inline h-3 w-3" /> Demo sources are synthetic.</>} />}>
            <Route index element={<Overview />} />
            <Route path="sources" element={<Sources />} />
            <Route path="sources/new" element={<SourceConfig />} />
            <Route path="sources/:id" element={<SourceConfig />} />
            <Route path="ingestion" element={<IngestionMonitor />} />
            <Route path="pipelines" element={<Pipelines />} />
            <Route path="pipelines/new" element={<PipelineBuilder />} />
            <Route path="pipelines/:id" element={<PipelineBuilder />} />
            <Route path="runs" element={<Runs />} />
            <Route path="runs/:id" element={<RunDetail />} />
            <Route path="transformations" element={<Transformations />} />
            <Route path="quality" element={<Quality />} />
            <Route path="datasets" element={<Datasets />} />
            <Route path="datasets/:id" element={<DatasetDetail />} />
            <Route path="sql" element={<SqlWorkspace />} />
            <Route path="dashboards" element={<Dashboards />} />
            <Route path="dashboards/:id" element={<DashboardView />} />
            <Route path="lineage" element={<Lineage />} />
            <Route path="system" element={<SystemPage />} />
            <Route path="admin" element={<Admin />} />
          </Route>
        </Routes>
      </AuthProvider>
    </BrowserRouter>
  </React.StrictMode>
);
