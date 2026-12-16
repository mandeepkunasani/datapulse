import { useMemo } from "react";
import { useNavigate, useSearchParams } from "react-router-dom";
import { Background, Controls, Edge, MarkerType, Node, ReactFlow } from "@xyflow/react";
import "@xyflow/react/dist/style.css";
import { useApi } from "../lib/hooks";
import { Async, Badge, Button, Card, PageHeader } from "../components/ui";

const KIND_STYLE: Record<string, string> = { source: "#0891b2", dataset: "#10b981", pipeline: "#8b5cf6", transformation: "#f59e0b", dashboard: "#ec4899" };
const STATUS_DOT: Record<string, string> = { success: "#10b981", fresh: "#10b981", active: "#10b981", running: "#0ea5e9", ok: "#94a3b8", failed: "#ef4444", error: "#ef4444", stale: "#f59e0b", old: "#f59e0b", never: "#cbd5e1" };

/** Longest-path layering so data flows left → right: Source → Ingestion → Transformation → Dataset → Dashboard. */
function layout(nodes: any[], edges: any[]) {
  const layer: Record<string, number> = {};
  nodes.forEach((n) => (layer[n.id] = 0));
  for (let i = 0; i < nodes.length; i++) {
    let changed = false;
    for (const e of edges) if (layer[e.target] !== undefined && layer[e.source] !== undefined && layer[e.target] < layer[e.source] + 1) { layer[e.target] = layer[e.source] + 1; changed = true; }
    if (!changed) break;
  }
  // pull nodes right so each sits just before its nearest child (avoids every root piling up in column 0)
  for (let pass = 0; pass < 3; pass++) {
    for (const n of nodes) {
      const kids = edges.filter((e) => e.source === n.id).map((e) => layer[e.target]).filter((v) => v !== undefined);
      if (kids.length) layer[n.id] = Math.max(layer[n.id], Math.min(...kids) - 1);
    }
  }
  const rows: Record<number, number> = {};
  return nodes.map((n) => {
    const l = layer[n.id];
    const r = (rows[l] = (rows[l] ?? -1) + 1);
    return { ...n, position: { x: l * 260, y: r * 95 } };
  });
}

export default function Lineage() {
  const [sp, setSp] = useSearchParams();
  const focus = sp.get("focus");
  const { data, loading, error, reload } = useApi<any>(`/lineage${focus ? `?focus=${encodeURIComponent(focus)}` : ""}`);
  const nav = useNavigate();
  const graph = useMemo(() => {
    if (!data) return { nodes: [] as Node[], edges: [] as Edge[] };
    const laid = layout(data.nodes, data.edges);
    const nodes: Node[] = laid.map((n: any) => ({
      id: n.id, position: n.position, data: {
        label: (
          <div className="text-left">
            <div className="flex items-center gap-1.5 text-[10px] uppercase tracking-wide" style={{ color: KIND_STYLE[n.kind] }}><span className="inline-block h-2 w-2 rounded-full" style={{ background: STATUS_DOT[n.status] || "#cbd5e1" }} />{n.kind}</div>
            <div className="truncate text-xs font-semibold text-slate-800">{n.label}</div>
            <div className="truncate text-[10px] text-slate-500">{n.sub}</div>
          </div>
        ), link: n.link,
      },
      style: { width: 210, borderRadius: 10, border: `1px solid ${KIND_STYLE[n.kind]}55`, borderLeft: `4px solid ${KIND_STYLE[n.kind]}`, padding: 8, background: n.id === focus ? "#ecfeff" : "white" },
      sourcePosition: "right" as any, targetPosition: "left" as any,
    }));
    const edges: Edge[] = data.edges.map((e: any, i: number) => ({ id: `e${i}`, source: e.source, target: e.target, label: e.label, labelStyle: { fontSize: 9 }, markerEnd: { type: MarkerType.ArrowClosed }, style: { stroke: "#94a3b8" } }));
    return { nodes, edges };
  }, [data, focus]);

  return (
    <div>
      <PageHeader title="Data lineage explorer" subtitle="Source → ingestion → transformation/pipeline → dataset → dashboard. Click a node to focus it; double-click to open it."
        actions={focus && <Button variant="secondary" onClick={() => setSp({})}>Show full graph</Button>} />
      <div className="mb-3 flex flex-wrap gap-2">{Object.entries(KIND_STYLE).map(([k, c]) => <span key={k} className="flex items-center gap-1 text-xs"><span className="h-3 w-3 rounded" style={{ background: c }} />{k}</span>)}{focus && <Badge tone="blue">focused: {focus}</Badge>}</div>
      <Card>
        <Async loading={loading} error={error} data={data} onRetry={reload} empty={(d) => d.nodes.length === 0}>
          {() => (
            <div style={{ height: 620 }}>
              <ReactFlow nodes={graph.nodes} edges={graph.edges} fitView minZoom={0.2} nodesDraggable onNodeClick={(_, n) => setSp({ focus: n.id })} onNodeDoubleClick={(_, n) => (n.data as any).link && nav((n.data as any).link)} proOptions={{ hideAttribution: true }}>
                <Background /><Controls />
              </ReactFlow>
            </div>
          )}
        </Async>
      </Card>
    </div>
  );
}
