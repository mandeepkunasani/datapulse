import { Area, AreaChart, Bar, BarChart, CartesianGrid, Cell, Legend, Line, LineChart, Pie, PieChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { Empty, Table } from "./ui";

export const PALETTE = ["#0891b2", "#f59e0b", "#8b5cf6", "#10b981", "#ef4444", "#64748b", "#ec4899", "#14b8a6"];

export type QueryResult = { columns: string[]; rows: any[][]; row_count?: number; truncated?: boolean; duration_ms?: number; error?: string };

export function toObjects(r: QueryResult) {
  return r.rows.map((row) => Object.fromEntries(r.columns.map((c, i) => [c, row[i]])));
}

/** Render a query result as kpi | bar | line | area | pie | table. */
export function ResultChart({ result, type, x, y, height = 240 }: { result: QueryResult; type: string; x?: string | null; y?: string[]; height?: number }) {
  if (result.error) return <div className="rounded bg-rose-50 p-3 text-xs text-rose-700">{result.error}</div>;
  if (!result.rows.length) return <Empty title="No rows yet" hint="Live widgets fill as streaming windows close; batch widgets after a pipeline run." />;
  const data = toObjects(result);
  const xKey = x || result.columns[0];
  const yKeys = y && y.length ? y : result.columns.filter((c) => c !== xKey && typeof data[0][c] === "number");
  if (type === "kpi") {
    const v = data[0][yKeys[0] || result.columns[0]];
    return <div className="py-4 text-3xl font-semibold tabular-nums text-slate-900">{typeof v === "number" ? v.toLocaleString() : String(v ?? "—")}</div>;
  }
  if (type === "table") {
    return <div className="max-h-80 overflow-auto"><Table rows={data.map((d, i) => ({ ...d, id: i }))} columns={result.columns.map((c) => ({ key: c, label: c }))} /></div>;
  }
  return (
    <div style={{ height }}>
      <ResponsiveContainer>
        {type === "pie" ? (
          <PieChart>
            <Pie data={data} dataKey={yKeys[0]} nameKey={xKey} outerRadius="80%" label>
              {data.map((_, i) => <Cell key={i} fill={PALETTE[i % PALETTE.length]} />)}
            </Pie>
            <Tooltip /><Legend />
          </PieChart>
        ) : type === "line" ? (
          <LineChart data={data}><CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" /><XAxis dataKey={xKey} fontSize={11} minTickGap={16} /><YAxis fontSize={11} /><Tooltip />{yKeys.length > 1 && <Legend />}
            {yKeys.map((k, i) => <Line key={k} type="monotone" dataKey={k} stroke={PALETTE[i % PALETTE.length]} dot={false} strokeWidth={2} />)}</LineChart>
        ) : type === "area" ? (
          <AreaChart data={data}><CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" /><XAxis dataKey={xKey} fontSize={11} minTickGap={16} /><YAxis fontSize={11} /><Tooltip />
            {yKeys.map((k, i) => <Area key={k} type="monotone" dataKey={k} stroke={PALETTE[i % PALETTE.length]} fill={PALETTE[i % PALETTE.length]} fillOpacity={0.2} />)}</AreaChart>
        ) : (
          <BarChart data={data}><CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" /><XAxis dataKey={xKey} fontSize={11} /><YAxis fontSize={11} /><Tooltip />{yKeys.length > 1 && <Legend />}
            {yKeys.map((k, i) => <Bar key={k} dataKey={k} fill={PALETTE[i % PALETTE.length]} />)}</BarChart>
        )}
      </ResponsiveContainer>
    </div>
  );
}
