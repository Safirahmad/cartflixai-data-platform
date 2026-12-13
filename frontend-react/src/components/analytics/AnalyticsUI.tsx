import React from "react";
import {
  ResponsiveContainer, BarChart, Bar, XAxis, YAxis, Tooltip, Cell, PieChart, Pie,
} from "recharts";
import type { Kpi } from "../../services/analyticsService";

// ---------- colours (same as the design) ----------
export const BLUE = "#4F8CFF";
export const RED = "#FF003C";
export const GREY = "#3A4250";
export const GREEN = "#22C55E";
export const AMBER = "#F5A524";
export const PURPLE = "#A855F7";
export const PINK = "#F472B6";

// ---------- number formatting ----------
export function compact(n: number | null | undefined): string {
  if (n === null || n === undefined) return "—";
  const a = Math.abs(n);
  if (a >= 1_000_000) return (n / 1_000_000).toFixed(a >= 10_000_000 ? 1 : 2).replace(/\.0+$/, "") + "M";
  if (a >= 1_000) return (n / 1_000).toFixed(a >= 100_000 ? 0 : 1).replace(/\.0$/, "") + "K";
  return Number.isInteger(n) ? n.toLocaleString() : n.toLocaleString(undefined, { maximumFractionDigits: 1 });
}

export function usd(n: number | null | undefined, digits?: number): string {
  if (n === null || n === undefined) return "—";
  const d = digits ?? (Math.abs(n) < 1 && n !== 0 ? 3 : n % 1 === 0 ? 0 : 2);
  return "$" + n.toLocaleString(undefined, { minimumFractionDigits: d, maximumFractionDigits: d });
}

export function duration(sec: number | null | undefined): string {
  if (sec === null || sec === undefined) return "—";
  const s = Math.round(sec);
  if (s < 60) return `${s} s`;
  const h = Math.floor(s / 3600), m = Math.floor((s % 3600) / 60), r = s % 60;
  if (h > 0) return `${h}h ${String(m).padStart(2, "0")}m`;
  return `${m}m ${String(r).padStart(2, "0")}s`;
}

export function pct(n: number | null | undefined, d = 0): string {
  return n === null || n === undefined ? "—" : `${n.toFixed(d)}%`;
}

export function shortDate(iso: string): string {
  const d = new Date(iso.length === 10 ? iso + "T00:00:00" : iso);
  return d.toLocaleDateString(undefined, { day: "numeric", month: "short" });
}

export function dateTime(iso: string | null | undefined): string {
  if (!iso) return "—";
  const d = new Date(iso);
  const today = new Date();
  const yest = new Date(); yest.setDate(today.getDate() - 1);
  const t = d.toLocaleTimeString(undefined, { hour: "2-digit", minute: "2-digit", hour12: false });
  if (d.toDateString() === today.toDateString()) return `Today ${t}`;
  if (d.toDateString() === yest.toDateString()) return `Yesterday`;
  return `${shortDate(iso)} ${t}`;
}

function kpiValue(k: Kpi): string {
  if (!k.tracked || k.value === null) return "—";
  switch (k.unit) {
    case "usd": return usd(k.value);
    case "seconds": return duration(k.value);
    case "pct": return pct(k.value, k.value % 1 === 0 ? 0 : 1);
    case "ratio": return k.value.toFixed(1);
    default: return compact(k.value);
  }
}

function kpiChange(k: Kpi): string {
  if (k.change === null) return "new";
  const v = Math.abs(k.change);
  if (k.change_type === "pts") return `${v.toFixed(1)} pts`;
  if (k.change_type === "abs") return k.unit === "seconds" ? `${Math.round(v)} s` : k.unit === "usd" ? usd(v) : compact(v);
  return `${v.toFixed(1)}%`;
}

// ---------- building blocks ----------
export function Card({ title, right, children, className = "" }:
  { title?: string; right?: React.ReactNode; children: React.ReactNode; className?: string }) {
  return (
    <div className={`bg-[#11141B] border border-white/[0.07] rounded-2xl p-5 ${className}`}>
      {(title || right) && (
        <div className="flex items-baseline justify-between gap-3 mb-4">
          {title && <h3 className="text-[15px] font-semibold text-white">{title}</h3>}
          {right && <span className="text-[12px] text-white/45">{right}</span>}
        </div>
      )}
      {children}
    </div>
  );
}

export function KpiRow({ kpis, period }: { kpis: Kpi[]; period: string }) {
  const days = period.replace("d", "");
  return (
    <div className="grid grid-cols-2 md:grid-cols-3 xl:grid-cols-6 gap-3 mb-4">
      {kpis.map((k) => {
        const up = (k.change ?? 0) >= 0;
        const good = k.better === "up" ? up : !up;
        return (
          <div key={k.label} className="bg-[#11141B] border border-white/[0.07] rounded-2xl p-4">
            <p className="text-[12px] text-white/50">{k.label}</p>
            <p className="text-[26px] font-bold text-white mt-1 leading-tight">{kpiValue(k)}</p>
            {k.tracked ? (
              <p className="text-[12px] mt-1 text-white/45">
                {k.change !== null && (
                  <span style={{ color: good ? GREEN : RED }}>{up ? "▲" : "▼"} {kpiChange(k)} </span>
                )}
                {k.change === null && <span className="text-white/60">new </span>}
                vs last {days} days
              </p>
            ) : (
              <ComingSoon small />
            )}
          </div>
        );
      })}
    </div>
  );
}

export function ComingSoon({ small = false, text = "Coming soon" }: { small?: boolean; text?: string }) {
  return small ? (
    <p className="text-[12px] mt-1 text-white/35">{text}</p>
  ) : (
    <div className="flex items-center justify-center py-10 text-[13px] text-white/35 border border-dashed border-white/10 rounded-xl">
      {text}: this data is not recorded yet
    </div>
  );
}

export function NoData({ what }: { what: string }) {
  return (
    <div className="bg-[#11141B] border border-dashed border-white/10 rounded-2xl p-10 text-center">
      <p className="text-sm text-white font-semibold">No data for {what} yet.</p>
      <p className="text-[12px] text-white/45 mt-1">This section fills in after the next Databricks run (02:30 UTC).</p>
    </div>
  );
}

// Horizontal "name ........ value" list with a thin bar (Views by country, categories…)
export function BarList({ items, label, value, format = compact, color = RED, right }:
  { items: any[]; label: string; value: string; format?: (n: number) => string; color?: string;
    right?: (it: any) => string }) {
  const max = Math.max(1, ...items.map((i) => i[value] || 0));
  if (!items.length) return <p className="text-[13px] text-white/35 py-6 text-center">No data in this period</p>;
  return (
    <div className="space-y-3">
      {items.map((it) => (
        <div key={it[label]}>
          <div className="flex justify-between text-[13px] mb-1.5">
            <span className="text-white">{it[label]}</span>
            <span className="text-white/60">{right ? right(it) : format(it[value] || 0)}</span>
          </div>
          <div className="h-1.5 rounded-full bg-white/[0.06]">
            <div className="h-1.5 rounded-full" style={{ width: `${(100 * (it[value] || 0)) / max}%`, background: color }} />
          </div>
        </div>
      ))}
    </div>
  );
}

const axis = { stroke: "rgba(255,255,255,0.35)", fontSize: 11, tickLine: false, axisLine: false } as const;
const tip = {
  contentStyle: { background: "#1A1E27", border: "1px solid rgba(255,255,255,0.1)", borderRadius: 8, fontSize: 12 },
  labelStyle: { color: "#fff" }, cursor: { fill: "rgba(255,255,255,0.04)" },
};

// Simple bar chart. highlightLast = last bar red (like the design).
export function Bars({ data, x, y, color = BLUE, highlightLast = false, height = 260, xFormat, yFormat, name }:
  { data: any[]; x: string; y: string; color?: string; highlightLast?: boolean; height?: number;
    xFormat?: (v: any) => string; yFormat?: (v: number) => string; name?: string }) {
  return (
    <ResponsiveContainer width="100%" height={height}>
      <BarChart data={data} margin={{ top: 4, right: 4, left: -18, bottom: 0 }}>
        <XAxis dataKey={x} {...axis} tickFormatter={xFormat} minTickGap={24} />
        <YAxis {...axis} tickFormatter={yFormat ?? ((v: number) => compact(v))} />
        <Tooltip {...tip} labelFormatter={xFormat} formatter={(v: any) => [yFormat ? yFormat(v) : compact(v), name ?? y]} />
        <Bar dataKey={y} radius={[3, 3, 0, 0]}>
          {data.map((_, i) => (
            <Cell key={i} fill={highlightLast && i === data.length - 1 ? RED : color} />
          ))}
        </Bar>
      </BarChart>
    </ResponsiveContainer>
  );
}

// Stacked bars (e.g. returning + new, ads + plans)
export function StackedBars({ data, x, series, height = 260, xFormat, yFormat }:
  { data: any[]; x: string; series: { key: string; name: string; color: string }[]; height?: number;
    xFormat?: (v: any) => string; yFormat?: (v: number) => string }) {
  return (
    <>
      <ResponsiveContainer width="100%" height={height}>
        <BarChart data={data} margin={{ top: 4, right: 4, left: -18, bottom: 0 }}>
          <XAxis dataKey={x} {...axis} tickFormatter={xFormat} minTickGap={24} />
          <YAxis {...axis} tickFormatter={yFormat ?? ((v: number) => compact(v))} />
          <Tooltip {...tip} labelFormatter={xFormat} formatter={(v: any, n: any) => [yFormat ? yFormat(v) : compact(v), n]} />
          {series.map((s, i) => (
            <Bar key={s.key} dataKey={s.key} name={s.name} stackId="a" fill={s.color}
                 radius={i === series.length - 1 ? [3, 3, 0, 0] : [0, 0, 0, 0]} />
          ))}
        </BarChart>
      </ResponsiveContainer>
      <Legend items={series.map((s) => ({ label: s.name, color: s.color }))} />
    </>
  );
}

export function Legend({ items }: { items: { label: string; color: string }[] }) {
  return (
    <div className="flex flex-wrap gap-4 mt-2">
      {items.map((i) => (
        <span key={i.label} className="inline-flex items-center gap-1.5 text-[12px] text-white/60">
          <span className="w-2.5 h-2.5 rounded-sm" style={{ background: i.color }} /> {i.label}
        </span>
      ))}
    </div>
  );
}

export function Donut({ items, label, value, total, centerLabel, colors }:
  { items: any[]; label: string; value: string; total: number; centerLabel: string; colors: string[] }) {
  return (
    <div className="flex items-center gap-6">
      <div className="relative w-[170px] h-[170px] shrink-0">
        <ResponsiveContainer width="100%" height="100%">
          <PieChart>
            <Pie data={items.length ? items : [{ [label]: "none", [value]: 1 }]} dataKey={value} nameKey={label}
                 innerRadius={58} outerRadius={82} startAngle={90} endAngle={-270} stroke="none">
              {(items.length ? items : [0]).map((_, i) => <Cell key={i} fill={items.length ? colors[i % colors.length] : GREY} />)}
            </Pie>
          </PieChart>
        </ResponsiveContainer>
        <div className="absolute inset-0 flex flex-col items-center justify-center">
          <span className="text-[22px] font-bold text-white">{compact(total)}</span>
          <span className="text-[11px] text-white/45">{centerLabel}</span>
        </div>
      </div>
      <div className="space-y-2">
        {items.map((it, i) => (
          <div key={it[label]} className="flex items-center gap-2 text-[13px] text-white">
            <span className="w-2.5 h-2.5 rounded-sm" style={{ background: colors[i % colors.length] }} />
            {it[label]} · {pct(it.pct)}
          </div>
        ))}
      </div>
    </div>
  );
}

export function Table({ cols, rows, empty = "No data in this period" }:
  { cols: { key: string; label: string; align?: "right"; render?: (r: any) => React.ReactNode; muted?: boolean }[];
    rows: any[]; empty?: string }) {
  if (!rows.length) return <p className="text-[13px] text-white/35 py-6 text-center">{empty}</p>;
  return (
    <div className="overflow-x-auto">
      <table className="w-full text-[13px]">
        <thead>
          <tr className="text-white/45 border-b border-white/[0.07]">
            {cols.map((c) => (
              <th key={c.key} className={`py-2.5 px-2 font-medium ${c.align === "right" ? "text-right" : "text-left"}`}>{c.label}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((r, i) => (
            <tr key={i} className="border-b border-white/[0.05] last:border-0">
              {cols.map((c) => (
                <td key={c.key} className={`py-2.5 px-2 ${c.align === "right" ? "text-right" : ""} ${c.muted ? "text-white/55" : "text-white"}`}>
                  {c.render ? c.render(r) : r[c.key] ?? "—"}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

export function Badge({ text, tone }: { text: string; tone: "green" | "red" | "grey" | "blue" | "amber" }) {
  const c = { green: GREEN, red: "#FF4D6D", grey: "#9CA3AF", blue: BLUE, amber: AMBER }[tone];
  return (
    <span className="inline-block px-2.5 py-0.5 rounded-full text-[12px] border" style={{ color: c, borderColor: c }}>
      {text}
    </span>
  );
}

export function statusTone(s: string): "green" | "red" | "grey" | "amber" {
  const v = (s || "").toLowerCase();
  if (["paid", "success", "active", "completed"].includes(v)) return "green";
  if (["failed", "stuck"].includes(v)) return "red";
  if (["pending"].includes(v)) return "amber";
  return "grey";
}
