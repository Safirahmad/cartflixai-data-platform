import React, { useEffect, useMemo, useState } from "react";
import { Card, BarList, Table, NoData, ComingSoon, Badge, compact, duration, shortDate, dateTime, statusTone,
  BLUE, RED, GREEN, AMBER, PURPLE, PINK } from "./AnalyticsUI";

const DOT: Record<string, string> = { grey: "#9CA3AF", green: GREEN, red: RED, blue: BLUE, amber: AMBER, purple: PURPLE, pink: PINK };
const RANGES: Record<string, number> = { "Last 7 days": 7, "Last 30 days": 30, "Last 90 days": 90, "All time": 100000 };

export default function User360Tab({ data, userId, setUserId }:
  { data: { default_user_id: number | null; users: Record<string, any> } | null;
    userId: number | null; setUserId: (id: number) => void }) {
  const [q, setQ] = useState("");
  const [range, setRange] = useState("Last 30 days");
  const [msg, setMsg] = useState<string | null>(null);
  const users = data?.users ?? {};
  const current = userId ?? data?.default_user_id ?? null;
  const u = current !== null ? users[String(current)] : null;

  useEffect(() => { if (u) setQ(u.profile.label); }, [current]);  // eslint-disable-line

  const open = () => {
    const s = q.trim().toLowerCase().replace(/^u-/, "");
    const hit = Object.values(users).find((x: any) =>
      String(x.profile.user_id) === s || x.profile.label.toLowerCase().includes(q.trim().toLowerCase()) ||
      (x.profile.name || "").toLowerCase().includes(q.trim().toLowerCase()));
    if (hit) { setUserId((hit as any).profile.user_id); setMsg(null); } else setMsg("No user found. Search by user ID or name.");
  };

  const cutoff = useMemo(() => Date.now() - RANGES[range] * 86400000, [range]);
  if (!data) return <NoData what="User 360" />;

  const timeline = (u?.timeline ?? []).filter((t: any) => new Date(t.ts).getTime() >= cutoff);
  const p = u?.profile;
  const st = u?.stats;
  const stats = st ? [
    ["Sessions", st.sessions === null ? "—" : compact(st.sessions)],
    ["Videos watched", compact(st.videos_watched)],
    ["Watch time", duration(st.watch_seconds)],
    ["Likes", compact(st.likes)],
    ["Searches", st.searches === null ? "—" : compact(st.searches)],
    ["AI generations", compact(st.ai_generations)],
  ] : [];

  return (
    <>
      <p className="text-[12px] text-white/50 mb-1.5">Search user ID or name</p>
      <div className="flex flex-wrap gap-2 mb-4">
        <input value={q} onChange={(e) => setQ(e.target.value)} onKeyDown={(e) => e.key === "Enter" && open()}
               placeholder="U-112" list="cf-users"
               className="flex-1 min-w-[220px] bg-[#11141B] border border-white/[0.07] rounded-xl px-4 py-2.5 text-[14px] text-white outline-none" />
        <datalist id="cf-users">
          {Object.values(users).map((x: any) => <option key={x.profile.user_id} value={x.profile.label} />)}
        </datalist>
        <button onClick={open} className="px-5 py-2.5 rounded-xl bg-[#FF003C] text-white text-[14px] font-semibold">Open user</button>
        <label className="inline-flex items-center gap-2 bg-[#11141B] border border-white/[0.07] rounded-xl px-3">
          <span className="text-[12px] text-white/40">Date:</span>
          <select value={range} onChange={(e) => setRange(e.target.value)} className="bg-transparent text-[13px] text-white outline-none">
            {Object.keys(RANGES).map((r) => <option key={r} className="bg-[#141414]">{r}</option>)}
          </select>
        </label>
      </div>
      {msg && <p className="text-[13px] text-[#FF4D6D] mb-3">{msg}</p>}
      {!u ? <NoData what="this user" /> : (
        <>
          <Card className="mb-4">
            <div className="flex flex-wrap items-center gap-6">
              <div className="flex items-center gap-4 flex-1 min-w-[280px]">
                <div className="w-14 h-14 rounded-full bg-[#2A3242] flex items-center justify-center text-white font-bold text-lg">
                  {p.initials}
                </div>
                <div>
                  <p className="text-[20px] font-bold text-white">{p.label}</p>
                  <p className="text-[13px] text-white/55">
                    {p.country} · {p.device} · Joined {p.joined ? shortDate(p.joined) : "—"} · Last seen {dateTime(p.last_seen)}
                  </p>
                  <div className="flex gap-2 mt-1.5">
                    <Badge text={`${p.plan} plan`} tone="blue" />
                    <Badge text={p.status || "—"} tone={statusTone(p.status)} />
                  </div>
                </div>
              </div>
              <div className="grid grid-cols-3 md:grid-cols-6 gap-6">
                {stats.map(([k, v]) => (
                  <div key={k}><p className="text-[12px] text-white/50">{k}</p><p className="text-[20px] font-bold text-white">{v}</p></div>
                ))}
              </div>
            </div>
          </Card>
          <div className="grid grid-cols-1 xl:grid-cols-3 gap-4 mb-4">
            <Card title="Activity timeline" right="Every action, newest first" className="xl:col-span-2">
              {timeline.length === 0 ? <p className="text-[13px] text-white/35 py-6 text-center">No activity in this period</p> : (
                <div className="divide-y divide-white/[0.06]">
                  {timeline.map((t: any, i: number) => (
                    <div key={i} className="flex gap-5 py-3">
                      <span className="text-[12px] text-white/45 w-28 shrink-0">{dateTime(t.ts)}</span>
                      <span className="w-2.5 h-2.5 rounded-full mt-1.5 shrink-0"
                            style={{ background: DOT[u.timeline_types?.[t.type] ?? "grey"] }} />
                      <div>
                        <p className="text-[14px] text-white">{t.title}</p>
                        <p className="text-[12px] text-white/50">{t.detail}</p>
                      </div>
                    </div>
                  ))}
                </div>
              )}
            </Card>
            <div className="space-y-4">
              <Card title="Favourite categories">
                <BarList items={u.favourite_categories} label="category" value="pct" right={(c) => `${Math.round(c.pct)}%`} />
              </Card>
              <Card title="Recommended next" right="From the recommendation model">
                {u.recommended_tracked ? (
                  <Table rows={u.recommended} cols={[
                    { key: "title", label: "Video", render: (r) => `${r.title} · ${r.category}` },
                    { key: "match_pct", label: "Match", align: "right", render: (r) => `${r.match_pct}% match` },
                  ]} />
                ) : <ComingSoon />}
              </Card>
            </div>
          </div>
          <Card title="Sessions">
            {u.sessions_tracked ? (
              <Table rows={u.sessions} cols={[
                { key: "date", label: "Date", render: (s) => shortDate(s.date) },
                { key: "start", label: "Start" },
                { key: "duration_min", label: "Duration", align: "right", render: (s) => `${s.duration_min} min` },
                { key: "device", label: "Device" },
                { key: "videos", label: "Videos", align: "right" },
                { key: "watch_min", label: "Watch time", align: "right", render: (s) => `${s.watch_min} min` },
                { key: "came_from", label: "Came from" },
              ]} />
            ) : <ComingSoon />}
          </Card>
        </>
      )}
    </>
  );
}
