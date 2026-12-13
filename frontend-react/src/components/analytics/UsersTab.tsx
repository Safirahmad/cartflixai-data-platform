import React from "react";
import { Card, KpiRow, BarList, Bars, StackedBars, Table, NoData, compact, duration, shortDate, dateTime,
  BLUE, RED } from "./AnalyticsUI";

function RetentionCell({ v }: { v: number | null }) {
  if (v === null || v === undefined) return <div className="h-9 rounded-md bg-white/[0.04]" />;
  const a = 0.25 + 0.75 * (v / 100);
  return (
    <div className="h-9 rounded-md flex items-center justify-center text-[13px] text-white font-medium"
         style={{ background: `rgba(79,140,255,${a.toFixed(2)})` }}>
      {Math.round(v)}%
    </div>
  );
}

export default function UsersTab({ data, period, onOpenUser }:
  { data: any | null; period: string; onOpenUser: (id: number) => void }) {
  if (!data) return <NoData what="Users" />;
  const r = data.retention;
  return (
    <>
      <KpiRow kpis={data.kpis} period={period} />
      <div className="grid grid-cols-1 xl:grid-cols-3 gap-4 mb-4">
        <Card title="New vs returning users" right="Daily active users split" className="xl:col-span-2">
          <StackedBars data={data.new_vs_returning} x="date" xFormat={shortDate}
            series={[{ key: "returning", name: "Returning", color: BLUE }, { key: "new", name: "New", color: RED }]} />
        </Card>
        <Card title="Active users by country">
          <BarList items={data.active_users_by_country} label="country" value="users" />
        </Card>
      </div>
      <div className="grid grid-cols-1 xl:grid-cols-3 gap-4 mb-4">
        <Card title="Retention by signup week" right="% of users who came back" className="xl:col-span-2">
          {r.cohorts.length === 0 ? <p className="text-[13px] text-white/35 py-6 text-center">No signups yet</p> : (
            <div className="overflow-x-auto">
              <div className="grid gap-1.5 min-w-[560px]" style={{ gridTemplateColumns: `1.4fr 0.7fr repeat(${r.max_weeks}, 1fr)` }}>
                <span className="text-[12px] text-white/45 text-center">Signup week</span>
                <span className="text-[12px] text-white/45 text-center">Users</span>
                {Array.from({ length: r.max_weeks }, (_, i) => (
                  <span key={i} className="text-[12px] text-white/45 text-center">Wk {i}</span>
                ))}
                {r.cohorts.map((c: any) => (
                  <React.Fragment key={c.week_start}>
                    <span className="text-[13px] text-white self-center pl-2">{c.label}</span>
                    <span className="text-[13px] text-white/60 self-center text-center">{compact(c.users)}</span>
                    {c.weeks.map((v: number | null, i: number) => <RetentionCell key={i} v={v} />)}
                  </React.Fragment>
                ))}
              </div>
            </div>
          )}
        </Card>
        <Card title="When users watch" right="Active users by hour (PKT)">
          <Bars data={data.when_users_watch.hours} x="hour" y="active_users" name="Active users" height={230}
                xFormat={(h: number) => String(h).padStart(2, "0")} />
        </Card>
      </div>
      <Card title="Most active users" right="Click a user to open their full journey">
        <Table rows={data.most_active_users} cols={[
          { key: "label", label: "User ID", muted: true },
          { key: "country", label: "Country" },
          { key: "plan", label: "Plan" },
          { key: "videos", label: "Videos", align: "right", render: (u) => compact(u.videos) },
          { key: "watch_seconds", label: "Watch time", align: "right", render: (u) => duration(u.watch_seconds) },
          { key: "last_seen", label: "Last seen", render: (u) => dateTime(u.last_seen) },
          { key: "go", label: "", render: (u) => (
            <button onClick={() => onOpenUser(u.user_id)} className="text-[#FF003C] underline underline-offset-2">
              View journey →
            </button>) },
        ]} />
      </Card>
    </>
  );
}
