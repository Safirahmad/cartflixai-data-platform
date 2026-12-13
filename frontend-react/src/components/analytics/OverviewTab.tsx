import React from "react";
import { Card, KpiRow, BarList, Bars, StackedBars, Donut, Table, NoData, compact, duration, pct, usd, shortDate,
  BLUE, RED, GREY } from "./AnalyticsUI";

export default function OverviewTab({ data, period }: { data: any | null; period: string }) {
  if (!data) return <NoData what="Overview" />;
  const dv = data.daily_views;
  const wr = data.weekly_revenue;
  return (
    <>
      <KpiRow kpis={data.kpis} period={period} />
      <div className="grid grid-cols-1 xl:grid-cols-3 gap-4 mb-4">
        <Card title="Daily views" right={`Peak ${compact(dv.peak)} · Avg ${compact(dv.avg_per_day)} per day`} className="xl:col-span-2">
          <Bars data={dv.points} x="date" y="views" name="Views" highlightLast xFormat={shortDate} />
        </Card>
        <Card title="Users by plan">
          <Donut items={data.users_by_plan.plans} label="plan" value="users" total={data.users_by_plan.total}
                 centerLabel="users" colors={[GREY, BLUE, RED, "#A855F7"]} />
        </Card>
      </div>
      <div className="grid grid-cols-1 xl:grid-cols-3 gap-4 mb-4">
        <Card title="Views by country">
          <BarList items={data.views_by_country} label="country" value="views" />
        </Card>
        <Card title="User journey funnel">
          <BarList items={data.funnel} label="step" value="people" color={BLUE}
                   right={(s) => `${compact(s.people)} · ${pct(s.pct, 1)}`} />
        </Card>
        <Card title="Watch time by device">
          <BarList items={data.watch_time_by_device} label="device" value="pct" color={BLUE} right={(d) => pct(d.pct)} />
          <div className="flex justify-between border-t border-white/[0.07] mt-6 pt-4 text-[13px]">
            <span className="text-white/55">AI generations this month</span>
            <span className="text-white font-semibold">{compact(data.ai_generations_this_month)}</span>
          </div>
        </Card>
      </div>
      <div className="grid grid-cols-1 xl:grid-cols-3 gap-4">
        <Card title="Top videos" className="xl:col-span-2">
          <Table rows={data.top_videos} cols={[
            { key: "rank", label: "#", muted: true },
            { key: "title", label: "Title" },
            { key: "category", label: "Category", muted: true },
            { key: "views", label: "Views", align: "right", render: (r) => compact(r.views) },
            { key: "avg_watch_seconds", label: "Avg watch", align: "right", render: (r) => duration(r.avg_watch_seconds) },
            { key: "completion_pct", label: "Completion", align: "right", render: (r) => pct(r.completion_pct) },
            { key: "likes", label: "Likes", align: "right", render: (r) => compact(r.likes) },
          ]} />
        </Card>
        <Card title="Weekly revenue" right={`${usd(wr.total)} total`}>
          <StackedBars data={wr.weeks.map((w: any) => ({ ...w, ads: w.ads ?? 0 }))} x="label" yFormat={(v) => usd(v)}
            series={[
              { key: "ads", name: `Ads ${wr.ads_tracked ? usd(wr.totals.ads) : "(coming soon)"}`, color: BLUE },
              { key: "subscriptions", name: `Subscriptions ${usd(wr.totals.subscriptions)}`, color: RED },
            ]} />
        </Card>
      </div>
    </>
  );
}
