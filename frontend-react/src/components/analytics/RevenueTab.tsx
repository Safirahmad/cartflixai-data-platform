import React from "react";
import { Card, KpiRow, BarList, StackedBars, Table, NoData, ComingSoon, Badge, usd, shortDate, statusTone,
  BLUE, RED } from "./AnalyticsUI";

export default function RevenueTab({ data, period }: { data: any | null; period: string }) {
  if (!data) return <NoData what="Revenue" />;
  const dr = data.daily_revenue;
  return (
    <>
      <KpiRow kpis={data.kpis} period={period} />
      <div className="grid grid-cols-1 xl:grid-cols-3 gap-4 mb-4">
        <Card title="Daily revenue" right="USD per day" className="xl:col-span-2">
          <StackedBars data={dr.points.map((p: any) => ({ ...p, ads: p.ads ?? 0 }))} x="date" xFormat={shortDate}
            yFormat={(v) => usd(v)}
            series={[{ key: "ads", name: dr.ads_tracked ? "Ads" : "Ads (coming soon)", color: BLUE },
                     { key: "plans", name: "Plans", color: RED }]} />
        </Card>
        <Card title="Plan revenue">
          <BarList items={data.plan_revenue} label="plan" value="revenue" format={(v) => usd(v)}
                   right={(p) => usd(p.revenue)} />
          <div className="border-t border-white/[0.07] mt-5 pt-4">
            <p className="text-[12px] text-white/45 mb-3">Ad revenue per 1,000 views</p>
            {data.ad_rpm_tracked
              ? <BarList items={data.ad_rpm_by_country} label="country" value="rpm" color={BLUE} right={(c) => usd(c.rpm, 2)} />
              : <ComingSoon />}
          </div>
        </Card>
      </div>
      <div className="grid grid-cols-1 xl:grid-cols-3 gap-4">
        <Card title="Revenue by country">
          <BarList items={data.revenue_by_country} label="country" value="revenue" right={(c) => usd(c.revenue)} />
        </Card>
        <Card title="Recent payments" className="xl:col-span-2">
          <Table rows={data.recent_payments} empty="No payments yet" cols={[
            { key: "date", label: "Date", muted: true, render: (r) => shortDate(r.date) },
            { key: "label", label: "User ID" },
            { key: "plan", label: "Plan" },
            { key: "amount", label: "Amount", align: "right", render: (r) => usd(r.amount, 2) },
            { key: "method", label: "Method", render: (r) => `${r.method}${r.env === "sandbox" ? " (test)" : ""}` },
            { key: "status", label: "Status", render: (r) => <Badge text={r.status} tone={statusTone(r.status)} /> },
          ]} />
        </Card>
      </div>
    </>
  );
}
