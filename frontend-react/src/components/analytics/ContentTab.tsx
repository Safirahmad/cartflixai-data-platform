import React from "react";
import { Card, KpiRow, BarList, Bars, Table, NoData, ComingSoon, Badge, compact, pct, shortDate, BLUE } from "./AnalyticsUI";

export default function ContentTab({ data, period }: { data: any | null; period: string }) {
  if (!data) return <NoData what="Content" />;
  return (
    <>
      <KpiRow kpis={data.kpis} period={period} />
      <div className="grid grid-cols-1 xl:grid-cols-3 gap-4 mb-4">
        <Card title="Views by category">
          <BarList items={data.views_by_category} label="category" value="views" />
        </Card>
        <Card title="Where viewers stop watching" right="% of viewers still watching at each point" className="xl:col-span-2">
          <Bars data={data.drop_off} x="point_pct" y="still_watching_pct" name="Still watching"
                xFormat={(v: number) => `${v}%`} yFormat={(v: number) => `${Math.round(v)}%`} />
        </Card>
      </div>
      <div className="grid grid-cols-1 xl:grid-cols-3 gap-4 mb-4">
        <Card title="Video performance" className="xl:col-span-2">
          <Table rows={data.video_performance} cols={[
            { key: "title", label: "Title", muted: true },
            { key: "category", label: "Category" },
            { key: "uploaded", label: "Uploaded", render: (r) => (r.uploaded ? shortDate(r.uploaded) : "—") },
            { key: "views", label: "Views", align: "right", render: (r) => compact(r.views) },
            { key: "likes", label: "Likes", align: "right", render: (r) => compact(r.likes) },
            { key: "comments", label: "Comments", align: "right", render: (r) => compact(r.comments) },
            { key: "completion_pct", label: "Completion", align: "right", render: (r) => pct(r.completion_pct) },
            { key: "like_rate_pct", label: "Like rate", align: "right", render: (r) => pct(r.like_rate_pct, 1) },
          ]} />
        </Card>
        <Card title="Needs attention" right="Low completion or errors">
          {data.needs_attention.length === 0 ? <p className="text-[13px] text-white/35 py-6 text-center">All good 👍</p> : (
            <div className="divide-y divide-white/[0.06]">
              {data.needs_attention.map((a: any) => (
                <div key={a.video_id + a.kind} className="flex items-center justify-between gap-3 py-3">
                  <span className="text-[14px] text-white">{a.title}</span>
                  <Badge text={a.reason} tone="red" />
                </div>
              ))}
            </div>
          )}
        </Card>
      </div>
      <Card title="Uploads by admin" right={`Last ${period.replace("d", "")} days`}>
        {data.uploads_by_admin_tracked ? (
          <BarList items={data.uploads_by_admin} label="admin" value="videos" color={BLUE} right={(a) => `${a.videos} videos`} />
        ) : <ComingSoon />}
      </Card>
    </>
  );
}
