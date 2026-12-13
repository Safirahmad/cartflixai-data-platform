import React from "react";
import { Card, KpiRow, BarList, Bars, Table, NoData, Badge, compact, duration, pct, usd, shortDate, statusTone,
  BLUE } from "./AnalyticsUI";

export default function AiStudioTab({ data, period }: { data: any | null; period: string }) {
  if (!data) return <NoData what="AI Studio" />;
  return (
    <>
      <KpiRow kpis={data.kpis} period={period} />
      <div className="grid grid-cols-1 xl:grid-cols-3 gap-4 mb-4">
        <Card title="Generations per day" right="All plans" className="xl:col-span-2">
          <Bars data={data.per_day} x="date" y="generations" name="Generations" highlightLast xFormat={shortDate} />
        </Card>
        <Card title="Generations by plan">
          <BarList items={data.by_plan} label="plan" value="generations"
                   right={(p) => `${compact(p.generations)} · ${pct(p.pct)}`} />
        </Card>
      </div>
      <div className="grid grid-cols-1 xl:grid-cols-3 gap-4">
        <Card title="Popular prompt themes">
          <BarList items={data.prompt_themes} label="theme" value="pct" color={BLUE} right={(t) => pct(t.pct)} />
        </Card>
        <Card title="Recent jobs" className="xl:col-span-2">
          <Table rows={data.recent_jobs} empty="No AI jobs yet" cols={[
            { key: "job_id", label: "Job ID", muted: true },
            { key: "label", label: "User" },
            { key: "plan", label: "Plan" },
            { key: "prompt", label: "Prompt" },
            { key: "seconds", label: "Time", align: "right", render: (r) => duration(r.seconds) },
            { key: "status", label: "Status", render: (r) => <Badge text={r.status} tone={statusTone(r.status)} /> },
            { key: "cost", label: "Cost", align: "right", render: (r) => (r.cost === null ? "—" : usd(r.cost, 2)) },
          ]} />
        </Card>
      </div>
    </>
  );
}
