import React, { useEffect, useState } from "react";
import { Loader2 } from "lucide-react";
import { getAnalytics, type AnalyticsResponse, type Period } from "../services/analyticsService";
import OverviewTab from "../components/analytics/OverviewTab";
import UsersTab from "../components/analytics/UsersTab";
import User360Tab from "../components/analytics/User360Tab";
import ContentTab from "../components/analytics/ContentTab";
import RevenueTab from "../components/analytics/RevenueTab";
import AiStudioTab from "../components/analytics/AiStudioTab";

const TABS = ["Overview", "Users", "User 360", "Content", "Revenue", "AI Studio"] as const;
type Tab = (typeof TABS)[number];

const PERIODS: { key: Period; label: string }[] = [
  { key: "7d", label: "Last 7 days" },
  { key: "30d", label: "Last 30 days" },
  { key: "90d", label: "Last 90 days" },
];

// Filters shown per tab (like the design). Only Date works in v1; the rest show "Soon".
const TAB_FILTERS: Record<Tab, string[]> = {
  Overview: ["Country", "Plan", "Device", "Category"],
  Users: ["Country", "Plan", "Device"],
  "User 360": [],
  Content: ["Category", "Uploaded by", "Type"],
  Revenue: ["Country", "Plan", "Source"],
  "AI Studio": ["Plan", "Status"],
};

export default function AdminAnalytics() {
  const [tab, setTab] = useState<Tab>("Overview");
  const [period, setPeriod] = useState<Period>("30d");
  const [user360, setUser360] = useState<number | null>(null);

  const [res, setRes] = useState<AnalyticsResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  // One request loads everything; switching tab or date needs no new request.
  useEffect(() => {
    let alive = true;
    getAnalytics()
      .then((d) => {
        if (!alive) return;
        setRes(d);
        if (d?.data?.default_period) setPeriod(d.data.default_period);
      })
      .catch((e: any) => {
        if (!alive) return;
        setError(e?.response?.status === 404
          ? "No analytics data yet. It arrives after the next Databricks run (02:30 UTC)."
          : e?.response?.data?.message || "Could not load analytics.");
      })
      .finally(() => alive && setLoading(false));
    return () => { alive = false; };
  }, []);

  const snap = res?.data;
  const t = snap?.tabs;
  const label = PERIODS.find((p) => p.key === period)?.label ?? period;

  const openUser = (id: number) => { setUser360(id); setTab("User 360"); };

  const body = () => {
    if (loading) {
      return <div className="flex items-center justify-center py-24"><Loader2 className="w-7 h-7 animate-spin text-primary" /></div>;
    }
    if (error || !t) {
      return (
        <div className="bg-[#141414] border border-primary/30 rounded-2xl p-8 text-center">
          <p className="text-sm text-primary">{error || "No analytics data yet."}</p>
        </div>
      );
    }
    switch (tab) {
      case "Overview": return <OverviewTab data={t.overview?.[period] ?? null} period={period} />;
      case "Users": return <UsersTab data={t.users?.[period] ?? null} period={period} onOpenUser={openUser} />;
      case "User 360": return <User360Tab data={t.user_360 ?? null} userId={user360} setUserId={setUser360} />;
      case "Content": return <ContentTab data={t.content?.[period] ?? null} period={period} />;
      case "Revenue": return <RevenueTab data={t.revenue?.[period] ?? null} period={period} />;
      case "AI Studio": return <AiStudioTab data={t.ai_studio?.[period] ?? null} period={period} />;
    }
  };

  const dataAsOf = snap?.data_through
    ? new Date(snap.data_through + "T00:00:00").toLocaleDateString(undefined, { day: "numeric", month: "short", year: "numeric" })
    : null;

  return (
    <div className="min-h-screen bg-[#0B0C10] px-5 md:px-8 py-6">
      {/* Header */}
      <div className="flex flex-wrap items-start justify-between gap-4 mb-5">
        <div className="flex items-center gap-3">
          <div className="w-11 h-11 rounded-xl bg-[#FF003C] flex items-center justify-center text-white font-bold text-xl">C</div>
          <div>
            <div className="flex items-center gap-2">
              <h1 className="text-xl font-bold text-white">CartflixAI Analytics</h1>
              {dataAsOf && (
                <span className="px-2 py-0.5 rounded-full border border-white/15 text-[11px] text-white/60">
                  Live · data as of {dataAsOf}
                </span>
              )}
            </div>
            <p className="text-[13px] text-white/45 mt-0.5">
              {tab === "User 360" ? "User 360 · One user, every action" : `${tab} · ${label}`}
              {" · "}{snap?.meta?.refreshed ?? "Refreshed daily 02:30 UTC"}
            </p>
          </div>
        </div>

        <div className="flex flex-wrap gap-1 p-1 bg-[#11141B] border border-white/[0.07] rounded-xl">
          {TABS.map((x) => (
            <button key={x} onClick={() => setTab(x)}
              className={`px-4 py-2 rounded-lg text-[13px] font-semibold transition-colors ${
                tab === x ? "bg-[#FF003C] text-white" : "text-white/55 hover:text-white"}`}>
              {x}
            </button>
          ))}
        </div>
      </div>

      {/* Filters */}
      {tab !== "User 360" && (
        <div className="flex flex-wrap gap-2 mb-5">
          <label className="inline-flex items-center gap-2 bg-[#11141B] border border-white/[0.07] rounded-xl px-3 py-2">
            <span className="text-[12px] text-white/40">Date:</span>
            <select value={period} onChange={(e) => setPeriod(e.target.value as Period)}
                    className="bg-transparent text-[13px] text-white font-medium outline-none cursor-pointer">
              {PERIODS.map((p) => <option key={p.key} value={p.key} className="bg-[#141414]">{p.label}</option>)}
            </select>
          </label>
          {TAB_FILTERS[tab].map((f) => (
            <span key={f} title="Coming soon"
                  className="inline-flex items-center gap-2 bg-[#11141B] border border-white/[0.05] rounded-xl px-3 py-2 opacity-50 cursor-not-allowed">
              <span className="text-[12px] text-white/40">{f}:</span>
              <span className="text-[13px] text-white/70">All</span>
              <span className="text-[10px] text-white/40">Soon</span>
            </span>
          ))}
        </div>
      )}

      {body()}

      <div className="flex flex-wrap justify-between gap-2 mt-8 text-[12px] text-white/30">
        <span>{snap?.meta?.source ?? "Source: Databricks"}</span>
        {res?.generated_at && <span>Built {new Date(res.generated_at).toLocaleString()}</span>}
      </div>
    </div>
  );
}
