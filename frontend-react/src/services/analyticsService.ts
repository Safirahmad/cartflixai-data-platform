import apiClient from './apiClient';

// Shape: see ANALYTICS_JSON_CONTRACT.md (schema_version "1")
export type Period = '7d' | '30d' | '90d';

export interface Kpi {
  label: string;
  value: number | null;
  prev: number | null;
  unit: 'count' | 'usd' | 'seconds' | 'pct' | 'ratio';
  change: number | null;
  change_type: 'pct' | 'pts' | 'abs' | null;
  better: 'up' | 'down';
  tracked: boolean;
}

export interface Snapshot {
  schema_version: string;
  generated_at: string;
  data_through: string;
  default_period: Period;
  periods: Period[];
  meta: {
    refreshed: string;
    source: string;
    currency: string;
    filters: Record<string, { supported: boolean; options?: { key: Period; label: string }[] }>;
  };
  tabs: {
    overview: Record<Period, any>;
    users: Record<Period, any>;
    user_360: { default_user_id: number | null; users: Record<string, any> };
    content: Record<Period, any>;
    revenue: Record<Period, any>;
    ai_studio: Record<Period, any>;
  };
}

export interface AnalyticsResponse {
  generated_at: string | null;
  received_at: string;
  data: Snapshot;
}

// One request: the whole snapshot (all tabs, all periods). Filters switch in the browser.
export async function getAnalytics(): Promise<AnalyticsResponse> {
  const res = await apiClient.get<AnalyticsResponse>('/api/admin/analytics');
  return res.data;
}
