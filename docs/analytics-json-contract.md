# CartflixAI Analytics: JSON contract (schema_version "1")

Databricks sends this JSON every night (02:30 UTC) to
`POST /api/internal/analytics-snapshot`. The Super Admin page reads it from
`GET /api/admin/analytics` → `{ generated_at, received_at, data: <this JSON> }`.

Example with every field: `sample_snapshot.json`.

---

## 1. Top level

| Key | Type | Meaning |
|---|---|---|
| `schema_version` | string | Always `"1"` for this shape |
| `generated_at` | ISO time (UTC) | When Databricks built it |
| `data_through` | date | Last full day included (show as "Data as of …") |
| `default_period` | `"30d"` | Period selected when the page opens |
| `periods` | `["7d","30d","90d"]` | Values of the **Date** filter |
| `meta.refreshed` | string | Header text, e.g. "Refreshed daily 02:30 UTC" |
| `meta.source` | string | Footer left text |
| `meta.filters` | object | Which filters work (see section 9) |
| `tabs.overview / users / content / revenue / ai_studio` | object keyed by period | `tabs.overview["30d"]` = Overview tab for Last 30 days |
| `tabs.user_360` | object | Not split by period (see section 4) |

**Header badge:** replace "Sample data" with "Live · data as of `data_through`".

## 2. Shared pieces

### KPI card (`kpis[]`, always 6 per tab, in screen order)
```json
{ "label": "Total views", "value": 251, "prev": 222, "unit": "count",
  "change": 13.1, "change_type": "pct", "better": "up", "tracked": true }
```
| Field | Values | How to show |
|---|---|---|
| `unit` | `count` `usd` `seconds` `pct` `ratio` | `seconds` → "18m 42s", `usd` → "$4,860", `pct` → "31%" |
| `change_type` | `pct` → "▲ 12.4%" · `pts` → "▲ 2.4 pts" · `abs` → "▲ 96" (for seconds: "▼ 6 s") | |
| `better` | `up` / `down` | Arrow colour: green if the move is in the `better` direction, red otherwise (GPU cost ▲ = red, Churned ▼ = green) |
| `tracked` | `false` | Value is `null`: show "—" and a small "Coming soon" |
| `change` | `null` | prev was 0: show "new" or hide the line |

Line under the value: `"vs last 7 / 30 / 90 days"` from the selected period.

### Not-tracked rule
Any list with `<name>_tracked: false` (or KPI `tracked: false`) has no data yet:
show the box with a muted "Coming soon" instead of hiding it.

---

## 3. Overview — `tabs.overview[period]`

| Box on screen | JSON path | Item fields |
|---|---|---|
| 6 KPI cards | `kpis[]` | Total views · Monthly active users · Avg watch time · New sign-ups · Paid subscribers · Revenue |
| Daily views (bars, last bar red) | `daily_views.points[]` | `date`, `views` |
| "Peak 66K · Avg 49.1K per day" | `daily_views.peak`, `daily_views.avg_per_day` | |
| Users by plan (donut, centre total) | `users_by_plan.total`, `users_by_plan.plans[]` | `plan`, `users`, `pct` |
| Views by country (top 6) | `views_by_country[]` | `country`, `views` |
| User journey funnel (5 steps) | `funnel[]` | `step`, `people`, `pct` (of step 1) |
| Watch time by device | `watch_time_by_device[]` | `device`, `pct` |
| "AI generations this month" | `ai_generations_this_month` | number |
| Top videos table | `top_videos[]` | `rank`, `title`, `category`, `views`, `avg_watch_seconds`, `completion_pct`, `likes` |
| Weekly revenue (stacked: Ads blue, Subscriptions red) | `weekly_revenue.weeks[]` | `label`, `ads`, `subscriptions` |
| "$4,860 total", legend totals | `weekly_revenue.total`, `weekly_revenue.totals.ads / .subscriptions` | `ads_tracked:false` → Ads is null |

## 4. Users — `tabs.users[period]`

| Box | JSON path | Item fields |
|---|---|---|
| 6 KPI cards | `kpis[]` | Daily active users · Monthly active users · New users · Day-7 retention (`pts`) · Sessions per user (`abs`, not tracked yet) · Churned users (`better: down`) |
| New vs returning (stacked: Returning blue, New red) | `new_vs_returning[]` | `date`, `new`, `returning` |
| Active users by country | `active_users_by_country[]` | `country`, `users` |
| Retention by signup week | `retention.cohorts[]` | `label`, `users`, `weeks[]` = Wk 0…Wk 4 %; `null` = empty grey cell |
| When users watch (24 bars) | `when_users_watch.hours[]` | `hour` (0–23, Pakistan time), `active_users` |
| Most active users table | `most_active_users[]` | `user_id`, `label`, `country`, `plan`, `videos`, `watch_seconds`, `last_seen` |
| "View journey →" link | open User 360 with `user_id` | |

## 5. User 360 — `tabs.user_360`

Not split by period. The **Date: Last 7 days** filter on this tab filters
`timeline` and `sessions` by their dates in the browser.

| Box | JSON path |
|---|---|
| User opened first | `default_user_id` |
| Search box ("Open user") | look up `users["<id>"]`; search by `label` or `name` (email is not sent for privacy) |
| Avatar initials, name line | `profile.initials`, `profile.label`, `profile.name` |
| "Pakistan · Android app · Joined … · Last seen …" | `profile.country`, `profile.device`, `profile.joined`, `profile.last_seen` |
| Badges "Basic plan", "Active" | `profile.plan`, `profile.status` |
| 6 stats | `stats.sessions`*, `stats.videos_watched`, `stats.watch_seconds`, `stats.likes`, `stats.searches`*, `stats.ai_generations` (* `null` = not tracked yet) |
| Activity timeline (newest first) | `timeline[]`: `ts`, `type`, `title`, `detail`, optional `source` |
| Dot colour per row | `timeline_types[type]` |
| Favourite categories | `favourite_categories[]`: `category`, `pct` |
| Recommended next | `recommended[]`: `title`, `category`, `match_pct` (`recommended_tracked:false` for now) |
| Sessions table | `sessions[]`: `date`, `start`, `duration_min`, `device`, `videos`, `watch_min`, `came_from` (`sessions_tracked:false` for now) |

Today every real user is inside the snapshot (only a few users). When users
reach the thousands, User 360 moves to its own endpoint `GET /api/admin/analytics/user/{id}`
with the **same** user object, so the page code does not change.

## 6. Content — `tabs.content[period]`

| Box | JSON path | Item fields |
|---|---|---|
| 6 KPI cards | `kpis[]` | Videos live (`abs`: "▲ 3") · New uploads · Avg completion (`pts`) · Likes · Comments · Shares (not tracked) |
| Views by category | `views_by_category[]` | `category`, `views` |
| Where viewers stop watching (11 bars, 0→100%) | `drop_off[]` | `point_pct`, `still_watching_pct` |
| Video performance table | `video_performance[]` | `title`, `category`, `uploaded`, `views`, `likes`, `comments`, `completion_pct`, `like_rate_pct` |
| Needs attention (red badges) | `needs_attention[]` | `title`, `reason` (badge text), `kind`: `low_completion` · `no_views` · `buffering` · `reports` |
| Uploads by admin | `uploads_by_admin[]` | `admin`, `videos` (`uploads_by_admin_tracked:false` for now) |

## 7. Revenue — `tabs.revenue[period]`

| Box | JSON path | Item fields |
|---|---|---|
| 6 KPI cards | `kpis[]` | Total revenue · Ads revenue (not tracked) · Plan revenue (MRR) · Revenue per user · Free → paid (`pts`) · Cancelled plans (`better: down`) |
| Daily revenue (stacked: Ads blue, Plans red) | `daily_revenue.points[]` | `date`, `ads`, `plans` |
| Plan revenue ("Basic · 560 users $1,120") | `plan_revenue[]` | `plan`, `users`, `revenue` |
| Ad revenue per 1,000 views | `ad_rpm_by_country[]` | `country`, `rpm` (`ad_rpm_tracked:false` for now) |
| Revenue by country | `revenue_by_country[]` | `country`, `revenue` (country = where the paying user watches from) |
| Recent payments | `recent_payments[]` | `date`, `label` (User ID), `plan`, `amount`, `method`, `status` (Paid / Failed / Refunded / Pending), `env` (live / sandbox) |

## 8. AI Studio — `tabs.ai_studio[period]`

| Box | JSON path | Item fields |
|---|---|---|
| 6 KPI cards | `kpis[]` | Generations · Creators · Success rate (`pts`) · Avg generation time (`seconds`, `abs`, `better: down`) · GPU cost (Modal) (not tracked) · Cost per video (not tracked) |
| Generations per day (last bar red) | `per_day[]` | `date`, `generations` |
| Generations by plan ("655 · 51%") | `by_plan[]` | `plan`, `generations`, `pct` |
| Popular prompt themes | `prompt_themes[]` | `theme`, `pct` |
| Recent jobs | `recent_jobs[]` | `job_id`, `label` (User), `plan`, `prompt`, `seconds` (Time), `status`, `cost` (null = not tracked) |

## 9. Filters

| Filter | Works now? | Note |
|---|---|---|
| Date (7 / 30 / 90 days) | ✅ | Switch `tabs.<tab>[period]`, no new request |
| Country, Plan, Device, Category, Uploaded by, Type, Source, Status | ❌ v1 | Show them disabled ("Coming soon"). Needs per-filter data, planned for v2 |

`meta.filters.<name>.supported` says which ones to enable.

## 10. Still to be tracked on the website (boxes stay "Coming soon" until then)

Sessions · Searches · Shares · Play source ("from Recommended for you") ·
Buffering · Video reports · Ads revenue · GPU cost · Uploaded by admin ·
Recommendation model.
