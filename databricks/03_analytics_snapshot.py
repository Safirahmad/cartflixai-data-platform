# Databricks notebook source
# CartflixAI · Analytics snapshot (Stage 3, "reverse ETL")
# Builds the dashboard JSON (schema_version "1", see ANALYTICS_JSON_CONTRACT.md)
# from the gold/silver tables and sends it, signed, to Laravel.
#
# Runs as the 2nd task of the job "cartflix_daily", after bronze_silver_gold.
# Needs Databricks secret:  scope "cartflix", key "analytics_ingest_secret".

# COMMAND ----------
import hashlib
import hmac
import json
import time
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

try:
    spark  # noqa: F821  (exists in Databricks)
except NameError:  # local test run
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()

C = globals().get("C_OVERRIDE", "cartflixai.")      # catalog prefix
ENDPOINT = "https://api.cartflixai.com/api/internal/analytics-snapshot"
SEND = globals().get("SEND_OVERRIDE", True)           # False = build only, don't send
PERIODS = {"7d": 7, "30d": 30, "90d": 90}
PKT = "Asia/Karachi"

D = datetime.now(timezone.utc).date() - timedelta(days=1)   # last full day
print("Data through:", D)


# COMMAND ----------
# Small helpers

def _clean(v):
    if isinstance(v, Decimal):
        return float(v)
    if isinstance(v, datetime):
        return v.replace(tzinfo=timezone.utc).isoformat().replace("+00:00", "Z") if v.tzinfo is None else v.isoformat()
    if isinstance(v, date):
        return v.isoformat()
    return v


def rows(sql):
    return [{k: _clean(v) for k, v in r.asDict().items()} for r in spark.sql(sql).collect()]


def one(sql):
    r = rows(sql)
    return r[0] if r else {}


def num(v, nd=1):
    return None if v is None else round(float(v), nd)


def win(n):
    """(cur_start, cur_end, prev_start, prev_end) as 'YYYY-MM-DD' strings."""
    cs, ce = D - timedelta(days=n - 1), D
    ps, pe = D - timedelta(days=2 * n - 1), D - timedelta(days=n)
    return cs.isoformat(), ce.isoformat(), ps.isoformat(), pe.isoformat()


def kpi(label, value, prev, unit="count", better="up", tracked=True, change_type=None, nd=1):
    if not tracked:
        return {"label": label, "value": None, "prev": None, "unit": unit, "change": None,
                "change_type": change_type, "better": better, "tracked": False}
    value = 0 if value is None else value
    prev = 0 if prev is None else prev
    if change_type == "abs":
        change, ct = round(value - prev, 2), "abs"
    elif unit == "pct":
        change, ct = round(value - prev, 1), "pts"
    else:
        ct = "pct"
        change = round(100.0 * (value - prev) / prev, 1) if prev else None
    if isinstance(value, float):
        value, prev = round(value, nd), round(prev, nd)
    return {"label": label, "value": value, "prev": prev, "unit": unit, "change": change,
            "change_type": ct, "better": better, "tracked": True}


def fill_days(points, start, end, keys):
    """Make sure every day in [start, end] has a row (missing days = 0)."""
    by = {p["date"]: p for p in points}
    out, d = [], date.fromisoformat(start)
    while d <= date.fromisoformat(end):
        k = d.isoformat()
        out.append(by.get(k, dict({"date": k}, **{x: 0 for x in keys})))
        d += timedelta(days=1)
    return out


def pct_list(items, key, nd=1):
    tot = sum((i[key] or 0) for i in items)
    for i in items:
        i["pct"] = round(100.0 * (i[key] or 0) / tot, nd) if tot else 0.0
    return items


def country(col):
    return f"""CASE COALESCE({col}, 'Unknown')
      WHEN 'PK' THEN 'Pakistan' WHEN 'US' THEN 'United States' WHEN 'GB' THEN 'United Kingdom'
      WHEN 'AE' THEN 'UAE' WHEN 'SA' THEN 'Saudi Arabia' WHEN 'IN' THEN 'India'
      WHEN 'SG' THEN 'Singapore' WHEN 'PH' THEN 'Philippines' WHEN 'JO' THEN 'Jordan'
      WHEN 'CA' THEN 'Canada' WHEN 'DE' THEN 'Germany' WHEN 'QA' THEN 'Qatar'
      WHEN 'BD' THEN 'Bangladesh' WHEN 'AF' THEN 'Afghanistan' WHEN 'AU' THEN 'Australia'
      WHEN 'NL' THEN 'Netherlands' WHEN 'FR' THEN 'France' WHEN 'TR' THEN 'Turkey'
      WHEN 'ID' THEN 'Indonesia' WHEN 'MY' THEN 'Malaysia' WHEN 'EG' THEN 'Egypt'
      ELSE COALESCE({col}, 'Unknown') END"""


def device(col):
    return f"""CASE {col} WHEN 'app' THEN 'Mobile app' WHEN 'android_web' THEN 'Mobile web'
      WHEN 'ios_web' THEN 'Mobile web' WHEN 'mobile_web' THEN 'Mobile web'
      WHEN 'desktop_web' THEN 'Desktop' WHEN 'tv' THEN 'Smart TV' ELSE 'Other' END"""


def has_table(name):
    try:
        return spark.catalog.tableExists(name)
    except Exception:
        return False


# COMMAND ----------
# Shared temp views (built once, used by every tab)

LIKES_TBL = f"{C}bronze.mysql_video_likes"
COMMENTS_TBL = f"{C}bronze.mysql_video_comments"
AI_TBL = f"{C}bronze.mysql_ai_generations"
HAS_COMMENTS = has_table(COMMENTS_TBL)

spark.sql(f"""CREATE OR REPLACE TEMP VIEW real_users AS
  SELECT * FROM {C}silver.users WHERE NOT is_staff AND NOT is_deleted""")

spark.sql(f"""CREATE OR REPLACE TEMP VIEW plan_now AS
  SELECT user_id, MAX(plan_name) AS plan FROM {C}silver.subscriptions
  WHERE is_active_now GROUP BY user_id""")

spark.sql(f"""CREATE OR REPLACE TEMP VIEW labels AS
  SELECT user_id, user_label FROM {C}silver.user_labels""")

# every "someone was active" signal: Kafka events (not staff) + logged-in views
spark.sql(f"""CREATE OR REPLACE TEMP VIEW act AS
  SELECT e.event_date, e.event_ts, e.actor_id
  FROM {C}silver.events e LEFT JOIN {C}silver.staff_users s ON s.user_id = e.user_id
  WHERE s.user_id IS NULL AND e.actor_id IS NOT NULL
  UNION ALL
  SELECT event_date, event_ts, CAST(user_id AS STRING) FROM {C}silver.video_views_all
  WHERE user_id IS NOT NULL""")

# one row per person per video per day: how far they got
spark.sql(f"""CREATE OR REPLACE TEMP VIEW watch AS
  SELECT e.event_date, e.actor_id, e.user_id, e.video_id,
         MAX(e.platform) AS platform,
         LEAST(MAX(CAST(e.props['percent'] AS DOUBLE)), 100)  AS max_pct,
         MAX(CAST(e.props['position_seconds'] AS DOUBLE))     AS max_pos
  FROM {C}silver.events e LEFT JOIN {C}silver.staff_users s ON s.user_id = e.user_id
  WHERE e.event_type = 'watch_progress' AND s.user_id IS NULL
  GROUP BY e.event_date, e.actor_id, e.user_id, e.video_id""")

spark.sql(f"""CREATE OR REPLACE TEMP VIEW likes AS
  SELECT user_id, video_id, to_date(try_cast(created_at AS TIMESTAMP)) AS like_date
  FROM {LIKES_TBL}
  WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM {LIKES_TBL}) AND deleted_at IS NULL""")

if HAS_COMMENTS:
    spark.sql(f"""CREATE OR REPLACE TEMP VIEW comments AS
      SELECT video_id, to_date(try_cast(created_at AS TIMESTAMP)) AS comment_date
      FROM {COMMENTS_TBL}
      WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM {COMMENTS_TBL})""")
else:
    spark.sql("CREATE OR REPLACE TEMP VIEW comments AS SELECT CAST(NULL AS BIGINT) AS video_id, CAST(NULL AS DATE) AS comment_date WHERE 1 = 0")

spark.sql(f"""CREATE OR REPLACE TEMP VIEW vids AS
  SELECT video_id, title,
         COALESCE(NULLIF(TRIM(split(categories, ',')[0]), ''), 'Uncategorized') AS category,
         COALESCE(categories, 'Uncategorized') AS categories,
         to_date(uploaded_at) AS uploaded, is_deleted
  FROM {C}silver.videos""")

# the country each user watches from most
spark.sql(f"""CREATE OR REPLACE TEMP VIEW user_country AS
  SELECT user_id, {country('MAX_BY(country, n)')} AS country FROM (
    SELECT user_id, country, COUNT(*) AS n FROM {C}silver.video_views_all
    WHERE user_id IS NOT NULL GROUP BY user_id, country)
  GROUP BY user_id""")

spark.sql(f"""CREATE OR REPLACE TEMP VIEW ai AS
  SELECT g.*, pr.prompt FROM {C}silver.ai_generations g
  LEFT JOIN (SELECT id, prompt FROM {AI_TBL}
             WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM {AI_TBL})) pr
    ON pr.id = g.generation_id""")

def lbl(col):
    return f"COALESCE(l.user_label, CONCAT('U-', CAST({col} AS STRING)))"


# COMMAND ----------
# OVERVIEW

def active_people(s, e):
    return one(f"SELECT COUNT(DISTINCT actor_id) AS n FROM act WHERE event_date BETWEEN '{s}' AND '{e}'")["n"]


def avg_watch(s, e):
    return one(f"SELECT AVG(max_pos) AS v FROM watch WHERE event_date BETWEEN '{s}' AND '{e}'")["v"]


def views(s, e):
    return one(f"SELECT COUNT(*) AS n FROM {C}silver.video_views_all WHERE event_date BETWEEN '{s}' AND '{e}'")["n"]


def signups(s, e):
    return one(f"SELECT COUNT(*) AS n FROM real_users WHERE signup_date BETWEEN '{s}' AND '{e}'")["n"]


def revenue_sum(s, e):
    return one(f"""SELECT COALESCE(SUM(CASE WHEN is_revenue THEN amount_usd ELSE 0 END), 0) AS v
                   FROM {C}silver.payments WHERE to_date(created_ts) BETWEEN '{s}' AND '{e}'""")["v"]


def subscribers_at(day):
    return one(f"""SELECT COUNT(DISTINCT s.user_id) AS n FROM {C}silver.subscriptions s
                   JOIN real_users u ON u.user_id = s.user_id
                   WHERE lower(s.status) = 'active' AND to_date(s.starts_ts) <= '{day}'
                     AND (s.ends_ts IS NULL OR to_date(s.ends_ts) > '{day}')""")["n"]


def overview(n):
    cs, ce, ps, pe = win(n)
    tv, ptv = views(cs, ce), views(ps, pe)
    daily = rows(f"""SELECT event_date AS date, COUNT(*) AS views FROM {C}silver.video_views_all
                     WHERE event_date BETWEEN '{cs}' AND '{ce}' GROUP BY event_date""")
    daily = fill_days(daily, cs, ce, ["views"])
    plans = rows("""SELECT COALESCE(p.plan, 'Free') AS plan, COUNT(*) AS users
                    FROM real_users u LEFT JOIN plan_now p ON p.user_id = u.user_id
                    GROUP BY 1 ORDER BY users DESC""")
    funnel_raw = one(f"""
      WITH e AS (SELECT * FROM {C}silver.events x
                 WHERE x.event_date BETWEEN '{cs}' AND '{ce}'
                   AND (x.user_id IS NULL OR x.user_id NOT IN (SELECT user_id FROM {C}silver.staff_users))),
      vc AS (SELECT actor_id, COUNT(DISTINCT video_id) AS v FROM e WHERE event_type = 'video_view' GROUP BY actor_id)
      SELECT (SELECT COUNT(DISTINCT actor_id) FROM e)                                  AS visited,
             (SELECT COUNT(DISTINCT user_id) FROM e WHERE user_id IS NOT NULL)         AS signed_up,
             (SELECT COUNT(*) FROM vc)                                                AS watched_1,
             (SELECT COUNT(*) FROM vc WHERE v >= 5)                                    AS watched_5,
             (SELECT COUNT(DISTINCT user_id) FROM {C}silver.payments
               WHERE is_revenue AND to_date(created_ts) BETWEEN '{cs}' AND '{ce}')    AS paid""")
    steps = [("Visited site or app", "visited"), ("Signed up", "signed_up"),
             ("Watched 1+ video", "watched_1"), ("Watched 5+ videos", "watched_5"),
             ("Bought a paid plan", "paid")]
    top = funnel_raw.get("visited") or 0
    funnel = [{"step": s, "people": funnel_raw.get(k) or 0,
               "pct": round(100.0 * (funnel_raw.get(k) or 0) / top, 1) if top else 0.0} for s, k in steps]
    dev = rows(f"""SELECT {device('platform')} AS device, SUM(max_pos) AS secs FROM watch
                   WHERE event_date BETWEEN '{cs}' AND '{ce}' GROUP BY 1""")
    dev_tot = sum((d["secs"] or 0) for d in dev)
    order = ["Mobile app", "Mobile web", "Desktop", "Smart TV"]
    dev_map = {d["device"]: d["secs"] or 0 for d in dev}
    devices = [{"device": k, "pct": round(100.0 * dev_map.get(k, 0) / dev_tot, 1) if dev_tot else 0.0} for k in order]
    top_videos = rows(f"""
      WITH v AS (SELECT video_id, COUNT(*) AS views FROM {C}silver.video_views_all
                 WHERE event_date BETWEEN '{cs}' AND '{ce}' GROUP BY video_id),
      w AS (SELECT video_id, AVG(max_pos) AS avg_watch_seconds, AVG(max_pct) AS completion_pct
            FROM watch WHERE event_date BETWEEN '{cs}' AND '{ce}' GROUP BY video_id),
      lk AS (SELECT video_id, COUNT(*) AS likes FROM likes GROUP BY video_id)
      SELECT v.video_id, COALESCE(x.title, CONCAT('Video #', CAST(v.video_id AS STRING))) AS title,
             COALESCE(x.category, 'Uncategorized') AS category, v.views,
             ROUND(w.avg_watch_seconds, 0) AS avg_watch_seconds, ROUND(w.completion_pct, 1) AS completion_pct,
             COALESCE(lk.likes, 0) AS likes
      FROM v LEFT JOIN vids x ON x.video_id = v.video_id
      LEFT JOIN w ON w.video_id = v.video_id LEFT JOIN lk ON lk.video_id = v.video_id
      ORDER BY v.views DESC LIMIT 6""")
    for i, t in enumerate(top_videos):
        t["rank"] = i + 1
    weeks = []
    for i in range(4):
        we = D - timedelta(days=7 * (3 - i))
        ws = we - timedelta(days=6)
        weeks.append({"week_start": ws.isoformat(), "label": f"Wk {i + 1}", "ads": None,
                      "subscriptions": round(float(revenue_sum(ws.isoformat(), we.isoformat())), 2)})
    wk_total = round(sum(w["subscriptions"] for w in weeks), 2)
    return {
        "kpis": [
            kpi("Total views", tv, ptv),
            kpi("Monthly active users", active_people(cs, ce), active_people(ps, pe)),
            kpi("Avg watch time", num(avg_watch(cs, ce), 0), num(avg_watch(ps, pe), 0), unit="seconds"),
            kpi("New sign-ups", signups(cs, ce), signups(ps, pe)),
            kpi("Paid subscribers", subscribers_at(ce), subscribers_at(pe)),
            kpi("Revenue", float(revenue_sum(cs, ce)), float(revenue_sum(ps, pe)), unit="usd", nd=2),
        ],
        "daily_views": {"points": daily, "peak": max([p["views"] for p in daily] or [0]),
                        "avg_per_day": round(tv / n, 1)},
        "users_by_plan": {"total": sum(p["users"] for p in plans), "plans": pct_list(plans, "users")},
        "views_by_country": rows(f"""SELECT {country('country')} AS country, COUNT(*) AS views
                                     FROM {C}silver.video_views_all WHERE event_date BETWEEN '{cs}' AND '{ce}'
                                     GROUP BY 1 ORDER BY views DESC LIMIT 6"""),
        "funnel": funnel,
        "watch_time_by_device": devices,
        "ai_generations_this_month": one(f"""SELECT COUNT(*) AS n FROM {C}silver.ai_generations
                                             WHERE requested_ts >= date_trunc('MONTH', DATE'{D}')""")["n"],
        "top_videos": top_videos,
        "weekly_revenue": {"total": wk_total, "weeks": weeks,
                           "totals": {"ads": None, "subscriptions": wk_total}, "ads_tracked": False},
    }


# COMMAND ----------
# USERS (+ retention, computed once)

RETENTION = None


def retention():
    global RETENTION
    if RETENTION is not None:
        return RETENTION
    rws = rows(f"""
      WITH u AS (SELECT CAST(user_id AS STRING) AS uid, to_date(date_trunc('WEEK', signup_date)) AS wk
                 FROM real_users WHERE signup_date IS NOT NULL),
      a AS (SELECT DISTINCT actor_id, event_date FROM act),
      j AS (SELECT u.wk, u.uid, FLOOR(datediff(a.event_date, u.wk) / 7) AS w
            FROM u LEFT JOIN a ON a.actor_id = u.uid AND a.event_date >= u.wk)
      SELECT wk, COUNT(DISTINCT uid) AS users,
             COUNT(DISTINCT CASE WHEN w = 0 THEN uid END) AS w0, COUNT(DISTINCT CASE WHEN w = 1 THEN uid END) AS w1,
             COUNT(DISTINCT CASE WHEN w = 2 THEN uid END) AS w2, COUNT(DISTINCT CASE WHEN w = 3 THEN uid END) AS w3,
             COUNT(DISTINCT CASE WHEN w = 4 THEN uid END) AS w4
      FROM j GROUP BY wk ORDER BY wk DESC LIMIT 6""")
    cohorts = []
    for r in reversed(rws):
        wk = date.fromisoformat(r["wk"])
        weeks = []
        for k in range(5):
            done = wk + timedelta(days=7 * k + 6) <= D
            weeks.append(round(100.0 * r[f"w{k}"] / r["users"], 1) if (done or k == 0) and r["users"] else None)
        weeks[0] = 100.0 if r["users"] else None   # week 0 = they signed up
        cohorts.append({"week_start": r["wk"], "label": "Wk of " + wk.strftime("%-d %b"),
                        "users": r["users"], "weeks": weeks})
    RETENTION = {"max_weeks": 5, "cohorts": cohorts}
    return RETENTION


def day7_retention(s, e):
    """% of users who signed up in [s-7, e-7] and came back within 7 days."""
    r = one(f"""
      WITH u AS (SELECT CAST(user_id AS STRING) AS uid, signup_date FROM real_users
                 WHERE signup_date BETWEEN date_sub(DATE'{s}', 7) AND date_sub(DATE'{e}', 7))
      SELECT COUNT(*) AS total,
             COUNT_IF(EXISTS (SELECT 1 FROM act a WHERE a.actor_id = u.uid
                              AND a.event_date BETWEEN date_add(u.signup_date, 1) AND date_add(u.signup_date, 7))) AS back
      FROM u""")
    return round(100.0 * r["back"] / r["total"], 1) if r.get("total") else 0.0


def dau(s, e, n):
    r = one(f"""SELECT COUNT(*) AS pairs FROM (SELECT DISTINCT event_date, actor_id FROM act
                WHERE event_date BETWEEN '{s}' AND '{e}')""")
    return round((r["pairs"] or 0) / n, 1)


def churned(s, e, ps, pe):
    return one(f"""SELECT COUNT(*) AS n FROM (
        SELECT DISTINCT actor_id FROM act WHERE event_date BETWEEN '{ps}' AND '{pe}'
          AND actor_id IN (SELECT CAST(user_id AS STRING) FROM real_users)
        EXCEPT
        SELECT DISTINCT actor_id FROM act WHERE event_date BETWEEN '{s}' AND '{e}')""")["n"]


def sessions_per_user(s, e):
    r = one(f"""SELECT COUNT(*) AS n, COUNT(DISTINCT actor_id) AS p FROM {C}silver.sessions
                WHERE session_date BETWEEN '{s}' AND '{e}'""")
    return round(r["n"] / r["p"], 1) if r.get("p") else 0.0


def users_tab(n):
    cs, ce, ps, pe = win(n)
    pps, ppe = (date.fromisoformat(ps) - timedelta(days=n)).isoformat(), (date.fromisoformat(pe) - timedelta(days=n)).isoformat()
    nvr = rows(f"""
      WITH a AS (SELECT DISTINCT event_date, actor_id FROM act),
      f AS (SELECT actor_id, MIN(event_date) AS first_day FROM a GROUP BY actor_id)
      SELECT a.event_date AS date,
             COUNT_IF(a.event_date = f.first_day) AS new,
             COUNT_IF(a.event_date > f.first_day) AS returning
      FROM a JOIN f ON f.actor_id = a.actor_id
      WHERE a.event_date BETWEEN '{cs}' AND '{ce}' GROUP BY a.event_date""")
    hours = rows(f"""SELECT hour(from_utc_timestamp(event_ts, '{PKT}')) AS hour,
                            COUNT(DISTINCT actor_id, event_date) AS active_users
                     FROM act WHERE event_date BETWEEN '{cs}' AND '{ce}' AND event_ts IS NOT NULL GROUP BY 1""")
    hmap = {h["hour"]: h["active_users"] for h in hours}
    most = rows(f"""
      WITH v AS (SELECT user_id, COUNT(*) AS videos FROM {C}silver.video_views_all
                 WHERE user_id IS NOT NULL AND event_date BETWEEN '{cs}' AND '{ce}' GROUP BY user_id),
      w AS (SELECT user_id, SUM(max_pos) AS watch_seconds FROM watch
            WHERE user_id IS NOT NULL AND event_date BETWEEN '{cs}' AND '{ce}' GROUP BY user_id),
      ls AS (SELECT actor_id, MAX(event_ts) AS last_seen FROM act GROUP BY actor_id)
      SELECT u.user_id, {lbl('u.user_id')} AS label, COALESCE(c.country, 'Unknown') AS country,
             COALESCE(p.plan, 'Free') AS plan, v.videos, ROUND(COALESCE(w.watch_seconds, 0), 0) AS watch_seconds,
             ls.last_seen
      FROM v JOIN real_users u ON u.user_id = v.user_id
      LEFT JOIN labels l ON l.user_id = u.user_id
      LEFT JOIN user_country c ON c.user_id = u.user_id
      LEFT JOIN plan_now p ON p.user_id = u.user_id
      LEFT JOIN w ON w.user_id = u.user_id
      LEFT JOIN ls ON ls.actor_id = CAST(u.user_id AS STRING)
      ORDER BY v.videos DESC LIMIT 10""")
    return {
        "kpis": [
            kpi("Daily active users", dau(cs, ce, n), dau(ps, pe, n)),
            kpi("Monthly active users", active_people(cs, ce), active_people(ps, pe)),
            kpi("New users", signups(cs, ce), signups(ps, pe)),
            kpi("Day-7 retention", day7_retention(cs, ce), day7_retention(ps, pe), unit="pct"),
            kpi("Sessions per user", sessions_per_user(cs, ce), sessions_per_user(ps, pe), unit="ratio", change_type="abs"),
            kpi("Churned users", churned(cs, ce, ps, pe), churned(ps, pe, pps, ppe), better="down"),
        ],
        "new_vs_returning": fill_days(nvr, cs, ce, ["new", "returning"]),
        "active_users_by_country": rows(f"""SELECT {country('country')} AS country, COUNT(DISTINCT user_id) AS users
                                            FROM {C}silver.video_views_all
                                            WHERE user_id IS NOT NULL AND event_date BETWEEN '{cs}' AND '{ce}'
                                            GROUP BY 1 ORDER BY users DESC LIMIT 6"""),
        "retention": retention(),
        "when_users_watch": {"timezone": PKT, "hours": [{"hour": h, "active_users": hmap.get(h, 0)} for h in range(24)]},
        "most_active_users": most,
    }


# COMMAND ----------
# USER 360 (all real users, not split by period)

TIMELINE_TYPES = {"session_started": "grey", "session_ended": "grey", "completed": "green", "liked": "red",
                  "played": "blue", "searched": "amber", "stopped_early": "pink", "login": "grey",
                  "ai_generation": "purple", "payment": "green", "watchlist": "blue", "signup": "green",
                  "commented": "blue", "shared": "blue"}

SOURCE_LABEL = """CASE
    WHEN src = 'home' THEN 'Home' WHEN src = 'related' THEN 'Recommended' WHEN src = 'autoplay' THEN 'Auto-play'
    WHEN src = 'search' THEN 'Search' WHEN src = 'continue_watching' THEN 'Continue watching'
    WHEN src LIKE 'category_%' THEN CONCAT('Category › ', initcap(replace(substr(src, 10), '_', ' ')))
    WHEN src = 'category' THEN 'Categories' WHEN src = 'profile' THEN 'Profile'
    WHEN src = 'ai_studio' THEN 'AI Studio' WHEN src = 'direct' THEN 'Direct link' END"""


def user_360():
    profiles = rows(f"""
      WITH lg AS (SELECT user_id, MAX_BY(platform, event_ts) AS dev FROM {C}silver.events
                  WHERE event_type IN ('user_login', 'user_signup') AND user_id IS NOT NULL GROUP BY user_id),
      ls AS (SELECT actor_id, MAX(event_ts) AS last_seen FROM act GROUP BY actor_id)
      SELECT u.user_id, {lbl('u.user_id')} AS label, COALESCE(c.country, 'Unknown') AS country,
             CASE lg.dev WHEN 'app' THEN 'Android app' WHEN 'android_web' THEN 'Mobile web'
                         WHEN 'ios_web' THEN 'Mobile web' WHEN 'desktop_web' THEN 'Desktop web'
                         ELSE 'Unknown' END AS device,
             u.signup_date AS joined, ls.last_seen, COALESCE(p.plan, 'Free') AS plan, u.status
      FROM real_users u
      LEFT JOIN labels l ON l.user_id = u.user_id
      LEFT JOIN user_country c ON c.user_id = u.user_id
      LEFT JOIN lg ON lg.user_id = u.user_id
      LEFT JOIN ls ON ls.actor_id = CAST(u.user_id AS STRING)
      LEFT JOIN plan_now p ON p.user_id = u.user_id""")
    stats = {r["user_id"]: r for r in rows(f"""
      SELECT u.user_id,
             (SELECT COUNT(DISTINCT video_id) FROM {C}silver.video_views_all v WHERE v.user_id = u.user_id) AS videos_watched,
             (SELECT ROUND(COALESCE(SUM(max_pos), 0), 0) FROM watch w WHERE w.user_id = u.user_id) AS watch_seconds,
             (SELECT COUNT(*) FROM likes k WHERE k.user_id = u.user_id) AS likes,
             (SELECT COUNT(*) FROM {C}silver.ai_generations g WHERE g.user_id = u.user_id) AS ai_generations,
             (SELECT COUNT(*) FROM {C}silver.sessions ss WHERE ss.user_id = u.user_id) AS sessions,
             (SELECT COUNT(*) FROM {C}silver.events se WHERE se.user_id = u.user_id AND se.event_type = 'search') AS searches
      FROM real_users u""")}
    sessions = rows(f"""
      SELECT user_id, session_date AS date,
             date_format(from_utc_timestamp(start_ts, '{PKT}'), 'HH:mm') AS start,
             CAST(GREATEST(ROUND(duration_min, 0), 1) AS INT) AS duration_min,
             {device('platform')} AS device, videos,
             CAST(ROUND(watch_min, 0) AS INT) AS watch_min, came_from
      FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY start_ts DESC) AS rn
            FROM {C}silver.sessions WHERE user_id IS NOT NULL)
      WHERE rn <= 10 ORDER BY user_id, date DESC, start DESC""")
    timeline = rows(f"""
      WITH t AS (
        SELECT e.user_id, e.event_ts AS ts,
               CASE e.event_type WHEN 'video_play' THEN 'played' WHEN 'user_login' THEN 'login'
                    WHEN 'user_signup' THEN 'signup' WHEN 'video_like' THEN 'liked'
                    WHEN 'watchlist_add' THEN 'watchlist' WHEN 'comment_created' THEN 'commented' END AS type,
               CASE e.event_type WHEN 'video_play' THEN 'Played' WHEN 'user_login' THEN 'Logged in'
                    WHEN 'user_signup' THEN 'Signed up' WHEN 'video_like' THEN 'Liked'
                    WHEN 'watchlist_add' THEN 'Added to watchlist' WHEN 'comment_created' THEN 'Commented' END AS title,
               CASE WHEN e.event_type IN ('user_login', 'user_signup') THEN concat_ws(' · ', e.props['method'], e.platform)
                    WHEN e.event_type = 'video_play'
                      THEN concat_ws(' · ', COALESCE(x.title, CAST(e.video_id AS STRING)),
                                     CASE WHEN e.props['allowed'] = 'false' THEN 'blocked: daily limit' END,
                                     CONCAT('from ', {SOURCE_LABEL.replace('src', "e.props['source']")}))
                    ELSE COALESCE(x.title, CAST(e.video_id AS STRING)) END AS detail
        FROM {C}silver.events e LEFT JOIN vids x ON x.video_id = e.video_id
        WHERE e.user_id IS NOT NULL
          AND e.event_type IN ('video_play', 'user_login', 'user_signup', 'video_like', 'watchlist_add', 'comment_created')
        UNION ALL
        SELECT s.user_id, s.event_ts, 'searched', 'Searched',
               concat_ws(' · ', CONCAT('"', s.props['query'], '"'), CONCAT(s.props['results_count'], ' results'),
                         CASE WHEN c.pos IS NOT NULL THEN CONCAT('clicked #', CAST(c.pos AS STRING)) END)
        FROM {C}silver.events s
        LEFT JOIN (SELECT props['search_id'] AS sid, MIN(CAST(props['position'] AS INT)) AS pos
                   FROM {C}silver.events WHERE event_type = 'search_click' GROUP BY props['search_id']) c
          ON c.sid = s.props['search_id']
        WHERE s.event_type = 'search' AND s.user_id IS NOT NULL
        UNION ALL
        SELECT e.user_id, e.event_ts, 'shared', 'Shared',
               concat_ws(' · ', COALESCE(x.title, CAST(e.video_id AS STRING)), initcap(replace(e.props['channel'], '_', ' ')))
        FROM {C}silver.events e LEFT JOIN vids x ON x.video_id = e.video_id
        WHERE e.event_type = 'video_share' AND e.user_id IS NOT NULL
        UNION ALL
        SELECT ss.user_id, ss.start_ts, 'session_started', 'Session started',
               concat_ws(' · ', {device('ss.platform')}, {country('ss.country')}, ss.came_from)
        FROM {C}silver.sessions ss WHERE ss.user_id IS NOT NULL
        UNION ALL
        SELECT ss.user_id, ss.end_ts + INTERVAL 1 SECOND, 'session_ended', 'Session ended',
               CONCAT(CAST(GREATEST(ROUND(ss.duration_min, 0), 1) AS INT), ' min in this session · ',
                      CAST(ss.videos AS STRING), ' videos')
        FROM {C}silver.sessions ss WHERE ss.user_id IS NOT NULL
        UNION ALL
        SELECT w.user_id, CAST(w.event_date AS TIMESTAMP),
               CASE WHEN w.max_pct >= 90 THEN 'completed' ELSE 'stopped_early' END,
               CASE WHEN w.max_pct >= 90 THEN 'Completed video' ELSE 'Stopped early' END,
               concat_ws(' · ', COALESCE(x.title, CAST(w.video_id AS STRING)), x.category,
                         CASE WHEN w.max_pct >= 90 THEN CONCAT('watched ', CAST(ROUND(w.max_pct, 0) AS INT), '%')
                              ELSE CONCAT('left at ', CAST(ROUND(w.max_pct, 0) AS INT), '%') END)
        FROM watch w LEFT JOIN vids x ON x.video_id = w.video_id WHERE w.user_id IS NOT NULL
        UNION ALL
        SELECT g.user_id, g.requested_ts, 'ai_generation', 'AI generation',
               concat_ws(' · ', CONCAT('Prompt "', LEFT(COALESCE(g.prompt, ''), 40), '"'), g.style,
                         CASE WHEN g.seconds_taken IS NOT NULL THEN CONCAT(CAST(ROUND(g.seconds_taken / 60, 1) AS STRING), ' min') END,
                         CASE g.outcome WHEN 'completed' THEN 'success' ELSE g.outcome END)
        FROM ai g
        UNION ALL
        SELECT p.user_id, p.created_ts, 'payment',
               CASE WHEN p.is_revenue THEN 'Upgraded plan' ELSE 'Checkout' END,
               concat_ws(' · ', p.plan_name, CONCAT('$', CAST(p.amount_usd AS STRING)), initcap(p.status),
                         CASE WHEN p.is_live THEN NULL ELSE 'sandbox' END)
        FROM {C}silver.payments p
      ),
      r AS (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY t.user_id ORDER BY t.ts DESC) AS rn
            FROM t JOIN real_users u ON u.user_id = t.user_id WHERE t.ts IS NOT NULL)
      SELECT user_id, ts, type, title, detail FROM r WHERE rn <= 50 ORDER BY user_id, ts DESC""")
    favs = rows(f"""SELECT v.user_id, x.category, COUNT(*) AS n FROM {C}silver.video_views_all v
                    JOIN vids x ON x.video_id = v.video_id WHERE v.user_id IS NOT NULL
                    GROUP BY v.user_id, x.category""")
    RECO_TBL = f"{C}gold.user_recommendations"
    has_reco = has_table(RECO_TBL)
    reco = rows(f"""SELECT user_id, video_id, title, category, match_pct, reason FROM {RECO_TBL}
                    WHERE rank <= 5 ORDER BY user_id, rank""") if has_reco else []
    users, best = {}, (None, -1)
    for p in profiles:
        uid = p["user_id"]
        label = p["label"]
        name = label.split(" (")[0] if " (U-" in label else None
        initials = "".join(w[0] for w in (name or label).replace("U-", "U ").split()[:2]).upper()
        st = stats.get(uid, {})
        tl = [{k: t[k] for k in ("ts", "type", "title", "detail")} for t in timeline if t["user_id"] == uid]
        fv = sorted([f for f in favs if f["user_id"] == uid], key=lambda f: -f["n"])[:5]
        tot = sum(f["n"] for f in fv)
        users[str(uid)] = {
            "profile": {"user_id": uid, "label": label, "name": name, "initials": initials,
                        "country": p["country"], "device": p["device"], "joined": p["joined"],
                        "last_seen": p["last_seen"], "plan": p["plan"], "status": p["status"]},
            "stats": {"sessions": st.get("sessions", 0), "videos_watched": st.get("videos_watched", 0),
                      "watch_seconds": st.get("watch_seconds", 0), "likes": st.get("likes", 0),
                      "searches": st.get("searches", 0), "ai_generations": st.get("ai_generations", 0)},
            "timeline_types": TIMELINE_TYPES,
            "timeline_tracked": {"sessions": True, "searches": True, "play_source": True},
            "timeline": tl,
            "favourite_categories": [{"category": f["category"], "pct": round(100.0 * f["n"] / tot, 1)} for f in fv],
            "recommended": [{k: v for k, v in r.items() if k != "user_id"} for r in reco if r["user_id"] == uid],
            "recommended_tracked": has_reco,
            "sessions": [{k: v for k, v in x.items() if k != "user_id"} for x in sessions if x["user_id"] == uid],
            "sessions_tracked": True,
        }
        if (st.get("videos_watched") or 0) > best[1]:
            best = (uid, st.get("videos_watched") or 0)
    return {"default_user_id": best[0], "users": users}


# COMMAND ----------
# CONTENT

def content(n):
    cs, ce, ps, pe = win(n)

    def cnt(sql):
        return one(sql)["n"]
    live_now = cnt("SELECT COUNT(*) AS n FROM vids WHERE NOT is_deleted")
    live_prev = cnt(f"SELECT COUNT(*) AS n FROM vids WHERE NOT is_deleted AND (uploaded IS NULL OR uploaded <= '{pe}')")
    up = lambda s, e: cnt(f"SELECT COUNT(*) AS n FROM vids WHERE uploaded BETWEEN '{s}' AND '{e}'")
    comp = lambda s, e: one(f"SELECT AVG(max_pct) AS v FROM watch WHERE event_date BETWEEN '{s}' AND '{e}'")["v"]
    lk = lambda s, e: cnt(f"SELECT COUNT(*) AS n FROM likes WHERE like_date BETWEEN '{s}' AND '{e}'")
    cm = lambda s, e: cnt(f"SELECT COUNT(*) AS n FROM comments WHERE comment_date BETWEEN '{s}' AND '{e}'")
    drop = rows(f"""
      WITH w AS (SELECT max_pct FROM watch WHERE event_date BETWEEN '{cs}' AND '{ce}'),
      p AS (SELECT explode(sequence(0, 100, 10)) AS point_pct)
      SELECT p.point_pct, ROUND(100.0 * COUNT_IF(w.max_pct >= p.point_pct) / COUNT(*), 1) AS still_watching_pct
      FROM p CROSS JOIN w GROUP BY p.point_pct ORDER BY p.point_pct""")
    if not drop:
        drop = [{"point_pct": p, "still_watching_pct": 0.0} for p in range(0, 101, 10)]
    perf = rows(f"""
      WITH v AS (SELECT video_id, COUNT(*) AS views FROM {C}silver.video_views_all
                 WHERE event_date BETWEEN '{cs}' AND '{ce}' GROUP BY video_id),
      w AS (SELECT video_id, ROUND(AVG(max_pct), 1) AS completion_pct FROM watch
            WHERE event_date BETWEEN '{cs}' AND '{ce}' GROUP BY video_id),
      l AS (SELECT video_id, COUNT(*) AS likes FROM likes GROUP BY video_id),
      c AS (SELECT video_id, COUNT(*) AS comments FROM comments GROUP BY video_id)
      SELECT x.video_id, x.title, x.category, x.uploaded, v.views,
             COALESCE(l.likes, 0) AS likes, COALESCE(c.comments, 0) AS comments, w.completion_pct,
             ROUND(100.0 * COALESCE(l.likes, 0) / v.views, 1) AS like_rate_pct
      FROM v JOIN vids x ON x.video_id = v.video_id
      LEFT JOIN w ON w.video_id = v.video_id LEFT JOIN l ON l.video_id = v.video_id
      LEFT JOIN c ON c.video_id = v.video_id
      ORDER BY v.views DESC LIMIT 20""")
    shares = lambda s, e: cnt(f"""SELECT COUNT(*) AS n FROM {C}silver.events
                                   WHERE event_type = 'video_share' AND event_date BETWEEN '{s}' AND '{e}'""")
    attention = rows(f"""
      WITH w AS (SELECT video_id, ROUND(AVG(max_pct), 0) AS pct, COUNT(*) AS sessions FROM watch
                 WHERE event_date BETWEEN '{cs}' AND '{ce}' GROUP BY video_id),
      lv AS (SELECT video_id, MAX(event_date) AS last_view FROM {C}silver.video_views_all GROUP BY video_id),
      b AS (SELECT video_id, SUM(CAST(props['wait_ms'] AS DOUBLE)) / 1000 AS buf_s, COUNT(*) AS n
            FROM {C}silver.events
            WHERE event_type = 'buffering' AND COALESCE(props['initial'], 'false') <> 'true'
              AND event_date BETWEEN '{cs}' AND '{ce}' GROUP BY video_id),
      ws AS (SELECT video_id, SUM(max_pos) AS watch_s FROM watch
             WHERE event_date BETWEEN '{cs}' AND '{ce}' GROUP BY video_id)
      SELECT * FROM (
        SELECT x.video_id, x.title,
               CONCAT('Buffering ', CAST(CAST(ROUND(100 * b.buf_s / (COALESCE(ws.watch_s, 0) + b.buf_s), 0) AS INT) AS STRING), '%') AS reason,
               'buffering' AS kind, 0 AS prio
        FROM b JOIN vids x ON x.video_id = b.video_id LEFT JOIN ws ON ws.video_id = b.video_id
        WHERE NOT x.is_deleted AND b.n >= 3
          AND 100 * b.buf_s / (COALESCE(ws.watch_s, 0) + b.buf_s) >= 5
        UNION ALL
        SELECT x.video_id, x.title, CONCAT(CAST(CAST(w.pct AS INT) AS STRING), '% completion') AS reason,
               'low_completion' AS kind, 1 AS prio
        FROM w JOIN vids x ON x.video_id = w.video_id
        WHERE NOT x.is_deleted AND w.pct < 40 AND w.sessions >= 2
        UNION ALL
        SELECT x.video_id, x.title, 'No views in 7 days', 'no_views', 2
        FROM vids x LEFT JOIN lv ON lv.video_id = x.video_id
        WHERE NOT x.is_deleted AND (lv.last_view IS NULL OR lv.last_view < date_sub(DATE'{D}', 6)))
      ORDER BY prio, title LIMIT 8""")
    for a in attention:
        a.pop("prio", None)
    return {
        "kpis": [
            kpi("Videos live", live_now, live_prev, change_type="abs"),
            kpi("New uploads", up(cs, ce), up(ps, pe)),
            kpi("Avg completion", num(comp(cs, ce)) or 0.0, num(comp(ps, pe)) or 0.0, unit="pct"),
            kpi("Likes", lk(cs, ce), lk(ps, pe)),
            kpi("Comments", cm(cs, ce), cm(ps, pe)),
            kpi("Shares", shares(cs, ce), shares(ps, pe)),
        ],
        "views_by_category": rows(f"""
          SELECT TRIM(cat) AS category, COUNT(*) AS views
          FROM {C}silver.video_views_all v JOIN vids x ON x.video_id = v.video_id
          LATERAL VIEW explode(split(x.categories, ',')) t AS cat
          WHERE v.event_date BETWEEN '{cs}' AND '{ce}'
          GROUP BY TRIM(cat) ORDER BY views DESC LIMIT 6"""),
        "drop_off": drop,
        "video_performance": perf,
        "needs_attention": attention,
        "needs_attention_kinds_tracked": {"low_completion": True, "no_views": True, "buffering": True, "reports": False},
        "uploads_by_admin": [], "uploads_by_admin_tracked": False,
    }


# COMMAND ----------
# REVENUE

def revenue(n):
    cs, ce, ps, pe = win(n)
    real_now = one("SELECT COUNT(*) AS n FROM real_users")["n"] or 0
    real_prev = one(f"SELECT COUNT(*) AS n FROM real_users WHERE signup_date <= '{pe}'")["n"] or 0

    def mrr(day):
        return one(f"""SELECT COALESCE(SUM(CASE WHEN lower(billing_cycle) LIKE 'year%' THEN amount_usd / 12
                                             ELSE amount_usd END), 0) AS v
                       FROM {C}silver.subscriptions s JOIN real_users u ON u.user_id = s.user_id
                       WHERE lower(s.status) = 'active' AND to_date(s.starts_ts) <= '{day}'
                         AND (s.ends_ts IS NULL OR to_date(s.ends_ts) > '{day}')""")["v"]

    def payers(s, e):
        return one(f"""SELECT COUNT(DISTINCT user_id) AS n FROM {C}silver.payments
                       WHERE is_revenue AND to_date(created_ts) BETWEEN '{s}' AND '{e}'""")["n"]

    def cancelled(s, e):
        return one(f"""SELECT COUNT(*) AS n FROM {C}silver.subscriptions
                       WHERE lower(status) IN ('cancelled', 'canceled')
                         AND to_date(COALESCE(ends_ts, starts_ts)) BETWEEN '{s}' AND '{e}'""")["n"]

    rev, prev_rev = float(revenue_sum(cs, ce)), float(revenue_sum(ps, pe))
    daily = rows(f"""SELECT to_date(created_ts) AS date,
                            ROUND(SUM(CASE WHEN is_revenue THEN amount_usd ELSE 0 END), 2) AS plans
                     FROM {C}silver.payments WHERE to_date(created_ts) BETWEEN '{cs}' AND '{ce}' GROUP BY 1""")
    daily = fill_days(daily, cs, ce, ["plans"])
    for d in daily:
        d["ads"] = None
    return {
        "kpis": [
            kpi("Total revenue", rev, prev_rev, unit="usd", nd=2),
            kpi("Ads revenue", None, None, unit="usd", tracked=False),
            kpi("Plan revenue (MRR)", float(mrr(ce)), float(mrr(pe)), unit="usd", nd=2),
            kpi("Revenue per user", rev / real_now if real_now else 0.0,
                prev_rev / real_prev if real_prev else 0.0, unit="usd", nd=3),
            kpi("Free → paid", round(100.0 * payers(cs, ce) / real_now, 1) if real_now else 0.0,
                round(100.0 * payers(ps, pe) / real_prev, 1) if real_prev else 0.0, unit="pct"),
            kpi("Cancelled plans", cancelled(cs, ce), cancelled(ps, pe), better="down"),
        ],
        "daily_revenue": {"points": daily, "ads_tracked": False},
        "plan_revenue": rows(f"""
          WITH u AS (SELECT p.plan, COUNT(*) AS users FROM plan_now p JOIN real_users r ON r.user_id = p.user_id GROUP BY p.plan),
          r AS (SELECT plan_name AS plan, ROUND(SUM(CASE WHEN is_revenue THEN amount_usd ELSE 0 END), 2) AS revenue
                FROM {C}silver.payments WHERE to_date(created_ts) BETWEEN '{cs}' AND '{ce}' GROUP BY plan_name)
          SELECT COALESCE(u.plan, r.plan) AS plan, COALESCE(u.users, 0) AS users, COALESCE(r.revenue, 0.0) AS revenue
          FROM u FULL OUTER JOIN r ON r.plan = u.plan
          WHERE COALESCE(u.plan, r.plan) IS NOT NULL
          ORDER BY revenue DESC, users DESC"""),
        "ad_rpm_by_country": [], "ad_rpm_tracked": False,
        "revenue_by_country": rows(f"""
          SELECT COALESCE(c.country, 'Unknown') AS country,
                 ROUND(SUM(CASE WHEN p.is_revenue THEN p.amount_usd ELSE 0 END), 2) AS revenue
          FROM {C}silver.payments p LEFT JOIN user_country c ON c.user_id = p.user_id
          WHERE to_date(p.created_ts) BETWEEN '{cs}' AND '{ce}'
          GROUP BY 1 ORDER BY revenue DESC LIMIT 6"""),
        "recent_payments": rows(f"""
          SELECT to_date(p.created_ts) AS date, p.user_id, {lbl('p.user_id')} AS label,
                 COALESCE(p.plan_name, 'Unknown') AS plan, ROUND(p.amount_usd, 2) AS amount,
                 initcap(COALESCE(p.gateway, 'n/a')) AS method,
                 CASE WHEN p.is_live THEN 'live' ELSE 'sandbox' END AS env,
                 CASE WHEN p.is_paid THEN 'Paid' ELSE initcap(p.status) END AS status
          FROM {C}silver.payments p LEFT JOIN labels l ON l.user_id = p.user_id
          ORDER BY p.created_ts DESC LIMIT 10"""),
    }


# COMMAND ----------
# AI STUDIO

THEME = """CASE
  WHEN lower(prompt) RLIKE 'cat|dog|lion|tiger|animal|bird|fish|elephant|monkey|horse|rabbit|bear|panda|mango|chef' THEN 'Animals'
  WHEN lower(prompt) RLIKE 'hero|super|batman|spider|power|robot' THEN 'Superheroes'
  WHEN lower(prompt) RLIKE 'princess|fairy|dragon|magic|castle|king|queen|unicorn' THEN 'Fairy tales'
  WHEN lower(prompt) RLIKE 'space|rocket|planet|moon|star|alien|astronaut' THEN 'Space'
  WHEN lower(prompt) RLIKE 'sport|football|cricket|soccer|race|ball|game' THEN 'Sports'
  ELSE 'Other' END"""


def ai_studio(n):
    cs, ce, ps, pe = win(n)

    def agg(s, e):
        return one(f"""SELECT COUNT(*) AS gens, COUNT(DISTINCT user_id) AS creators,
                              COUNT_IF(outcome = 'completed') AS ok,
                              AVG(CASE WHEN outcome = 'completed' THEN seconds_taken END) AS secs
                       FROM {C}silver.ai_generations WHERE requested_date BETWEEN '{s}' AND '{e}'""")
    a, b = agg(cs, ce), agg(ps, pe)
    rate = lambda r: round(100.0 * r["ok"] / r["gens"], 1) if r.get("gens") else 0.0
    per_day = fill_days(rows(f"""SELECT requested_date AS date, COUNT(*) AS generations
                                 FROM {C}silver.ai_generations WHERE requested_date BETWEEN '{cs}' AND '{ce}'
                                 GROUP BY 1"""), cs, ce, ["generations"])
    by_plan = rows(f"""SELECT COALESCE(p.plan, 'Free') AS plan, COUNT(*) AS generations
                       FROM {C}silver.ai_generations g LEFT JOIN plan_now p ON p.user_id = g.user_id
                       WHERE g.requested_date BETWEEN '{cs}' AND '{ce}' GROUP BY 1 ORDER BY generations DESC""")
    themes = rows(f"""SELECT {THEME} AS theme, COUNT(*) AS n FROM ai
                      WHERE requested_date BETWEEN '{cs}' AND '{ce}' GROUP BY 1 ORDER BY n DESC LIMIT 5""")
    themes = [{"theme": t["theme"], "pct": t["pct"]} for t in pct_list(themes, "n")]
    jobs = rows(f"""
      SELECT CONCAT('J-', CAST(g.generation_id AS STRING)) AS job_id, g.user_id, {lbl('g.user_id')} AS label,
             COALESCE(p.plan, 'Free') AS plan, LEFT(COALESCE(g.prompt, ''), 60) AS prompt,
             g.seconds_taken AS seconds,
             CASE g.outcome WHEN 'completed' THEN 'Success' WHEN 'failed' THEN 'Failed' ELSE 'Stuck' END AS status,
             CAST(NULL AS DOUBLE) AS cost
      FROM ai g LEFT JOIN labels l ON l.user_id = g.user_id LEFT JOIN plan_now p ON p.user_id = g.user_id
      ORDER BY g.requested_ts DESC LIMIT 10""")
    return {
        "kpis": [
            kpi("Generations", a["gens"], b["gens"]),
            kpi("Creators", a["creators"], b["creators"]),
            kpi("Success rate", rate(a), rate(b), unit="pct"),
            kpi("Avg generation time", num(a.get("secs"), 0) or 0, num(b.get("secs"), 0) or 0,
                unit="seconds", better="down", change_type="abs"),
            kpi("GPU cost (Modal)", None, None, unit="usd", better="down", tracked=False),
            kpi("Cost per video", None, None, unit="usd", better="down", tracked=False),
        ],
        "per_day": per_day,
        "by_plan": pct_list(by_plan, "generations"),
        "prompt_themes": themes,
        "recent_jobs": jobs,
    }


# COMMAND ----------
# BUILD

started = time.time()
snapshot = {
    "schema_version": "1",
    "generated_at": datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z"),
    "data_through": D.isoformat(),
    "default_period": "30d",
    "periods": list(PERIODS),
    "meta": {
        "refreshed": "Refreshed daily 02:30 UTC",
        "source": "Source: Databricks · cartflixai lakehouse · Kafka + MySQL",
        "currency": "USD",
        "filters": {
            "date": {"supported": True, "options": [{"key": "7d", "label": "Last 7 days"},
                                                    {"key": "30d", "label": "Last 30 days"},
                                                    {"key": "90d", "label": "Last 90 days"}]},
            **{f: {"supported": False} for f in ["country", "plan", "device", "category",
                                                  "uploaded_by", "type", "source", "status"]},
        },
    },
    "tabs": {
        "overview": {p: overview(n) for p, n in PERIODS.items()},
        "users": {p: users_tab(n) for p, n in PERIODS.items()},
        "user_360": user_360(),
        "content": {p: content(n) for p, n in PERIODS.items()},
        "revenue": {p: revenue(n) for p, n in PERIODS.items()},
        "ai_studio": {p: ai_studio(n) for p, n in PERIODS.items()},
    },
}
body = json.dumps(snapshot, ensure_ascii=False, separators=(",", ":"), default=str)
print(f"Built in {time.time() - started:.0f}s · {len(body.encode()) / 1024:.0f} KB")

# Quick sanity checks: fail loudly instead of sending a broken snapshot
for tab in ["overview", "users", "content", "revenue", "ai_studio"]:
    for p in PERIODS:
        assert len(snapshot["tabs"][tab][p]["kpis"]) == 6, (tab, p)
assert len(body.encode()) < 5 * 1024 * 1024, "snapshot too large"


# COMMAND ----------
# SEND (signed)

if SEND:
    import requests
    secret = dbutils.secrets.get("cartflix", "analytics_ingest_secret")  # noqa: F821
    ts = str(int(time.time()))
    sig = hmac.new(secret.encode(), (ts + "." + body).encode(), hashlib.sha256).hexdigest()
    last = None
    for attempt in range(3):
        try:
            r = requests.post(ENDPOINT, data=body.encode(), timeout=60, headers={
                "Content-Type": "application/json", "Accept": "application/json",
                "User-Agent": "cartflix-databricks/1.0",
                "X-Cartflix-Timestamp": ts, "X-Cartflix-Signature": sig})
            last = (r.status_code, r.text[:200])
            if r.status_code in (201, 409):   # 409 = an earlier try already got through
                print("Sent ✅", r.status_code, r.text[:200])
                break
            if r.status_code in (400, 401, 413, 422):
                break                          # retrying won't help
        except Exception as e:                 # network hiccup
            last = ("network", repr(e))
        time.sleep(10 * (attempt + 1))
    if not last or last[0] not in (201, 409):
        raise Exception(f"Snapshot NOT sent: {last}")
