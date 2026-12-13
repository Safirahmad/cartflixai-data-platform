# Databricks notebook source
# CartflixAI daily pipeline: R2 -> Bronze -> Silver -> Gold
# Runs once a day as the first task of the Databricks job "cartflix_daily" (can also be run by hand).

from pyspark.sql import functions as F

CATALOG = "cartflixai"
R2_ROOT = "r2://cartflix-events@<R2_ACCOUNT_ID>.r2.cloudflarestorage.com/raw"   # read via a Unity Catalog external location (read-only token)
CKPT = f"/Volumes/{CATALOG}/bronze/checkpoints"
LAUNCH_DATE = "2026-06-18"

EVENT_TOPICS = ["video_events", "engagement_events", "user_events", "ai_events", "client_events"]
MYSQL_TABLES = [
    "videos", "categories", "categories_with_videos", "tags", "tags_with_videos",
    "users", "roles", "model_has_roles",
    "cartflix_plans", "cartflix_subscriptions", "cartflix_payments",
    "ai_generations", "video_views", "video_likes", "watchlists",
    "video_comments", "cartflix_video_plays",
]
EVENT_SCHEMA = """
  event_id STRING, event_type STRING, event_time STRING,
  user_id BIGINT, anonymous_id STRING, video_id BIGINT,
  country STRING, platform STRING,
  properties STRING, schema_version INT
"""

errors = []


def step(name, fn):
    try:
        fn()
        print(f"OK    {name}")
    except Exception as e:
        errors.append(name)
        print(f"FAIL  {name}: {str(e)[:300]}")


def path_exists(p):
    try:
        dbutils.fs.ls(p)
        return True
    except Exception:
        return False


spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.checkpoints")

# COMMAND ----------
# 1) BRONZE: Kafka events (Auto Loader, only new files)

def load_event_topic(topic):
    src = f"{R2_ROOT}/{topic}/"
    if not path_exists(src):
        print(f"SKIP  bronze.{topic}: no files in R2 yet")
        return
    (spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .schema(EVENT_SCHEMA)
        .load(src)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
     .writeStream
        .option("checkpointLocation", f"{CKPT}/{topic}")
        .trigger(availableNow=True)
        .toTable(f"{CATALOG}.bronze.{topic}")
     .awaitTermination())

for t in EVENT_TOPICS:
    step(f"bronze.{t}", lambda t=t: load_event_topic(t))

# COMMAND ----------
# 2) BRONZE: daily MySQL snapshot (full table each day)

def load_mysql_table(t):
    df = (spark.read.json(f"{R2_ROOT}/mysql/{t}/")
            .withColumn("_source_file", F.col("_metadata.file_path")))
    if len(df.columns) <= 2:
        print(f"SKIP  bronze.mysql_{t}: empty table")
        return
    (df.write.mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(f"{CATALOG}.bronze.mysql_{t}"))

for t in MYSQL_TABLES:
    step(f"bronze.mysql_{t}", lambda t=t: load_mysql_table(t))

# COMMAND ----------
# 3) SILVER

def silver_events():
    parts = []
    for topic in EVENT_TOPICS:
        if spark.catalog.tableExists(f"{CATALOG}.bronze.{topic}"):
            short = topic.replace("_events", "")
            parts.append(f"SELECT '{short}' AS topic, * FROM {CATALOG}.bronze.{topic}")
    union_sql = "\n  UNION ALL\n  ".join(parts)
    spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.silver.events
    COMMENT 'All CartflixAI events: deduplicated, typed, test rows removed'
    AS
    WITH all_bronze AS (
      {union_sql}
    ),
    dedup AS (
      SELECT * FROM all_bronze
      QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY _ingested_at) = 1
    )
    SELECT
      event_id, topic, event_type,
      try_cast(event_time AS TIMESTAMP)               AS event_ts,
      to_date(try_cast(event_time AS TIMESTAMP))      AS event_date,
      user_id, anonymous_id,
      COALESCE(CAST(user_id AS STRING), anonymous_id) AS actor_id,
      video_id, country, platform,
      from_json(properties, 'map<string,string>')     AS props,
      schema_version, _source_file, _ingested_at
    FROM dedup
    WHERE event_id IS NOT NULL
      AND event_type NOT IN ('test', 'php_test')
    """)


def latest(table):
    return f"(SELECT * FROM {CATALOG}.bronze.mysql_{table} WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM {CATALOG}.bronze.mysql_{table}))"


def silver_videos():
    spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.silver.videos
    COMMENT 'One row per video: title, status, categories (latest MySQL snapshot)'
    AS
    WITH v AS {latest('videos')},
    cwv AS (SELECT * FROM {latest('categories_with_videos')} x WHERE x.deleted_at IS NULL),
    c AS {latest('categories')}
    SELECT
      v.id AS video_id, v.title, v.status, v.featured,
      try_cast(v.created_at AS TIMESTAMP)               AS uploaded_at,
      v.deleted_at IS NOT NULL                          AS is_deleted,
      array_join(array_sort(collect_set(c.name)), ', ') AS categories
    FROM v
    LEFT JOIN cwv ON cwv.video_id = v.id
    LEFT JOIN c   ON c.id = cwv.cat_id
    GROUP BY v.id, v.title, v.status, v.featured, v.created_at, v.deleted_at
    """)


def silver_users():
    # Name only exists once the exporter sends it; otherwise NULL (the pipeline must not stop)
    has_name = "name" in spark.table(f"{CATALOG}.bronze.mysql_users").columns
    name_col = "u.name" if has_name else "CAST(NULL AS STRING)"
    name_grp = ", u.name" if has_name else ""
    spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.silver.users
    COMMENT 'One row per user: signup date, status, roles, staff flag (no personal data)'
    AS
    WITH u AS {latest('users')},
    mr AS (SELECT * FROM {latest('model_has_roles')} x WHERE x.model_type LIKE '%User'),
    r AS {latest('roles')}
    SELECT
      u.id                                              AS user_id,
      {name_col}                                        AS user_name,
      u.status,
      u.email_verified = 1                              AS email_verified,
      try_cast(u.created_at AS TIMESTAMP)               AS signup_ts,
      to_date(try_cast(u.created_at AS TIMESTAMP))      AS signup_date,
      u.deleted_at IS NOT NULL                          AS is_deleted,
      array_join(array_sort(collect_set(r.name)), ', ') AS roles,
      MAX(CASE WHEN r.name IN ('Admin', 'Super Admin') THEN 1 ELSE 0 END) = 1 AS is_staff
    FROM u
    LEFT JOIN mr ON mr.model_id = u.id
    LEFT JOIN r  ON r.id = mr.role_id
    GROUP BY u.id{name_grp}, u.status, u.email_verified, u.created_at, u.deleted_at
    """)
    spark.sql(f"""
    CREATE OR REPLACE VIEW {CATALOG}.silver.staff_users AS
    SELECT user_id FROM {CATALOG}.silver.users WHERE is_staff
    """)
    # Dashboard label: "Ali (U-112)", naam na ho to "U-112"
    spark.sql(f"""
    CREATE OR REPLACE VIEW {CATALOG}.silver.user_labels AS
    SELECT user_id,
           CASE WHEN NULLIF(TRIM(user_name), '') IS NULL THEN CONCAT('U-', CAST(user_id AS STRING))
                ELSE CONCAT(TRIM(user_name), ' (U-', CAST(user_id AS STRING), ')') END AS user_label
    FROM {CATALOG}.silver.users
    """)


def silver_video_views_all():
    spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.silver.video_views_all
    COMMENT 'Real video views since launch: MySQL history before Kafka cutoff + Kafka after. Test/staff users removed.'
    AS
    WITH cutoff AS (
      SELECT MIN(event_ts) AS ts FROM {CATALOG}.silver.events WHERE event_type = 'video_view'
    ),
    mysql_views AS {latest('video_views')},
    all_views AS (
      SELECT 'mysql' AS source, try_cast(m.created_at AS TIMESTAMP) AS event_ts,
             m.user_id, m.video_id, m.country
      FROM mysql_views m, cutoff c
      WHERE try_cast(m.created_at AS TIMESTAMP) < c.ts
      UNION ALL
      SELECT 'kafka', e.event_ts, e.user_id, e.video_id, e.country
      FROM {CATALOG}.silver.events e
      WHERE e.event_type = 'video_view'
    )
    SELECT a.source, a.event_ts, to_date(a.event_ts) AS event_date,
           a.user_id, a.video_id, a.country
    FROM all_views a
    LEFT JOIN {CATALOG}.silver.users u ON u.user_id = a.user_id
    WHERE a.event_ts >= '{LAUNCH_DATE}'
      AND (a.user_id IS NULL OR (NOT u.is_deleted AND NOT u.is_staff))
    """)


def silver_payments():
    spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.silver.payments
    COMMENT 'Payments in USD (source stores cents). is_revenue = live + paid only.'
    AS
    SELECT
      id AS payment_id, user_id, plan_id, plan_name, level, billing_cycle,
      ROUND(CAST(amount AS DOUBLE) / 100, 2)     AS amount_usd,
      currency, gateway, gateway_env, status,
      try_cast(created_at AS TIMESTAMP)          AS created_ts,
      try_cast(paid_at AS TIMESTAMP)             AS paid_ts,
      gateway_env = 'live'                       AS is_live,
      lower(status) IN ('paid','completed','success','succeeded') AS is_paid,
      gateway_env = 'live'
        AND lower(status) IN ('paid','completed','success','succeeded') AS is_revenue
    FROM {latest('cartflix_payments')} x
    """)


def silver_subscriptions():
    spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.silver.subscriptions
    COMMENT 'Subscriptions (amount already in USD). Current state.'
    AS
    SELECT
      id AS subscription_id, user_id, plan_id, plan_name, level, billing_cycle,
      CAST(amount AS DOUBLE)                     AS amount_usd,
      status, source,
      try_cast(starts_at AS TIMESTAMP)           AS starts_ts,
      try_cast(ends_at AS TIMESTAMP)             AS ends_ts,
      status = 'active' AND try_cast(ends_at AS TIMESTAMP) > current_timestamp() AS is_active_now
    FROM {latest('cartflix_subscriptions')} x
    """)


def silver_ai_generations():
    spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.silver.ai_generations
    COMMENT 'AI video generations with outcome and time taken'
    AS
    SELECT
      g.id AS generation_id, g.user_id, g.style, g.length, g.shape, g.status,
      try_cast(g.created_at AS TIMESTAMP)          AS requested_ts,
      to_date(try_cast(g.created_at AS TIMESTAMP)) AS requested_date,
      try_cast(g.completed_at AS TIMESTAMP)        AS completed_ts,
      CASE
        WHEN g.error IS NOT NULL AND g.error <> '' THEN 'failed'
        WHEN g.completed_at IS NOT NULL            THEN 'completed'
        ELSE 'in_progress_or_stuck'
      END                                          AS outcome,
      timestampdiff(SECOND, try_cast(g.created_at AS TIMESTAMP), try_cast(g.completed_at AS TIMESTAMP)) AS seconds_taken,
      g.error,
      COALESCE(u.is_staff, false)                  AS is_staff,
      COALESCE(u.is_deleted, false)                AS user_deleted
    FROM {latest('ai_generations')} g
    LEFT JOIN {CATALOG}.silver.users u ON u.user_id = g.user_id
    """)


def silver_sessions():
    """Sessionization: each person's events in time order; a 30-minute gap starts a new session."""
    spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.silver.sessions
    COMMENT 'One row per visit (session): 30 min without activity starts a new one. Staff excluded.'
    AS
    WITH e AS (
      SELECT e.actor_id, e.user_id, e.event_ts, e.event_type, e.platform, e.country, e.video_id, e.props
      FROM {CATALOG}.silver.events e
      LEFT JOIN {CATALOG}.silver.staff_users s ON s.user_id = e.user_id
      WHERE e.event_ts IS NOT NULL AND e.actor_id IS NOT NULL AND s.user_id IS NULL
    ),
    g AS (
      SELECT *, LAG(event_ts) OVER (PARTITION BY actor_id ORDER BY event_ts) AS prev_ts FROM e
    ),
    n AS (
      SELECT *, SUM(CASE WHEN prev_ts IS NULL OR event_ts > prev_ts + INTERVAL 30 MINUTES THEN 1 ELSE 0 END)
                  OVER (PARTITION BY actor_id ORDER BY event_ts ROWS UNBOUNDED PRECEDING) AS sess_no
      FROM g
    ),
    watch AS (
      SELECT actor_id, sess_no, SUM(pos) AS watch_seconds FROM (
        SELECT actor_id, sess_no, video_id, MAX(CAST(props['position_seconds'] AS DOUBLE)) AS pos
        FROM n WHERE event_type = 'watch_progress' GROUP BY actor_id, sess_no, video_id)
      GROUP BY actor_id, sess_no
    ),
    src AS (
      SELECT actor_id, sess_no, MIN_BY(came_from, event_ts) AS came_from FROM (
        SELECT actor_id, sess_no, event_ts,
          CASE
            WHEN props['utm_source'] = 'share' THEN 'Shared link'
            WHEN props['utm_source'] IN ('push', 'notification') OR props['utm_medium'] = 'notification' THEN 'Push notification'
            WHEN props['utm_source'] = 'email' OR props['utm_medium'] = 'email' THEN 'Email'
            WHEN props['referrer_domain'] LIKE '%google.%' OR props['referrer_domain'] LIKE '%bing.%'
              OR props['referrer_domain'] LIKE '%yahoo.%' OR props['referrer_domain'] LIKE '%duckduckgo.%' THEN 'Google search'
            WHEN props['referrer_domain'] LIKE '%facebook.%' OR props['referrer_domain'] LIKE '%instagram.%'
              OR props['referrer_domain'] LIKE '%whatsapp.%' OR props['referrer_domain'] LIKE '%linkedin.%'
              OR props['referrer_domain'] LIKE '%tiktok.%' OR props['referrer_domain'] LIKE '%youtube.%'
              OR props['referrer_domain'] IN ('t.co', 'x.com', 'twitter.com') THEN 'Social'
            WHEN props['referrer_domain'] IS NOT NULL THEN CONCAT('Link: ', props['referrer_domain'])
            WHEN props['is_pwa'] = 'true' THEN 'Opened app'
            ELSE 'Direct'
          END AS came_from
        FROM n WHERE event_type = 'session_start')
      GROUP BY actor_id, sess_no
    )
    SELECT
      CONCAT(n.actor_id, '-', CAST(n.sess_no AS STRING))                       AS session_key,
      n.actor_id,
      MAX(n.user_id)                                                            AS user_id,
      MIN(n.event_ts)                                                           AS start_ts,
      MAX(n.event_ts)                                                           AS end_ts,
      to_date(MIN(n.event_ts))                                                  AS session_date,
      ROUND((unix_timestamp(MAX(n.event_ts)) - unix_timestamp(MIN(n.event_ts))) / 60, 1) AS duration_min,
      COUNT(*)                                                                  AS events,
      COUNT(DISTINCT CASE WHEN n.event_type IN ('video_view', 'video_play') THEN n.video_id END) AS videos,
      ROUND(COALESCE(MAX(w.watch_seconds), 0) / 60, 1)                          AS watch_min,
      MIN_BY(n.platform, n.event_ts)                                            AS platform,
      MIN_BY(n.country, n.event_ts)                                             AS country,
      COALESCE(MAX(s.came_from),
               CASE WHEN MIN_BY(n.platform, n.event_ts) = 'app' THEN 'Opened app' ELSE 'Unknown' END) AS came_from
    FROM n
    LEFT JOIN watch w ON w.actor_id = n.actor_id AND w.sess_no = n.sess_no
    LEFT JOIN src   s ON s.actor_id = n.actor_id AND s.sess_no = n.sess_no
    GROUP BY n.actor_id, n.sess_no
    """)


step("silver.events", silver_events)
step("silver.videos", silver_videos)
step("silver.users", silver_users)
step("silver.sessions", silver_sessions)
step("silver.video_views_all", silver_video_views_all)
step("silver.payments", silver_payments)
step("silver.subscriptions", silver_subscriptions)
step("silver.ai_generations", silver_ai_generations)

# COMMAND ----------
# 4) GOLD

def gold_daily_overview():
    spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.gold.daily_overview
    COMMENT 'One row per day per segment (customer / staff / guest)'
    AS
    SELECT
      e.event_date,
      CASE WHEN e.user_id IS NULL THEN 'guest'
           WHEN s.user_id IS NOT NULL THEN 'staff'
           ELSE 'customer' END                                          AS segment,
      COUNT(DISTINCT e.actor_id)                                        AS active_people,
      COUNT_IF(e.event_type = 'video_view')                             AS video_views,
      COUNT_IF(e.event_type = 'video_play')                             AS video_plays,
      COUNT_IF(e.event_type = 'video_play' AND e.props['allowed'] = 'false') AS plays_blocked_by_limit,
      COUNT_IF(e.event_type = 'user_login')                             AS logins,
      COUNT_IF(e.event_type = 'user_signup')                            AS signups,
      COUNT_IF(e.event_type IN ('video_like','watchlist_add','comment_created')) AS engagements
    FROM {CATALOG}.silver.events e
    LEFT JOIN {CATALOG}.silver.staff_users s ON e.user_id = s.user_id
    GROUP BY e.event_date, segment
    """)


def gold_video_daily():
    spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.gold.video_daily
    COMMENT 'One row per video per day: views, viewers, how much was watched (Kafka era)'
    AS
    WITH views AS (
      SELECT event_date, video_id, COUNT(*) AS views, COUNT(DISTINCT actor_id) AS unique_viewers
      FROM {CATALOG}.silver.events
      WHERE event_type = 'video_view' AND video_id IS NOT NULL
      GROUP BY event_date, video_id
    ),
    watch AS (
      SELECT event_date, video_id, actor_id, MAX(CAST(props['percent'] AS DOUBLE)) AS max_pct
      FROM {CATALOG}.silver.events
      WHERE event_type = 'watch_progress'
      GROUP BY event_date, video_id, actor_id
    ),
    watch_agg AS (
      SELECT event_date, video_id, ROUND(AVG(max_pct), 1) AS avg_watched_pct,
             COUNT_IF(max_pct >= 90) AS completions
      FROM watch
      GROUP BY event_date, video_id
    )
    SELECT v.event_date, v.video_id, v.views, v.unique_viewers,
           w.avg_watched_pct, COALESCE(w.completions, 0) AS completions
    FROM views v
    LEFT JOIN watch_agg w ON v.event_date = w.event_date AND v.video_id = w.video_id
    """)
    spark.sql(f"""
    CREATE OR REPLACE VIEW {CATALOG}.gold.video_daily_named AS
    SELECT d.event_date, d.video_id, v.title, v.categories,
           d.views, d.unique_viewers, d.avg_watched_pct, d.completions
    FROM {CATALOG}.gold.video_daily d
    LEFT JOIN {CATALOG}.silver.videos v ON v.video_id = d.video_id
    """)


def gold_video_views_daily_full():
    spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.gold.video_views_daily_full
    COMMENT 'Real views per video per day since launch, with titles'
    AS
    SELECT a.event_date, a.video_id, v.title, v.categories,
           COUNT(*)                        AS views,
           COUNT_IF(a.user_id IS NOT NULL) AS logged_in_views,
           COUNT_IF(a.user_id IS NULL)     AS guest_views,
           COUNT(DISTINCT a.user_id)       AS unique_logged_in_viewers
    FROM {CATALOG}.silver.video_views_all a
    LEFT JOIN {CATALOG}.silver.videos v ON v.video_id = a.video_id
    GROUP BY a.event_date, a.video_id, v.title, v.categories
    """)


def gold_revenue_monthly():
    spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.gold.revenue_monthly
    COMMENT 'Monthly revenue (live + paid only) and checkout attempts per plan'
    AS
    SELECT
      date_trunc('MONTH', created_ts)              AS month,
      plan_name, billing_cycle,
      COUNT(*)                                      AS checkout_attempts,
      COUNT_IF(NOT is_live)                         AS test_attempts,
      COUNT_IF(is_revenue)                          AS paid_payments,
      ROUND(SUM(CASE WHEN is_revenue THEN amount_usd ELSE 0 END), 2) AS revenue_usd,
      COUNT(DISTINCT CASE WHEN is_revenue THEN user_id END)          AS paying_users
    FROM {CATALOG}.silver.payments
    GROUP BY ALL
    """)


def gold_ai_studio_summary():
    spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.gold.ai_studio_summary
    COMMENT 'AI generations per month and style: volume, success rate, speed'
    AS
    SELECT
      date_trunc('MONTH', requested_ts)                       AS month,
      style,
      COUNT(*)                                                AS requested,
      COUNT_IF(outcome = 'completed')                         AS completed,
      COUNT_IF(outcome = 'failed')                            AS failed,
      COUNT_IF(outcome = 'in_progress_or_stuck')              AS stuck,
      ROUND(100.0 * COUNT_IF(outcome = 'completed') / COUNT(*), 1) AS success_pct,
      ROUND(AVG(CASE WHEN outcome = 'completed' THEN seconds_taken END) / 60, 1) AS avg_minutes,
      COUNT_IF(is_staff OR user_deleted)                      AS from_staff_or_test
    FROM {CATALOG}.silver.ai_generations
    GROUP BY ALL
    """)


def gold_users_monthly():
    spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.gold.users_monthly
    COMMENT 'New signups per month and running total (real users only: not staff, not deleted)'
    AS
    WITH real_users AS (
      SELECT * FROM {CATALOG}.silver.users
      WHERE NOT is_staff AND NOT is_deleted AND signup_date >= '{LAUNCH_DATE}'
    ),
    m AS (
      SELECT date_trunc('MONTH', signup_date) AS month,
             COUNT(*)                         AS new_users,
             COUNT_IF(status = 'Active')      AS still_active,
             COUNT_IF(email_verified)         AS email_verified
      FROM real_users
      GROUP BY 1
    )
    SELECT month, new_users, still_active, email_verified,
           SUM(new_users) OVER (ORDER BY month) AS total_users_so_far
    FROM m
    """)


def gold_logins_daily():
    spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.gold.logins_daily
    COMMENT 'Logins per day by method (google / email) and platform'
    AS
    SELECT event_date, props['method'] AS login_method, platform,
           COUNT(*) AS logins, COUNT(DISTINCT user_id) AS unique_users
    FROM {CATALOG}.silver.events
    WHERE event_type = 'user_login'
    GROUP BY ALL
    """)


step("gold.daily_overview", gold_daily_overview)
step("gold.video_daily", gold_video_daily)
step("gold.video_views_daily_full", gold_video_views_daily_full)
step("gold.revenue_monthly", gold_revenue_monthly)
step("gold.ai_studio_summary", gold_ai_studio_summary)
step("gold.users_monthly", gold_users_monthly)
step("gold.logins_daily", gold_logins_daily)

# COMMAND ----------
# 5) Summary: row count and latest date per table

summary = spark.sql(f"""
SELECT 'silver.events' AS tbl, COUNT(*) AS rows, CAST(MAX(event_date) AS STRING) AS last_date FROM {CATALOG}.silver.events
UNION ALL SELECT 'silver.video_views_all', COUNT(*), CAST(MAX(event_date) AS STRING) FROM {CATALOG}.silver.video_views_all
UNION ALL SELECT 'silver.sessions', COUNT(*), CAST(MAX(session_date) AS STRING) FROM {CATALOG}.silver.sessions
UNION ALL SELECT 'client events', COUNT(*), CAST(MAX(event_date) AS STRING) FROM {CATALOG}.silver.events WHERE topic = 'client'
UNION ALL SELECT 'gold.daily_overview', COUNT(*), CAST(MAX(event_date) AS STRING) FROM {CATALOG}.gold.daily_overview
UNION ALL SELECT 'gold.video_views_daily_full', COUNT(*), CAST(MAX(event_date) AS STRING) FROM {CATALOG}.gold.video_views_daily_full
UNION ALL SELECT 'silver.users (live)', COUNT_IF(NOT is_deleted), CAST(MAX(signup_date) AS STRING) FROM {CATALOG}.silver.users
UNION ALL SELECT 'gold.revenue_monthly (usd)', CAST(SUM(revenue_usd) AS BIGINT), CAST(MAX(month) AS STRING) FROM {CATALOG}.gold.revenue_monthly
UNION ALL SELECT 'gold.ai_studio_summary', SUM(requested), CAST(MAX(month) AS STRING) FROM {CATALOG}.gold.ai_studio_summary
UNION ALL SELECT 'gold.users_monthly', MAX(total_users_so_far), CAST(MAX(month) AS STRING) FROM {CATALOG}.gold.users_monthly
UNION ALL SELECT 'gold.logins_daily', SUM(logins), CAST(MAX(event_date) AS STRING) FROM {CATALOG}.gold.logins_daily
""")
display(summary)

if errors:
    raise Exception(f"{len(errors)} pipeline step(s) failed: {', '.join(errors)}")
print("Pipeline complete ✅")
