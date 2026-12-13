# Databricks notebook source
# CartflixAI · Recommendations (Stage R1)
# "What should this user watch next?"  ->  table cartflixai.gold.user_recommendations
#
# Method (hybrid, small-data friendly):
#   1. Interest score per user x video  (view, watched-to-the-end, like, watchlist)
#   2. Co-watch similarity between videos (people who watched A also watched B)
#   3. Category similarity between videos (same category = similar)
#   4. Score unseen videos = sum(interest in watched video x similarity), + small popularity boost
#   5. New / cold users get "popular right now"
#   6. Offline check: hide each user's last video, see if it comes back in the top 5 (hit rate @5),
#      compared with "just show the most popular" baseline.
#
# Runs in the job "cartflix_daily" after bronze_silver_gold, before analytics_snapshot.

# COMMAND ----------
try:
    spark  # noqa: F821
except NameError:
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()

C = globals().get("C_OVERRIDE", "cartflixai.")
TOP_N = 10
W_CF, W_CONTENT, W_POP = 0.7, 0.3, 0.05      # mix of co-watch, category, popularity
HALF_LIFE_DAYS = 30                          # old views count less
LOCAL_TEST = C == ""


def has_table(name):
    try:
        return spark.catalog.tableExists(name)
    except Exception:
        return False


WATCHLIST_TBL = f"{C}bronze.mysql_watchlists"
LIKES_TBL = f"{C}bronze.mysql_video_likes"

# COMMAND ----------
# 1) Interactions: how much each (real) user likes each video

spark.sql(f"""CREATE OR REPLACE TEMP VIEW live_videos AS
  SELECT video_id, title, COALESCE(categories, 'Uncategorized') AS categories,
         COALESCE(NULLIF(TRIM(split(categories, ',')[0]), ''), 'Uncategorized') AS category
  FROM {C}silver.videos WHERE NOT is_deleted""")

spark.sql(f"""CREATE OR REPLACE TEMP VIEW real_users AS
  SELECT user_id FROM {C}silver.users WHERE NOT is_staff AND NOT is_deleted""")

signals = [f"""
  SELECT v.user_id, v.video_id, v.event_date AS d, 1.0 AS w, 'view' AS kind
  FROM {C}silver.video_views_all v WHERE v.user_id IS NOT NULL""", f"""
  SELECT user_id, video_id, event_date, 2.0, 'completed'
  FROM (SELECT user_id, video_id, event_date, MAX(CAST(props['percent'] AS DOUBLE)) AS pct
        FROM {C}silver.events WHERE event_type = 'watch_progress' AND user_id IS NOT NULL
        GROUP BY user_id, video_id, event_date)
  WHERE pct >= 90"""]
if has_table(LIKES_TBL):
    signals.append(f"""
  SELECT user_id, video_id, to_date(try_cast(created_at AS TIMESTAMP)), 3.0, 'like'
  FROM {LIKES_TBL}
  WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM {LIKES_TBL}) AND deleted_at IS NULL""")
if has_table(WATCHLIST_TBL):
    signals.append(f"""
  SELECT user_id, video_id, to_date(try_cast(created_at AS TIMESTAMP)), 2.0, 'watchlist'
  FROM {WATCHLIST_TBL}
  WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM {WATCHLIST_TBL})""")

spark.sql(f"""CREATE OR REPLACE TEMP VIEW raw_signals AS
  SELECT s.user_id, s.video_id, s.d, s.w, s.kind
  FROM ({' UNION ALL '.join(signals)}) s
  JOIN real_users u ON u.user_id = s.user_id
  JOIN live_videos x ON x.video_id = s.video_id""")


def build_interest(view_name, src):
    # time decay: a view 30 days ago counts half; log() so 50 replays don't drown everything
    spark.sql(f"""CREATE OR REPLACE TEMP VIEW {view_name} AS
      SELECT user_id, video_id,
             LN(1 + SUM(w * POW(0.5, GREATEST(datediff(current_date(), COALESCE(d, current_date())), 0) / {HALF_LIFE_DAYS}))) AS strength,
             MAX(d) AS last_day
      FROM {src} GROUP BY user_id, video_id""")


build_interest("interest", "raw_signals")

# COMMAND ----------
# 2) + 3) Video-to-video similarity


def build_similarity(interest_view, out_view):
    # co-watch cosine: sum(a*b) / (|A| * |B|) over users who touched both
    spark.sql(f"""CREATE OR REPLACE TEMP VIEW {out_view}_cf AS
      WITH n AS (SELECT video_id, SQRT(SUM(strength * strength)) AS norm FROM {interest_view} GROUP BY video_id)
      SELECT a.video_id AS v1, b.video_id AS v2,
             SUM(a.strength * b.strength) / (MAX(na.norm) * MAX(nb.norm)) AS sim,
             COUNT(*) AS common_users
      FROM {interest_view} a JOIN {interest_view} b
        ON a.user_id = b.user_id AND a.video_id <> b.video_id
      JOIN n na ON na.video_id = a.video_id JOIN n nb ON nb.video_id = b.video_id
      GROUP BY a.video_id, b.video_id""")
    # category Jaccard: shared categories / all categories of the two videos
    spark.sql(f"""CREATE OR REPLACE TEMP VIEW {out_view}_content AS
      WITH c AS (SELECT video_id, array_distinct(transform(split(categories, ','), t -> TRIM(t))) AS cats FROM live_videos)
      SELECT a.video_id AS v1, b.video_id AS v2,
             size(array_intersect(a.cats, b.cats)) / size(array_union(a.cats, b.cats)) AS sim
      FROM c a CROSS JOIN c b
      WHERE a.video_id <> b.video_id AND size(array_intersect(a.cats, b.cats)) > 0""")
    spark.sql(f"""CREATE OR REPLACE TEMP VIEW {out_view} AS
      SELECT COALESCE(cf.v1, ct.v1) AS v1, COALESCE(cf.v2, ct.v2) AS v2,
             {W_CF} * COALESCE(cf.sim, 0) + {W_CONTENT} * COALESCE(ct.sim, 0) AS sim,
             COALESCE(cf.common_users, 0) AS common_users
      FROM {out_view}_cf cf FULL OUTER JOIN {out_view}_content ct ON cf.v1 = ct.v1 AND cf.v2 = ct.v2""")


build_similarity("interest", "sim")

# COMMAND ----------
# 4) Score unseen videos per user (+ popularity, + cold start)


def build_recs(interest_view, sim_view, out_view, k):
    spark.sql(f"""CREATE OR REPLACE TEMP VIEW {out_view}_pop AS
      SELECT video_id, SUM(strength) AS pop,
             SUM(strength) / MAX(SUM(strength)) OVER () AS pop_norm
      FROM {interest_view} GROUP BY video_id""")
    spark.sql(f"""CREATE OR REPLACE TEMP VIEW {out_view} AS
      WITH seen AS (SELECT user_id, video_id FROM {interest_view}),
      cand AS (
        SELECT i.user_id, s.v2 AS video_id,
               SUM(i.strength * s.sim) AS score,
               MAX_BY(i.video_id, i.strength * s.sim) AS because_id
        FROM {interest_view} i JOIN {sim_view} s ON s.v1 = i.video_id
        GROUP BY i.user_id, s.v2),
      scored AS (
        SELECT c.user_id, c.video_id, c.because_id,
               c.score + {W_POP} * COALESCE(p.pop_norm, 0) AS score, 'similar' AS source
        FROM cand c LEFT ANTI JOIN seen ON seen.user_id = c.user_id AND seen.video_id = c.video_id
        LEFT JOIN {out_view}_pop p ON p.video_id = c.video_id),
      -- everyone (also new users) gets popular videos as a backup, ranked below similar ones
      fallback AS (
        SELECT u.user_id, p.video_id, CAST(NULL AS BIGINT) AS because_id,
               {W_POP} * p.pop_norm AS score, 'popular' AS source
        FROM real_users u CROSS JOIN {out_view}_pop p
        LEFT ANTI JOIN seen ON seen.user_id = u.user_id AND seen.video_id = p.video_id),
      allc AS (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY user_id, video_id ORDER BY score DESC) AS dup
        FROM (SELECT * FROM scored UNION ALL SELECT * FROM fallback))
      SELECT * FROM (
        SELECT user_id, video_id, because_id, score, source,
               ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY score DESC, video_id) AS rank
        FROM allc WHERE dup = 1)
      WHERE rank <= {k}""")


build_recs("interest", "sim", "recs", TOP_N)

# COMMAND ----------
# 5) Offline check: hide each user's last video and see if we recommend it back (hit rate @5)

spark.sql("""CREATE OR REPLACE TEMP VIEW holdout AS
  SELECT user_id, video_id FROM (
    SELECT user_id, video_id, ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY last_day DESC, strength DESC) AS rn,
           COUNT(*) OVER (PARTITION BY user_id) AS n
    FROM interest)
  WHERE rn = 1 AND n >= 2""")
spark.sql("""CREATE OR REPLACE TEMP VIEW train_interest AS
  SELECT i.* FROM interest i LEFT ANTI JOIN holdout h ON h.user_id = i.user_id AND h.video_id = i.video_id""")
build_similarity("train_interest", "tsim")
build_recs("train_interest", "tsim", "trecs", 5)

ev = spark.sql("""
  WITH pop AS (SELECT video_id, ROW_NUMBER() OVER (ORDER BY SUM(strength) DESC) AS r FROM train_interest GROUP BY video_id),
  pop_recs AS (  -- baseline: the 5 most popular videos the user has not seen
    SELECT user_id, video_id FROM (
      SELECT u.user_id, p.video_id, ROW_NUMBER() OVER (PARTITION BY u.user_id ORDER BY p.r) AS k
      FROM (SELECT DISTINCT user_id FROM holdout) u CROSS JOIN pop p
      LEFT ANTI JOIN train_interest t ON t.user_id = u.user_id AND t.video_id = p.video_id)
    WHERE k <= 5)
  SELECT COUNT(*) AS users_tested,
         ROUND(100.0 * COUNT_IF(EXISTS (SELECT 1 FROM trecs r WHERE r.user_id = h.user_id AND r.video_id = h.video_id)) / COUNT(*), 1) AS model_hit_rate_at5,
         ROUND(100.0 * COUNT_IF(EXISTS (SELECT 1 FROM pop_recs r WHERE r.user_id = h.user_id AND r.video_id = h.video_id)) / COUNT(*), 1) AS popular_hit_rate_at5
  FROM holdout h""").collect()[0]
print(f"Offline check on {ev['users_tested']} users · hit rate @5: model {ev['model_hit_rate_at5']}% vs popular {ev['popular_hit_rate_at5']}%")

# COMMAND ----------
# 6) Save

spark.sql(f"""
CREATE OR REPLACE TABLE {C}gold.user_recommendations
COMMENT 'Top {TOP_N} videos per real user (co-watch + category + popularity). Rebuilt daily.'
AS
SELECT r.user_id, r.rank, r.video_id, x.title, x.category,
       ROUND(r.score, 4) AS score,
       CAST(LEAST(99, GREATEST(50, ROUND(50 + 49 * r.score / MAX(r.score) OVER (PARTITION BY r.user_id), 0))) AS INT) AS match_pct,
       CASE WHEN r.source = 'similar' AND b.title IS NOT NULL THEN CONCAT('Because you watched ', b.title)
            ELSE CONCAT('Popular in ', x.category) END AS reason,
       r.source, current_timestamp() AS built_at
FROM recs r JOIN live_videos x ON x.video_id = r.video_id
LEFT JOIN live_videos b ON b.video_id = r.because_id
""")

# keep history of the metric instead of overwriting it
spark.sql(f"""CREATE TABLE IF NOT EXISTS {C}gold.recommendation_metrics
  (run_date DATE, users_tested BIGINT, model_hit_rate_at5 DOUBLE, popular_hit_rate_at5 DOUBLE)
  {"USING parquet" if LOCAL_TEST else ""}""")
if not LOCAL_TEST:   # Delta on Databricks: one row per day, re-runs replace it
    spark.sql(f"DELETE FROM {C}gold.recommendation_metrics WHERE run_date = current_date()")
spark.sql(f"""INSERT INTO {C}gold.recommendation_metrics
  SELECT current_date(), {ev['users_tested']}, {ev['model_hit_rate_at5'] or 0.0}, {ev['popular_hit_rate_at5'] or 0.0}""")

summary = spark.sql(f"""SELECT COUNT(DISTINCT user_id) AS users, COUNT(*) AS rows,
                               COUNT_IF(source = 'similar') AS similar_rows, COUNT_IF(source = 'popular') AS popular_rows
                        FROM {C}gold.user_recommendations""").collect()[0]
print(f"Saved gold.user_recommendations · {summary['users']} users · {summary['rows']} rows "
      f"({summary['similar_rows']} similar, {summary['popular_rows']} popular) ✅")
