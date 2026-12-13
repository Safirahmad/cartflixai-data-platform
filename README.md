# CartflixAI Data Platform

End-to-end data platform behind **[CartflixAI](https://cartflixai.com)**, a cartoon streaming app with AI video generation.
It collects every product event, lands it in a lakehouse, models it into Bronze / Silver / Gold tables, trains a
recommender every night, and pushes a signed analytics snapshot back into the app's admin panel.

Built and run in production by one engineer on a single VPS plus Databricks Free Edition. Total cost is close to zero.

![Stack](https://img.shields.io/badge/Kafka-4.1_KRaft-231F20?logo=apachekafka)
![Stack](https://img.shields.io/badge/Databricks-Unity_Catalog-FF3621?logo=databricks)
![Stack](https://img.shields.io/badge/PySpark-SQL-E25A1C?logo=apachespark)
![Stack](https://img.shields.io/badge/Cloudflare-R2-F38020?logo=cloudflare)
![Stack](https://img.shields.io/badge/Laravel-PHP-FF2D20?logo=laravel)
![Stack](https://img.shields.io/badge/React-TypeScript-61DAFB?logo=react)

---

## Architecture

```mermaid
flowchart LR
  subgraph App["CartflixAI app (VPS)"]
    B["React web / Android app<br/>tracker.ts"] -->|"POST /api/events<br/>batched, keepalive"| L["Laravel API<br/>validate + enrich"]
    L -->|"model observers<br/>(views, likes, signups, AI jobs, payments)"| P["EventPublisher<br/>rdkafka, flush after response"]
    M[("MySQL")]
  end

  P -->|"5 topics<br/>localhost only"| K[["Kafka 4.1<br/>KRaft, 1 broker"]]
  K --> W["R2 writer<br/>gzip JSONL, at-least-once"]
  M -->|"nightly, column-level grants"| X["MySQL exporter"]
  W --> R[("Cloudflare R2<br/>raw/topic/dt/hour")]
  X --> R

  subgraph DBX["Databricks (Unity Catalog: cartflixai)"]
    R -->|"Auto Loader"| BR["Bronze"]
    BR --> SI["Silver<br/>dedup, typed, staff removed,<br/>sessions, user labels"]
    SI --> GO["Gold<br/>daily KPIs, video stats,<br/>revenue, AI studio"]
    SI --> RE["Recommender<br/>co-watch + category + popularity"]
    GO --> SN["Analytics snapshot<br/>JSON contract v1"]
    RE --> SN
  end

  SN -->|"HMAC-SHA256 signed POST<br/>(reverse ETL)"| L
  L --> D["Admin analytics dashboard<br/>6 tabs incl. User 360"]
```

One Databricks job runs every night at 02:30 UTC:

```
bronze_silver_gold  →  recommendations  →  analytics_snapshot
```

---

## What each part does

| Layer | Folder | What it does | Key decisions |
|---|---|---|---|
| **Event tracking** | `frontend-react/src/services/tracker.ts`, `backend-laravel/.../EventIngestController.php` | Browser events (page views, searches, search clicks, shares, buffering, play source). Batched in the browser, sent with `fetch keepalive`. | Strict allowlist ([tracking plan](docs/tracking-plan.md)). `user_id`, country and platform are added **server-side** and never trusted from the browser. Emails and phone numbers are removed from search text. |
| **Server events** | `backend-laravel/app/Observers`, `EventPublisher.php` | Eloquent observers turn real DB changes (view, like, watchlist, comment, signup, subscription, AI generation) into events. | Events are flushed to Kafka **after** the HTTP response, so users never wait for Kafka. Kafka down means a local fallback file, and the app keeps working. |
| **Streaming** | `ingestion/kafka` | Kafka 4.1 in KRaft mode (no ZooKeeper), 5 topics × 3 partitions. | Bound to `127.0.0.1` only. Auto topic creation off. Partition key = user / anonymous id, which keeps per-user order. |
| **Landing** | `ingestion/r2-writer` | Consumes all topics and writes gzip JSON-lines to R2, partitioned by `dt` / `hour`. | Manual offset commit **after** a successful upload gives at-least-once delivery. Duplicates are removed in Silver by `event_id`. |
| **Batch snapshot** | `ingestion/mysql-exporter` | Nightly snapshot of 17 MySQL tables to R2. | The DB user has **column-level** `GRANT`s, so no email, phone or password column is readable. |
| **Bronze** | `databricks/01_daily_pipeline.py` | Auto Loader (`availableNow`) for events; full daily snapshot for MySQL tables. | Incremental with checkpoints, so each file is read once. |
| **Silver** | same | Dedup, type casting, test events removed, staff users removed, sessionization (30-minute gap), user labels `"Name (U-id)"`. | Business rules live in one place, and every downstream table inherits them. |
| **Gold** | same | Daily overview by segment, per-video daily stats, revenue (live + paid only), AI studio success / speed, logins. | Sandbox payments never count as revenue. |
| **Recommender** | `databricks/02_recommendations.py` | Hybrid item-to-item recommender, top 10 per user, with a human-readable reason ("Because you watched …"). | Offline evaluation every night: hide each user's last video and measure **hit rate @5 against a popularity baseline**. Results are stored in `gold.recommendation_metrics`. |
| **Reverse ETL** | `databricks/03_analytics_snapshot.py`, `AnalyticsIngestController.php` | Builds one JSON document (all tabs × 7/30/90 days, about 90 KB) and POSTs it to Laravel. | HMAC-SHA256 over `timestamp.body`, a 5-minute clock-skew window, replay protection, and the last 7 snapshots kept. The secret lives in a Databricks secret scope. The dashboard reads one cached row, so the admin page makes **zero** live warehouse queries. |
| **Dashboard** | `frontend-react/src/components/analytics` | Overview, Users, User 360, Content, Revenue, AI Studio. | Built against a versioned [JSON contract](docs/analytics-json-contract.md). Metrics not tracked yet show "Coming soon" instead of fake zeros. |

---

## Recommender in one paragraph

Each user–video pair gets an interest score: view = 1, watched to the end = 2, like = 3, watchlist = 2.
The score uses `log(1+x)` and a 30-day half-life, so heavy replays and old activity don't dominate.
Video similarity is **70% co-watch cosine** (people who watched A also watched B) plus **30% category Jaccard**.
Each unseen video is scored as Σ(interest in a watched video × similarity), plus a small popularity prior.
Cold-start users fall back to "popular now". Each recommendation stores the video that caused it, so the UI can explain the pick.
| Evaluation (hit rate @5, leave-last-out) | Model | Popularity baseline |
|---|---|---|
| Production, first run (13 Dec 2026, 6 testable users) | **66.7%** | 50.0% |
| Synthetic data with clear taste groups (56 users) | **67.9%** | 19.6% |

The production sample is still small, so the numbers will move as traffic grows. The metric is recomputed every night and stored in `gold.recommendation_metrics`, so the trend is tracked over time.

---

## Data model (Unity Catalog `cartflixai`)

| Schema | Tables |
|---|---|
| `bronze` | `video_events`, `engagement_events`, `user_events`, `ai_events`, `client_events`, `mysql_*` (17 snapshots) |
| `silver` | `events`, `users`, `user_labels` (view), `staff_users` (view), `sessions`, `videos`, `video_views_all`, `payments`, `subscriptions`, `ai_generations` |
| `gold` | `daily_overview`, `video_daily`, `video_views_daily_full`, `revenue_monthly`, `ai_studio_summary`, `users_monthly`, `logins_daily`, `user_recommendations`, `recommendation_metrics` |

`silver.video_views_all` stitches **MySQL history before the Kafka cut-over** to **Kafka events after it**, so charts go back to launch day without double counting.

---

## Security and privacy

- No secrets in this repo. Every credential comes from `.env` (git-ignored) or a Databricks secret scope; see the `.env.example` files.
- Kafka is not exposed to the internet. The R2 token used by Databricks is **read-only**.
- PII minimisation: the exporter cannot read email, phone or password columns. The tracker never sends them. IP addresses are not stored.
- The snapshot endpoint has no login; it is authenticated by signature and rate limited. User names appear only in the super-admin User 360 tab.

---

## Repository layout

```
ingestion/
  kafka/            docker-compose (Kafka + R2 writer), topic script
  r2-writer/        Kafka → R2 consumer
  mysql-exporter/   nightly MySQL → R2 snapshot
databricks/
  01_daily_pipeline.py       Bronze → Silver → Gold
  02_recommendations.py      recommender + offline evaluation
  03_analytics_snapshot.py   JSON snapshot + signed POST
  job_cartflix_daily.json    job definition (3 tasks)
backend-laravel/    excerpt: event publishing, ingest endpoints, snapshot storage
frontend-react/     excerpt: tracker + admin analytics dashboard
docs/               tracking plan, JSON contract, sample snapshot
```

`backend-laravel` and `frontend-react` are **excerpts** of the private application: only the parts that belong to the data platform.

---

## Run it yourself (short version)

```bash
# 1. Kafka + R2 writer
cd ingestion/kafka && cp .env.example .env    # fill in R2 + KAFKA_CLUSTER_ID
docker compose up -d && ./create-topics.sh

# 2. Nightly MySQL snapshot (cron)
cd ../mysql-exporter && cp .env.example .env
docker compose run --rm exporter

# 3. Databricks: import the 3 notebooks, create an external location for the R2 bucket,
#    create secret scope "cartflix" with key "analytics_ingest_secret",
#    then create the job from databricks/job_cartflix_daily.json
```

---

## Roadmap

- [x] Event tracking, Kafka, R2 landing, Bronze / Silver / Gold
- [x] Signed reverse-ETL snapshot and admin dashboard
- [x] Sessions, search analytics, play source, buffering
- [x] Hybrid recommender with nightly offline evaluation
- [ ] "Recommended for you" row and "Up next" on the video page (serve recommendations in the app)
- [ ] Dashboard filters by country / plan / device
- [ ] GPU cost per AI generation

---

**Author:** Safir Ahmad · Data Engineer · [LinkedIn](https://www.linkedin.com/in/ahmadsafir) · [GitHub](https://github.com/Safirahmad)
