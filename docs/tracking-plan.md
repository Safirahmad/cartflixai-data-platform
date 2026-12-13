# CartflixAI · Tracking Plan v1

The one list of every client event. Frontend, Laravel and Databricks all follow it.
An event or field that is not in this file is **rejected** by `/api/events`.

Flow: React `tracker.ts` → `POST /api/events` → Laravel (check + enrich) → Kafka
`cartflix.client_events` → R2 → Databricks.

---

## 1. Rules

| Rule | Why |
|---|---|
| Event names: `snake_case`, `object_action` (e.g. `video_share`) | Same style everywhere |
| Every event has a new `event_id` (UUID v4) | Databricks removes duplicates |
| Never send email, phone, name, password, card numbers | Privacy |
| Text fields are cut to their max length; unknown fields are dropped | Spam / size |
| A change to an event = new `v` (version) number, old one keeps working for 90 days | Nothing breaks during a deploy |
| `user_id`, country, device, server time are **added by Laravel**, never trusted from the browser | Can't be faked |

## 2. Envelope (every event)

Sent by the browser:

| Field | Type | Example | Notes |
|---|---|---|---|
| `event_id` | uuid | `"7f1c…"` | `crypto.randomUUID()` |
| `event` | string | `"search"` | Must be in section 3 |
| `v` | int | `1` | Version of that event |
| `ts` | ISO time | `"2026-12-13T14:02:11.120Z"` | Browser clock (Laravel also stores its own) |
| `anonymous_id` | uuid | | Kept in `localStorage` (`cf_anon_id`). Also sent as header `X-Anon-Id` on every API call, so server events (`video_play`, `video_view`) carry the same id and guests can be followed across both |
| `session_id` | uuid | | Kept in `sessionStorage`; new after 30 min without activity |
| `page` | string ≤ 200 | `"/video/103"` | Path only, no query string |
| `props` | object | | Fields from section 3 |

Added by Laravel: `user_id` (from token, or null), `received_at`, `country` (from IP),
`platform` (`app` / `android_web` / `ios_web` / `desktop_web`, from header + User-Agent),
`app_version` (header `X-App-Version`), `ip` is **not** stored.

## 3. Events

### `session_start` (v1)
When: first event of a new session (tracker sends it itself).

| Prop | Type | Max | Example |
|---|---|---|---|
| `referrer_domain` | string | 100 | `"google.com"` (domain only, never the full URL) |
| `utm_source` | string | 50 | `"facebook"`, `"push"`, `"share"` |
| `utm_medium` | string | 50 | `"social"`, `"notification"` |
| `utm_campaign` | string | 50 | `"eid_offer"` |
| `landing_page` | string | 200 | `"/video/103"` |
| `is_pwa` | bool | | Opened from home-screen app |

Databricks turns these into **Came from**: `push`, `google_search`, `social`, `shared_link`,
`email`, `opened_app` (PWA, no referrer), `direct`.

### `page_view` (v1)
When: route change in the React app.

| Prop | Type | Max |
|---|---|---|
| `page_type` | enum | `home`, `video`, `category`, `search`, `watchlist`, `ai_studio`, `profile`, `pricing`, `other` |
| `title` | string | 120 |

### `search` (v1)
When: user submits a search (Enter / search button), **not** on every key press.

| Prop | Type | Max | Notes |
|---|---|---|---|
| `search_id` | uuid | | Links the later click to this search |
| `query` | string | 100 | Lower-case, trimmed. Laravel removes emails/phone numbers |
| `results_count` | int | | |

### `search_click` (v1)
When: user opens a result from the search page.

| Prop | Type | Notes |
|---|---|---|
| `search_id` | uuid | From the `search` event |
| `video_id` | int | |
| `position` | int | 1 = first result |

### Play source (no new event)
`video_play` is already sent by Laravel (`VideoPlayController`). The frontend only adds a
`source` field to the existing request `POST /api/videos/{id}/play`, and Laravel puts it in
the event's props.

| `source` value | When |
|---|---|
| `home` | Opened from the home page (row slug like `home_trending` can be sent later) |
| `related` | "Recommended" list next to a video |
| `autoplay` | Next video started by auto-play |
| `continue_watching` | Continue watching row (when the row sends it) |
| `search` | From search results |
| `category_<slug>` | Category page, e.g. `category_kids` |
| `category` | All-categories page |
| `profile` | Profile page (watchlist / history) |
| `ai_studio` | Generate / Studio page |
| `other` | Any other page |
| `direct` | Opened the video link directly (no previous page) |

The frontend takes `source` from the link (`<Link state={{source}}>`) when given,
otherwise from the page the user was on just before the video page.

Also send `play_id` (uuid, one per playback) so buffering can be linked to that play.

### `buffering` (v1)
When: the player shows the spinner for **≥ 500 ms** (`waiting`/`stalled` → `playing`).
At most 10 per play; first-load wait is sent with `initial: true`.

| Prop | Type | Notes |
|---|---|---|
| `video_id` | int | |
| `play_id` | uuid | |
| `position_sec` | int | Where in the video |
| `wait_ms` | int | Capped at 60000 |
| `initial` | bool | True = before the video started |

Databricks: **Buffering %** = buffering time ÷ watch time, per video.

### `video_share` (v1)
When: user picks a share option.

| Prop | Type | Values |
|---|---|---|
| `video_id` | int | |
| `channel` | enum | `whatsapp`, `facebook`, `x`, `telegram`, `linkedin`, `copy_link`, `native` |

Shared links carry `?utm_source=share&utm_medium=<channel>` so the friend's
`session_start` shows **Came from: Shared link**.

## 4. Server-side events (Laravel sends them, not the browser)

| Event | Where | Props |
|---|---|---|
| `video_reported` | New report endpoint | `video_id`, `reason` (`wrong_content`, `not_for_kids`, `broken`, `copyright`, `other`) |
| `video_uploaded` | Video create | `video_id`, `uploaded_by` |

## 5. Limits on `/api/events`

| Limit | Value |
|---|---|
| Events per request | ≤ 50 |
| Request size | ≤ 64 KB |
| Requests per IP | 60 / minute (guests), 120 / minute (logged in) |
| Clock check | `ts` more than 24 h off → replaced by server time |

## 6. Example request

```json
POST /api/events
{
  "events": [
    { "event_id": "1b9d…", "event": "session_start", "v": 1, "ts": "2026-12-13T14:00:01Z",
      "anonymous_id": "a7c2…", "session_id": "5e01…", "page": "/",
      "props": { "referrer_domain": "google.com", "landing_page": "/", "is_pwa": false } },
    { "event_id": "2c4f…", "event": "search", "v": 1, "ts": "2026-12-13T14:00:20Z",
      "anonymous_id": "a7c2…", "session_id": "5e01…", "page": "/search",
      "props": { "search_id": "9a11…", "query": "funny animals", "results_count": 14 } }
  ]
}
```
Answer: `202 {"accepted": 2, "rejected": 0}`.

## 7. Dashboard boxes this unlocks

| Box | Events |
|---|---|
| Sessions, Sessions per user, Sessions table, duration | all events + `session_start` (sessions made in Databricks: 30 min gap = new session) |
| Came from | `session_start` |
| Searches (User 360), Searched in timeline | `search`, `search_click` |
| "Played … from Recommended for you" | `video_play.source` |
| Needs attention: Buffering % | `buffering` |
| Shares | `video_share` |
| Needs attention: reports | `video_reported` |
| Uploads by admin | `video_uploaded` + `videos.uploaded_by` |
