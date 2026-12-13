/**
 * CartflixAI browser tracker (TRACKING_PLAN.md v1)
 *
 *   track("video_share", { video_id: 103, channel: "whatsapp" })
 *
 * - anonymous_id: kept forever in localStorage (one per browser)
 * - session_id:   new after 30 min without activity (shared by all tabs)
 * - Events are queued and sent together every 5 s, at 20 events,
 *   and when the tab is hidden/closed (fetch keepalive).
 * - Never throws: tracking must never break the site.
 */

type Props = Record<string, string | number | boolean | null | undefined>;

interface QueuedEvent {
  event_id: string;
  event: string;
  v: number;
  ts: string;
  anonymous_id: string;
  session_id: string;
  page: string;
  props: Props;
}

const ENDPOINT = `${(import.meta as any).env?.VITE_API_BASE_URL || ""}/api/events`;
const ANON_KEY = "cf_anon_id";
const SESSION_KEY = "cf_session";
const SESSION_TIMEOUT_MS = 30 * 60 * 1000;
const FLUSH_EVERY_MS = 5000;
const FLUSH_AT = 20;
const MAX_BATCH = 50;

let queue: QueuedEvent[] = [];
let timer: ReturnType<typeof setTimeout> | null = null;
let started = false;

export function newId(): string {
  try {
    if (typeof crypto !== "undefined" && "randomUUID" in crypto) return crypto.randomUUID();
  } catch { /* old browser */ }
  return "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (c) => {
    const r = (Math.random() * 16) | 0;
    return (c === "x" ? r : (r & 0x3) | 0x8).toString(16);
  });
}

function store(): Storage | null {
  try { return window.localStorage; } catch { return null; }
}

export function getAnonId(): string {
  const s = store();
  let id = s?.getItem(ANON_KEY) || "";
  if (!/^[0-9a-f-]{36}$/i.test(id)) {
    id = newId();
    s?.setItem(ANON_KEY, id);
  }
  return id;
}

/** Returns the current session id; starts a new session (and sends session_start) if needed. */
function getSessionId(): string {
  const s = store();
  const now = Date.now();
  let sess: { id: string; last: number } | null = null;
  try { sess = JSON.parse(s?.getItem(SESSION_KEY) || "null"); } catch { sess = null; }

  if (!sess || !sess.id || now - sess.last > SESSION_TIMEOUT_MS) {
    sess = { id: newId(), last: now };
    s?.setItem(SESSION_KEY, JSON.stringify(sess));
    enqueue("session_start", sessionStartProps(), sess.id);
  } else {
    sess.last = now;
    s?.setItem(SESSION_KEY, JSON.stringify(sess));
  }
  return sess.id;
}

function sessionStartProps(): Props {
  const p: Props = { landing_page: location.pathname };
  try {
    if (document.referrer) {
      const host = new URL(document.referrer).hostname.replace(/^www\./, "");
      if (host && host !== location.hostname.replace(/^www\./, "")) p.referrer_domain = host;
    }
  } catch { /* bad referrer */ }
  const q = new URLSearchParams(location.search);
  for (const k of ["utm_source", "utm_medium", "utm_campaign"]) {
    const v = q.get(k);
    if (v) p[k] = v.slice(0, 50);
  }
  try {
    p.is_pwa = window.matchMedia("(display-mode: standalone)").matches || (navigator as any).standalone === true;
  } catch { p.is_pwa = false; }
  return p;
}

function enqueue(event: string, props: Props, sessionId: string) {
  const clean: Props = {};
  for (const [k, v] of Object.entries(props)) if (v !== undefined && v !== null) clean[k] = v;
  queue.push({
    event_id: newId(),
    event,
    v: 1,
    ts: new Date().toISOString(),
    anonymous_id: getAnonId(),
    session_id: sessionId,
    page: location.pathname,
    props: clean,
  });
}

/** Send one event (see TRACKING_PLAN.md for names and props). */
export function track(event: string, props: Props = {}): void {
  try {
    start();
    const sid = getSessionId();
    enqueue(event, props, sid);
    if (queue.length >= FLUSH_AT) flush();
    else if (!timer) timer = setTimeout(flush, FLUSH_EVERY_MS);
  } catch { /* never break the page */ }
}

/** Send everything waiting. keepalive = also works while the tab is closing. */
export function flush(): void {
  if (timer) { clearTimeout(timer); timer = null; }
  while (queue.length) {
    const batch = queue.splice(0, MAX_BATCH);
    const headers: Record<string, string> = { "Content-Type": "application/json", Accept: "application/json" };
    try {
      const token = localStorage.getItem("aivision_token");
      if (token) headers.Authorization = `Bearer ${token}`;
    } catch { /* no storage */ }
    try {
      fetch(ENDPOINT, {
        method: "POST",
        headers,
        body: JSON.stringify({ events: batch }),
        keepalive: true,
        credentials: "omit",
      }).catch(() => { /* offline: drop quietly */ });
    } catch { /* fetch missing */ }
  }
}

function start() {
  if (started) return;
  started = true;
  document.addEventListener("visibilitychange", () => {
    if (document.visibilityState === "hidden") flush();
  });
  window.addEventListener("pagehide", flush);
}

// ---------- helpers used by pages ----------

const PAGE_TYPES: [RegExp, string][] = [
  [/^\/$/, "home"],
  [/^\/(video|watch)\//, "video"],
  [/^\/(category|categories)\b/, "category"],
  [/^\/search\b/, "search"],
  [/^\/(watchlist|my-list|playlists?)\b/, "watchlist"],
  [/^\/(ai|ai-studio|create)\b/, "ai_studio"],
  [/^\/(profile|account|settings)\b/, "profile"],
  [/^\/(pricing|plans|subscribe)\b/, "pricing"],
];

/** Call on every route change, right away (remembers the previous page for play source). */
export function notePath(pathname: string) {
  if (pathname.startsWith("/admin")) return;
  try {
    const cur = sessionStorage.getItem("cf_cur_path");
    if (cur !== pathname) {
      if (cur) sessionStorage.setItem("cf_prev_path", cur);
      sessionStorage.setItem("cf_cur_path", pathname);
    }
  } catch { /* no storage */ }
}

/**
 * Where did this play come from? Uses an explicit source (Link state) if given,
 * otherwise the page the user was on before the video page.
 */
export function getPlaySource(explicit?: string | null): string {
  if (explicit && /^[a-z0-9_]{1,40}$/.test(explicit)) return explicit;
  let prev = "";
  try { prev = sessionStorage.getItem("cf_prev_path") || ""; } catch { /* */ }
  if (!prev) return "direct";
  if (prev === "/") return "home";
  const cat = prev.match(/^\/category\/([a-z0-9-]+)/i);
  if (cat) return ("category_" + cat[1].toLowerCase().replace(/-/g, "_")).slice(0, 40);
  if (prev.startsWith("/categories")) return "category";
  if (prev.startsWith("/search")) return "search";
  if (prev.startsWith("/video/")) return "related";
  if (prev.startsWith("/profile")) return "profile";
  if (prev.startsWith("/generate") || prev.startsWith("/studio")) return "ai_studio";
  return "other";
}

export function trackPageView(pathname: string, title?: string) {
  if (pathname.startsWith("/admin")) return; // admin panel is not product usage
  const page_type = PAGE_TYPES.find(([re]) => re.test(pathname))?.[1] ?? "other";
  track("page_view", { page_type, title: (title ?? document.title).slice(0, 120) });
}

/** Call when the user submits a search. Returns the search_id for search_click. */
export function trackSearch(query: string, resultsCount: number): string {
  const search_id = newId();
  try { sessionStorage.setItem("cf_last_search", JSON.stringify({ search_id, query })); } catch { /* */ }
  track("search", { search_id, query: query.trim().slice(0, 100), results_count: resultsCount });
  return search_id;
}

/** Call when a search result is opened (position 1 = first result). */
export function trackSearchClick(videoId: number, position: number) {
  let last: { search_id?: string; query?: string } = {};
  try { last = JSON.parse(sessionStorage.getItem("cf_last_search") || "{}"); } catch { /* */ }
  if (!last.search_id) return;
  track("search_click", { search_id: last.search_id, video_id: videoId, position });
}

const SHARE_CHANNELS: Record<string, string> = {
  twitter: "x", x: "x", facebook: "facebook", whatsapp: "whatsapp", telegram: "telegram",
  linkedin: "linkedin", copy: "copy_link", copy_link: "copy_link", native: "native",
};

/** Adds ?utm_source=share&utm_medium=<channel> so the friend's visit shows "Came from: Shared link". */
export function shareUrl(url: string, platform?: string): string {
  const channel = SHARE_CHANNELS[platform || "native"] || "native";
  try {
    const u = new URL(url);
    u.searchParams.set("utm_source", "share");
    u.searchParams.set("utm_medium", channel);
    return u.toString();
  } catch { return url; }
}

export function trackShare(videoId: number, platform?: string) {
  const channel = SHARE_CHANNELS[platform || "native"] || "native";
  track("video_share", { video_id: videoId, channel });
}

/**
 * Buffering: call attachBufferingTracker(player, videoId, playId) once per player.
 * Sends a `buffering` event when the spinner shows for ≥ 500 ms (max 10 per play).
 */
export function attachBufferingTracker(
  player: { on: (ev: string | string[], fn: () => void) => void; currentTime: () => number | undefined },
  videoId: number,
  playId: string,
) {
  let waitingSince: number | null = null;
  let hasPlayed = false;
  let sent = 0;
  player.on("waiting", () => { if (waitingSince === null) waitingSince = Date.now(); });
  const done = (isPlaying: boolean) => {
    if (waitingSince !== null) {
      const wait = Date.now() - waitingSince;
      waitingSince = null;
      if (wait >= 500 && sent < 10) {
        sent++;
        track("buffering", {
          video_id: videoId, play_id: playId, wait_ms: Math.min(wait, 60000),
          position_sec: Math.floor(player.currentTime() || 0), initial: !hasPlayed,
        });
      }
    }
    if (isPlaying) hasPlayed = true;
  };
  player.on("playing", () => done(true));
  player.on("canplay", () => done(false));
}
