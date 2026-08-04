#!/usr/bin/env python3
"""Browser history manager - full mirror of the Chrome history database"""

import os, shutil, sqlite3, tempfile, json, datetime, threading
import urllib.request, urllib.error
from http.server import ThreadingHTTPServer, SimpleHTTPRequestHandler
from urllib.parse import urlparse, parse_qs

HOST = "127.0.0.1"
DEFAULT_PORT = int(os.environ.get("PORT", "8022"))
CHROME_EPOCH_OFFSET = 11644473600 * 1_000_000
CHROME_HISTORY_PATH = os.path.expanduser(
    "~/Library/Application Support/Google/Chrome/Default/History"
)
ICLOUD = os.path.expanduser(
    "~/Library/Mobile Documents/com~apple~CloudDocs/database/browser-manager"
)
DB_PATH = os.environ.get("BROWSER_DB_PATH", os.path.join(ICLOUD, "history.db"))
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
_sync_lock = threading.Lock()

LLM_API_KEY  = os.environ.get("LLM_API_KEY", "")
LLM_BASE_URL = os.environ.get("LLM_BASE_URL", "https://api.openai.com/v1/chat/completions")
LLM_MODEL    = os.environ.get("LLM_MODEL",    "gpt-4o-mini")

TRANSITION_CORE = {
    0: "链接", 1: "地址栏", 2: "书签", 3: "自动子框架", 4: "手动子框架",
    5: "自动生成", 6: "自动顶级", 7: "表单提交", 8: "刷新", 9: "关键词", 10: "关键词生成",
}

def chrome_ms(t):
    """Chrome microsecond timestamp → Unix milliseconds"""
    return (t - CHROME_EPOCH_OFFSET) // 1000 if t else 0

def get_con():
    con = sqlite3.connect(DB_PATH)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    return con

# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------

def init_db():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    con = get_con()
    con.executescript("""
        -- Core visit records (merges Chrome's urls + visits)
        CREATE TABLE IF NOT EXISTS visits (
            id                              INTEGER PRIMARY KEY AUTOINCREMENT,
            chrome_visit_id                 INTEGER NOT NULL UNIQUE,
            -- from urls
            url                             TEXT    NOT NULL,
            title                           TEXT    NOT NULL DEFAULT '',
            domain                          TEXT    NOT NULL DEFAULT '',
            visit_count                     INTEGER NOT NULL DEFAULT 0,
            typed_count                     INTEGER NOT NULL DEFAULT 0,
            last_visit_time_ms              INTEGER NOT NULL DEFAULT 0,
            hidden                          INTEGER NOT NULL DEFAULT 0,
            -- from visits
            visit_time_ms                   INTEGER NOT NULL,
            visit_duration_us               INTEGER NOT NULL DEFAULT 0,
            transition                      INTEGER NOT NULL DEFAULT 0,
            from_visit                      INTEGER NOT NULL DEFAULT 0,
            external_referrer_url           TEXT    NOT NULL DEFAULT '',
            incremented_omnibox_typed_score INTEGER NOT NULL DEFAULT 0,
            opener_visit                    INTEGER NOT NULL DEFAULT 0,
            originator_cache_guid           TEXT    NOT NULL DEFAULT '',
            originator_visit_id             INTEGER NOT NULL DEFAULT 0,
            originator_from_visit           INTEGER NOT NULL DEFAULT 0,
            originator_opener_visit         INTEGER NOT NULL DEFAULT 0,
            is_known_to_sync                INTEGER NOT NULL DEFAULT 0,
            consider_for_ntp_most_visited   INTEGER NOT NULL DEFAULT 0,
            visited_link_id                 INTEGER NOT NULL DEFAULT 0,
            app_id                          TEXT    NOT NULL DEFAULT '',
            segment_id                      INTEGER NOT NULL DEFAULT 0
        );
        CREATE INDEX IF NOT EXISTS idx_visit_time ON visits (visit_time_ms DESC);
        CREATE INDEX IF NOT EXISTS idx_domain     ON visits (domain);

        -- Search terms
        CREATE TABLE IF NOT EXISTS keyword_search_terms (
            keyword_id      INTEGER NOT NULL,
            url_id          INTEGER NOT NULL,
            term            TEXT    NOT NULL,
            normalized_term TEXT    NOT NULL,
            PRIMARY KEY (keyword_id, url_id)
        );

        -- Visit context (tab/task/foreground duration, etc.)
        CREATE TABLE IF NOT EXISTS context_annotations (
            chrome_visit_id           INTEGER PRIMARY KEY,
            context_annotation_flags  INTEGER NOT NULL DEFAULT 0,
            duration_since_last_visit INTEGER,
            page_end_reason           INTEGER,
            total_foreground_duration INTEGER,
            browser_type              INTEGER NOT NULL DEFAULT 0,
            window_id                 INTEGER NOT NULL DEFAULT -1,
            tab_id                    INTEGER NOT NULL DEFAULT -1,
            task_id                   INTEGER NOT NULL DEFAULT -1,
            root_task_id              INTEGER NOT NULL DEFAULT -1,
            parent_task_id            INTEGER NOT NULL DEFAULT -1,
            response_code             INTEGER NOT NULL DEFAULT 0
        );

        -- Content annotations (ML-derived: categories, entities, language, etc.)
        CREATE TABLE IF NOT EXISTS content_annotations (
            chrome_visit_id           INTEGER PRIMARY KEY,
            visibility_score          NUMERIC,
            floc_protected_score      NUMERIC,
            categories                TEXT,
            page_topics_model_version INTEGER,
            annotation_flags          INTEGER NOT NULL DEFAULT 0,
            entities                  TEXT,
            related_searches          TEXT,
            search_normalized_url     TEXT,
            search_terms              TEXT,
            alternative_title         TEXT,
            page_language             TEXT,
            password_state            INTEGER NOT NULL DEFAULT 0,
            has_url_keyed_image       INTEGER NOT NULL DEFAULT 0
        );

        -- Visit source (local/synced/imported, etc.)
        CREATE TABLE IF NOT EXISTS visit_source (
            chrome_visit_id INTEGER PRIMARY KEY,
            source          INTEGER NOT NULL
        );

        -- Download history
        CREATE TABLE IF NOT EXISTS downloads (
            chrome_download_id     INTEGER PRIMARY KEY,
            guid                   TEXT NOT NULL,
            current_path           TEXT NOT NULL,
            target_path            TEXT NOT NULL,
            start_time_ms          INTEGER NOT NULL,
            received_bytes         INTEGER NOT NULL,
            total_bytes            INTEGER NOT NULL,
            state                  INTEGER NOT NULL,
            danger_type            INTEGER NOT NULL,
            interrupt_reason       INTEGER NOT NULL,
            hash                   BLOB,
            end_time_ms            INTEGER NOT NULL,
            opened                 INTEGER NOT NULL,
            last_access_time_ms    INTEGER NOT NULL,
            transient              INTEGER NOT NULL,
            referrer               TEXT NOT NULL DEFAULT '',
            site_url               TEXT NOT NULL DEFAULT '',
            embedder_download_data TEXT NOT NULL DEFAULT '',
            tab_url                TEXT NOT NULL DEFAULT '',
            tab_referrer_url       TEXT NOT NULL DEFAULT '',
            http_method            TEXT NOT NULL DEFAULT '',
            by_ext_id              TEXT NOT NULL DEFAULT '',
            by_ext_name            TEXT NOT NULL DEFAULT '',
            by_web_app_id          TEXT NOT NULL DEFAULT '',
            etag                   TEXT NOT NULL DEFAULT '',
            last_modified          TEXT NOT NULL DEFAULT '',
            mime_type              TEXT NOT NULL DEFAULT '',
            original_mime_type     TEXT NOT NULL DEFAULT ''
        );
        CREATE TABLE IF NOT EXISTS downloads_url_chains (
            chrome_download_id INTEGER NOT NULL,
            chain_index        INTEGER NOT NULL,
            url                TEXT    NOT NULL,
            PRIMARY KEY (chrome_download_id, chain_index)
        );
        CREATE TABLE IF NOT EXISTS downloads_slices (
            chrome_download_id INTEGER NOT NULL,
            offset             INTEGER NOT NULL,
            received_bytes     INTEGER NOT NULL,
            finished           INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (chrome_download_id, offset)
        );

        -- Cross-origin visited-link tracking
        CREATE TABLE IF NOT EXISTS visited_links (
            chrome_visited_link_id INTEGER PRIMARY KEY,
            link_url_id            INTEGER NOT NULL,
            top_level_url          TEXT    NOT NULL,
            frame_url              TEXT    NOT NULL,
            visit_count            INTEGER NOT NULL DEFAULT 0
        );

        -- NTP most-visited site segments
        CREATE TABLE IF NOT EXISTS segments (
            chrome_segment_id INTEGER PRIMARY KEY,
            name              TEXT,
            url_id            INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS segment_usage (
            chrome_segment_usage_id INTEGER PRIMARY KEY,
            segment_id              INTEGER NOT NULL,
            time_slot_ms            INTEGER NOT NULL,
            visit_count             INTEGER NOT NULL DEFAULT 0
        );

        -- Chrome Journeys clusters
        CREATE TABLE IF NOT EXISTS clusters (
            chrome_cluster_id                    INTEGER PRIMARY KEY,
            should_show_on_prominent_ui_surfaces INTEGER NOT NULL DEFAULT 0,
            label                                TEXT    NOT NULL DEFAULT '',
            raw_label                            TEXT    NOT NULL DEFAULT '',
            triggerability_calculated            INTEGER NOT NULL DEFAULT 0,
            originator_cache_guid                TEXT    NOT NULL DEFAULT '',
            originator_cluster_id                INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS clusters_and_visits (
            chrome_cluster_id INTEGER NOT NULL,
            chrome_visit_id   INTEGER NOT NULL,
            score             NUMERIC NOT NULL DEFAULT 0,
            engagement_score  NUMERIC NOT NULL DEFAULT 0,
            url_for_deduping  TEXT    NOT NULL DEFAULT '',
            normalized_url    TEXT    NOT NULL DEFAULT '',
            url_for_display   TEXT    NOT NULL DEFAULT '',
            interaction_state INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (chrome_cluster_id, chrome_visit_id)
        );
        CREATE TABLE IF NOT EXISTS cluster_keywords (
            chrome_cluster_id INTEGER NOT NULL,
            keyword           TEXT    NOT NULL,
            type              INTEGER NOT NULL,
            score             NUMERIC NOT NULL,
            collections       TEXT    NOT NULL DEFAULT ''
        );
        CREATE TABLE IF NOT EXISTS cluster_visit_duplicates (
            chrome_visit_id           INTEGER NOT NULL,
            duplicate_chrome_visit_id INTEGER NOT NULL,
            PRIMARY KEY (chrome_visit_id, duplicate_chrome_visit_id)
        );

        CREATE TABLE IF NOT EXISTS sync_state (
            key   TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS daily_analyses (
            id         INTEGER PRIMARY KEY AUTOINCREMENT,
            date       TEXT    NOT NULL UNIQUE,
            created_at TEXT    NOT NULL,
            model      TEXT    NOT NULL,
            data_json  TEXT    NOT NULL,
            analysis   TEXT    NOT NULL
        );
    """)
    _migrate(con)
    con.close()


def _migrate(con):
    """Add missing columns to older databases and reset sync progress when needed"""
    existing = {row[1] for row in con.execute("PRAGMA table_info(visits)")}
    new_cols = [
        ("incremented_omnibox_typed_score", "INTEGER NOT NULL DEFAULT 0"),
        ("opener_visit",                    "INTEGER NOT NULL DEFAULT 0"),
        ("originator_cache_guid",           "TEXT    NOT NULL DEFAULT ''"),
        ("originator_visit_id",             "INTEGER NOT NULL DEFAULT 0"),
        ("originator_from_visit",           "INTEGER NOT NULL DEFAULT 0"),
        ("originator_opener_visit",         "INTEGER NOT NULL DEFAULT 0"),
        ("is_known_to_sync",                "INTEGER NOT NULL DEFAULT 0"),
        ("consider_for_ntp_most_visited",   "INTEGER NOT NULL DEFAULT 0"),
        ("visited_link_id",                 "INTEGER NOT NULL DEFAULT 0"),
        ("app_id",                          "TEXT    NOT NULL DEFAULT ''"),
        ("segment_id",                      "INTEGER NOT NULL DEFAULT 0"),
        ("last_visit_time_ms",              "INTEGER NOT NULL DEFAULT 0"),
        ("hidden",                          "INTEGER NOT NULL DEFAULT 0"),
    ]
    added = False
    for col, defn in new_cols:
        if col not in existing:
            con.execute(f"ALTER TABLE visits ADD COLUMN {col} {defn}")
            added = True
    if "visit_duration_s" in existing:
        con.execute("ALTER TABLE visits DROP COLUMN visit_duration_s")
    # New columns added → reset sync progress so the next sync backfills them via REPLACE
    if added:
        con.execute("INSERT OR REPLACE INTO sync_state VALUES ('last_chrome_visit_id','0')")
    con.commit()


# ---------------------------------------------------------------------------
# Sync
# ---------------------------------------------------------------------------

def get_chrome_copy():
    tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
    tmp.close()
    shutil.copy2(CHROME_HISTORY_PATH, tmp.name)
    return tmp.name


def sync_from_chrome() -> dict:
    if not _sync_lock.acquire(blocking=False):
        return {"status": "already_running"}
    try:
        db_path = get_chrome_copy()
        try:
            cc = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
            cc.row_factory = sqlite3.Row
            lc = get_con()

            def gs(key):  # get sync state int
                r = lc.execute("SELECT value FROM sync_state WHERE key=?", [key]).fetchone()
                return int(r["value"]) if r else 0

            def ss(key, val):  # set sync state
                lc.execute("INSERT OR REPLACE INTO sync_state VALUES (?,?)", [key, str(val)])

            imported = 0

            # ---- visits (+ per-visit annotation tables) ----
            last_vid = gs("last_chrome_visit_id")
            vrows = cc.execute("""
                SELECT v.id,
                       u.url, u.title, u.visit_count, u.typed_count,
                       u.last_visit_time, u.hidden,
                       v.visit_time, v.visit_duration, v.transition,
                       v.from_visit, v.external_referrer_url,
                       v.incremented_omnibox_typed_score, v.opener_visit,
                       v.originator_cache_guid, v.originator_visit_id,
                       v.originator_from_visit, v.originator_opener_visit,
                       v.is_known_to_sync, v.consider_for_ntp_most_visited,
                       v.visited_link_id, v.app_id, v.segment_id
                FROM visits v
                JOIN urls u ON u.id = v.url
                WHERE v.id > ?
                ORDER BY v.id
            """, [last_vid]).fetchall()

            max_vid = last_vid
            new_vids = []
            for r in vrows:
                lc.execute("""
                    INSERT OR REPLACE INTO visits (
                        chrome_visit_id,
                        url, title, domain, visit_count, typed_count,
                        last_visit_time_ms, hidden,
                        visit_time_ms, visit_duration_us, transition, from_visit,
                        external_referrer_url, incremented_omnibox_typed_score,
                        opener_visit, originator_cache_guid, originator_visit_id,
                        originator_from_visit, originator_opener_visit,
                        is_known_to_sync, consider_for_ntp_most_visited,
                        visited_link_id, app_id, segment_id
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """, [
                    r["id"],
                    r["url"], r["title"] or "", urlparse(r["url"]).netloc,
                    r["visit_count"] or 0, r["typed_count"] or 0,
                    chrome_ms(r["last_visit_time"]), r["hidden"] or 0,
                    chrome_ms(r["visit_time"]), r["visit_duration"] or 0,
                    r["transition"] or 0, r["from_visit"] or 0,
                    r["external_referrer_url"] or "",
                    r["incremented_omnibox_typed_score"] or 0,
                    r["opener_visit"] or 0,
                    r["originator_cache_guid"] or "",
                    r["originator_visit_id"] or 0,
                    r["originator_from_visit"] or 0,
                    r["originator_opener_visit"] or 0,
                    r["is_known_to_sync"] or 0,
                    r["consider_for_ntp_most_visited"] or 0,
                    r["visited_link_id"] or 0,
                    r["app_id"] or "",
                    r["segment_id"] or 0,
                ])
                imported += lc.execute("SELECT changes()").fetchone()[0]
                new_vids.append(r["id"])
                if r["id"] > max_vid:
                    max_vid = r["id"]

            # context_annotations, content_annotations, visit_source
            if new_vids:
                ph = ",".join("?" * len(new_vids))
                for ca in cc.execute(f"SELECT * FROM context_annotations WHERE visit_id IN ({ph})", new_vids):
                    lc.execute("INSERT OR REPLACE INTO context_annotations VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                        [ca["visit_id"], ca["context_annotation_flags"],
                         ca["duration_since_last_visit"], ca["page_end_reason"],
                         ca["total_foreground_duration"], ca["browser_type"],
                         ca["window_id"], ca["tab_id"], ca["task_id"],
                         ca["root_task_id"], ca["parent_task_id"], ca["response_code"]])
                for co in cc.execute(f"SELECT * FROM content_annotations WHERE visit_id IN ({ph})", new_vids):
                    lc.execute("INSERT OR REPLACE INTO content_annotations VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        [co["visit_id"], co["visibility_score"], co["floc_protected_score"],
                         co["categories"], co["page_topics_model_version"],
                         co["annotation_flags"], co["entities"], co["related_searches"],
                         co["search_normalized_url"], co["search_terms"],
                         co["alternative_title"], co["page_language"],
                         co["password_state"], co["has_url_keyed_image"]])
                for vs in cc.execute(f"SELECT * FROM visit_source WHERE id IN ({ph})", new_vids):
                    lc.execute("INSERT OR REPLACE INTO visit_source VALUES (?,?)",
                               [vs["id"], vs["source"]])

            if max_vid > last_vid:
                ss("last_chrome_visit_id", max_vid)

            # ---- keyword_search_terms (incremental by url_id) ----
            last_kst = gs("last_kst_url_id")
            max_kst = last_kst
            for k in cc.execute("SELECT * FROM keyword_search_terms WHERE url_id > ? ORDER BY url_id", [last_kst]):
                lc.execute("INSERT OR REPLACE INTO keyword_search_terms VALUES (?,?,?,?)",
                           [k["keyword_id"], k["url_id"], k["term"], k["normalized_term"]])
                if k["url_id"] > max_kst:
                    max_kst = k["url_id"]
            if max_kst > last_kst:
                ss("last_kst_url_id", max_kst)

            # ---- downloads ----
            last_dl = gs("last_chrome_download_id")
            max_dl = last_dl
            for d in cc.execute("SELECT * FROM downloads WHERE id > ? ORDER BY id", [last_dl]):
                lc.execute("""
                    INSERT OR REPLACE INTO downloads VALUES
                    (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """, [d["id"], d["guid"], d["current_path"], d["target_path"],
                      chrome_ms(d["start_time"]), d["received_bytes"], d["total_bytes"],
                      d["state"], d["danger_type"], d["interrupt_reason"], d["hash"],
                      chrome_ms(d["end_time"]), d["opened"],
                      chrome_ms(d["last_access_time"]), d["transient"],
                      d["referrer"], d["site_url"], d["embedder_download_data"],
                      d["tab_url"], d["tab_referrer_url"], d["http_method"],
                      d["by_ext_id"], d["by_ext_name"], d["by_web_app_id"],
                      d["etag"], d["last_modified"], d["mime_type"], d["original_mime_type"]])
                for c in cc.execute("SELECT * FROM downloads_url_chains WHERE id=?", [d["id"]]):
                    lc.execute("INSERT OR REPLACE INTO downloads_url_chains VALUES (?,?,?)",
                               [c["id"], c["chain_index"], c["url"]])
                for s in cc.execute("SELECT * FROM downloads_slices WHERE download_id=?", [d["id"]]):
                    lc.execute("INSERT OR REPLACE INTO downloads_slices VALUES (?,?,?,?)",
                               [s["download_id"], s["offset"], s["received_bytes"], s["finished"]])
                if d["id"] > max_dl:
                    max_dl = d["id"]
            if max_dl > last_dl:
                ss("last_chrome_download_id", max_dl)

            # ---- visited_links ----
            last_vl = gs("last_chrome_visited_link_id")
            max_vl = last_vl
            for vl in cc.execute("SELECT * FROM visited_links WHERE id > ? ORDER BY id", [last_vl]):
                lc.execute("INSERT OR REPLACE INTO visited_links VALUES (?,?,?,?,?)",
                           [vl["id"], vl["link_url_id"], vl["top_level_url"],
                            vl["frame_url"], vl["visit_count"]])
                if vl["id"] > max_vl:
                    max_vl = vl["id"]
            if max_vl > last_vl:
                ss("last_chrome_visited_link_id", max_vl)

            # ---- segments ----
            last_seg = gs("last_chrome_segment_id")
            max_seg = last_seg
            for s in cc.execute("SELECT * FROM segments WHERE id > ? ORDER BY id", [last_seg]):
                lc.execute("INSERT OR REPLACE INTO segments VALUES (?,?,?)",
                           [s["id"], s["name"], s["url_id"]])
                if s["id"] > max_seg:
                    max_seg = s["id"]
            if max_seg > last_seg:
                ss("last_chrome_segment_id", max_seg)

            last_su = gs("last_chrome_segment_usage_id")
            max_su = last_su
            for s in cc.execute("SELECT * FROM segment_usage WHERE id > ? ORDER BY id", [last_su]):
                lc.execute("INSERT OR REPLACE INTO segment_usage VALUES (?,?,?,?)",
                           [s["id"], s["segment_id"], chrome_ms(s["time_slot"]), s["visit_count"]])
                if s["id"] > max_su:
                    max_su = s["id"]
            if max_su > last_su:
                ss("last_chrome_segment_usage_id", max_su)

            # ---- clusters ----
            last_cl = gs("last_chrome_cluster_id")
            max_cl = last_cl
            for cl in cc.execute("SELECT * FROM clusters WHERE cluster_id > ? ORDER BY cluster_id", [last_cl]):
                lc.execute("INSERT OR REPLACE INTO clusters VALUES (?,?,?,?,?,?,?)",
                    [cl["cluster_id"], cl["should_show_on_prominent_ui_surfaces"],
                     cl["label"], cl["raw_label"], cl["triggerability_calculated"],
                     cl["originator_cache_guid"], cl["originator_cluster_id"]])
                for cv in cc.execute("SELECT * FROM clusters_and_visits WHERE cluster_id=?", [cl["cluster_id"]]):
                    lc.execute("INSERT OR REPLACE INTO clusters_and_visits VALUES (?,?,?,?,?,?,?,?)",
                        [cv["cluster_id"], cv["visit_id"], cv["score"], cv["engagement_score"],
                         cv["url_for_deduping"], cv["normalized_url"],
                         cv["url_for_display"], cv["interaction_state"]])
                lc.execute("DELETE FROM cluster_keywords WHERE chrome_cluster_id=?", [cl["cluster_id"]])
                for ck in cc.execute("SELECT * FROM cluster_keywords WHERE cluster_id=?", [cl["cluster_id"]]):
                    lc.execute("INSERT INTO cluster_keywords VALUES (?,?,?,?,?)",
                               [ck["cluster_id"], ck["keyword"], ck["type"], ck["score"], ck["collections"]])
                if cl["cluster_id"] > max_cl:
                    max_cl = cl["cluster_id"]
            if max_cl > last_cl:
                ss("last_chrome_cluster_id", max_cl)

            # cluster_visit_duplicates — INSERT OR IGNORE (accumulate, never delete)
            for r in cc.execute("SELECT * FROM cluster_visit_duplicates"):
                lc.execute("INSERT OR IGNORE INTO cluster_visit_duplicates VALUES (?,?)",
                           [r["visit_id"], r["duplicate_visit_id"]])

            now = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            ss("last_sync_time", now)
            lc.commit()

            total = lc.execute("SELECT COUNT(*) FROM visits").fetchone()[0]
            lc.close()
            cc.close()
            return {"status": "ok", "imported": imported, "total": total, "synced_at": now}
        finally:
            os.unlink(db_path)
    finally:
        _sync_lock.release()


# ---------------------------------------------------------------------------
# Query
# ---------------------------------------------------------------------------

def query_history(search="", domain="", date_from="", date_to="",
                  transition_filter="", page=1, per_page=50):
    conds, params = [], []
    if search:
        conds.append("(v.url LIKE ? OR v.title LIKE ?)")
        params += [f"%{search}%", f"%{search}%"]
    if domain:
        conds.append("v.domain = ?")
        params.append(domain)
    if date_from:
        dt = datetime.datetime.strptime(date_from, "%Y-%m-%d")
        conds.append("v.visit_time_ms >= ?")
        params.append(int(dt.timestamp() * 1000))
    if date_to:
        dt = datetime.datetime.strptime(date_to, "%Y-%m-%d").replace(hour=23, minute=59, second=59)
        conds.append("v.visit_time_ms <= ?")
        params.append(int(dt.timestamp() * 1000))
    if transition_filter != "":
        conds.append("(v.transition & 255) = ?")
        params.append(int(transition_filter))

    where = ("WHERE " + " AND ".join(conds)) if conds else ""
    con = get_con()
    total = con.execute(f"SELECT COUNT(*) FROM visits v {where}", params).fetchone()[0]
    offset = (page - 1) * per_page
    rows = con.execute(f"""
        SELECT v.*, ca.tab_id, ca.window_id, ca.total_foreground_duration,
               ca.page_end_reason, ca.response_code,
               co.search_terms, co.page_language, co.entities, co.categories,
               vs.source AS visit_source
        FROM visits v
        LEFT JOIN context_annotations ca ON ca.chrome_visit_id = v.chrome_visit_id
        LEFT JOIN content_annotations co ON co.chrome_visit_id = v.chrome_visit_id
        LEFT JOIN visit_source vs ON vs.chrome_visit_id = v.chrome_visit_id
        {where}
        ORDER BY v.visit_time_ms DESC
        LIMIT ? OFFSET ?
    """, params + [per_page, offset]).fetchall()
    con.close()

    items = []
    for r in rows:
        d = dict(r)
        d["transition_label"] = TRANSITION_CORE.get(r["transition"] & 0xFF, "其他")
        d["visit_duration_s"] = r["visit_duration_us"] // 1_000_000
        items.append(d)
    return {"items": items, "total": total, "page": page, "per_page": per_page}


def query_domains(search="", limit=100):
    con = get_con()
    rows = con.execute("""
        SELECT domain, COUNT(*) AS cnt FROM visits
        WHERE domain != '' GROUP BY domain ORDER BY cnt DESC LIMIT ?
    """, [limit]).fetchall()
    con.close()
    result = [{"domain": r["domain"], "count": r["cnt"]} for r in rows]
    if search:
        result = [d for d in result if search.lower() in d["domain"].lower()]
    return result


def query_time_ranking(group_by="domain", date_from="", date_to="", limit=100):
    """Rank by actual foreground focus time (from context_annotations.total_foreground_duration)"""
    conds = ["ca.total_foreground_duration > 0"]
    params = []
    if date_from:
        dt = datetime.datetime.strptime(date_from, "%Y-%m-%d")
        conds.append("v.visit_time_ms >= ?")
        params.append(int(dt.timestamp() * 1000))
    if date_to:
        dt = datetime.datetime.strptime(date_to, "%Y-%m-%d").replace(hour=23, minute=59, second=59)
        conds.append("v.visit_time_ms <= ?")
        params.append(int(dt.timestamp() * 1000))
    where = "WHERE " + " AND ".join(conds)

    con = get_con()
    if group_by == "domain":
        rows = con.execute(f"""
            SELECT v.domain AS key,
                   v.domain AS url,
                   v.domain AS title,
                   SUM(ca.total_foreground_duration)  AS total_fg_us,
                   COUNT(*)                            AS visit_count,
                   MAX(v.visit_time_ms)                AS last_visit_ms
            FROM visits v
            JOIN context_annotations ca ON ca.chrome_visit_id = v.chrome_visit_id
            {where} AND v.domain != ''
            GROUP BY v.domain
            ORDER BY total_fg_us DESC
            LIMIT ?
        """, params + [limit]).fetchall()
    else:  # url
        rows = con.execute(f"""
            SELECT v.url  AS key,
                   v.url  AS url,
                   COALESCE(NULLIF(v.title,''), v.url) AS title,
                   v.domain,
                   SUM(ca.total_foreground_duration)  AS total_fg_us,
                   COUNT(*)                            AS visit_count,
                   MAX(v.visit_time_ms)                AS last_visit_ms
            FROM visits v
            JOIN context_annotations ca ON ca.chrome_visit_id = v.chrome_visit_id
            {where}
            GROUP BY v.url
            ORDER BY total_fg_us DESC
            LIMIT ?
        """, params + [limit]).fetchall()

    # Daily focus time over the last 30 days (seconds)
    cutoff_ms = int((datetime.datetime.now() - datetime.timedelta(days=30)).timestamp() * 1000)
    daily = con.execute("""
        SELECT DATE(v.visit_time_ms/1000,'unixepoch','localtime') AS day,
               SUM(ca.total_foreground_duration) / 1000000.0     AS total_s
        FROM visits v
        JOIN context_annotations ca ON ca.chrome_visit_id = v.chrome_visit_id
        WHERE v.visit_time_ms >= ? AND ca.total_foreground_duration > 0
        GROUP BY day ORDER BY day
    """, [cutoff_ms]).fetchall()

    total_fg_us = con.execute("""
        SELECT SUM(ca.total_foreground_duration)
        FROM context_annotations ca
        WHERE ca.total_foreground_duration > 0
    """).fetchone()[0] or 0

    con.close()
    items = []
    for r in rows:
        d = dict(r)
        d["total_fg_s"]  = (r["total_fg_us"] or 0) // 1_000_000
        d["last_visit_ms"] = r["last_visit_ms"]
        items.append(d)
    return {
        "items":       items,
        "daily":       [{"date": r["day"], "total_s": round(r["total_s"], 1)} for r in daily],
        "total_fg_s":  total_fg_us // 1_000_000,
    }


def collect_today_data(date_str: str) -> dict:
    """Collect browsing data for the given date, for LLM analysis"""
    dt  = datetime.datetime.strptime(date_str, "%Y-%m-%d")
    s   = int(dt.timestamp() * 1000)
    e   = int(dt.replace(hour=23, minute=59, second=59).timestamp() * 1000)
    fg  = "CASE WHEN ca.total_foreground_duration > 0 THEN ca.total_foreground_duration ELSE 0 END"
    con = get_con()

    totals = con.execute(f"""
        SELECT COUNT(*) AS visits,
               SUM({fg}) / 1e6 AS fg_s
        FROM visits v
        LEFT JOIN context_annotations ca ON ca.chrome_visit_id = v.chrome_visit_id
        WHERE v.visit_time_ms BETWEEN ? AND ?
    """, [s, e]).fetchone()

    domains = con.execute(f"""
        SELECT v.domain,
               SUM({fg}) / 1e6    AS fg_s,
               COUNT(*)           AS visits
        FROM visits v
        LEFT JOIN context_annotations ca ON ca.chrome_visit_id = v.chrome_visit_id
        WHERE v.visit_time_ms BETWEEN ? AND ? AND v.domain != ''
        GROUP BY v.domain ORDER BY fg_s DESC LIMIT 20
    """, [s, e]).fetchall()

    hourly = con.execute(f"""
        SELECT CAST(strftime('%H', v.visit_time_ms/1000,'unixepoch','localtime') AS INTEGER) AS hr,
               COUNT(*) AS visits,
               SUM({fg}) / 1e6 AS fg_s
        FROM visits v
        LEFT JOIN context_annotations ca ON ca.chrome_visit_id = v.chrome_visit_id
        WHERE v.visit_time_ms BETWEEN ? AND ?
        GROUP BY hr ORDER BY hr
    """, [s, e]).fetchall()

    searches = con.execute("""
        SELECT DISTINCT co.search_terms
        FROM visits v
        JOIN content_annotations co ON co.chrome_visit_id = v.chrome_visit_id
        WHERE v.visit_time_ms BETWEEN ? AND ?
          AND co.search_terms IS NOT NULL AND co.search_terms != ''
        ORDER BY v.visit_time_ms
    """, [s, e]).fetchall()

    transitions = con.execute("""
        SELECT (transition & 255) AS core, COUNT(*) AS cnt
        FROM visits WHERE visit_time_ms BETWEEN ? AND ?
        GROUP BY core ORDER BY cnt DESC
    """, [s, e]).fetchall()

    con.close()
    return {
        "date":        date_str,
        "total_visits": totals["visits"],
        "total_fg_s":   int(totals["fg_s"] or 0),
        "domains":     [{"domain": r["domain"], "fg_s": int(r["fg_s"]), "visits": r["visits"]}
                        for r in domains],
        "hourly":      [{"hour": r["hr"], "visits": r["visits"], "fg_s": int(r["fg_s"])}
                        for r in hourly],
        "searches":    [r["search_terms"] for r in searches],
        "transitions": {TRANSITION_CORE.get(r["core"], "其他"): r["cnt"] for r in transitions},
    }


def call_llm(messages: list) -> str:
    if not LLM_API_KEY:
        raise ValueError("未配置 LLM_API_KEY 环境变量")
    payload = json.dumps({
        "model":    LLM_MODEL,
        "messages": messages,
        "temperature": 0.7,
    }).encode()
    req = urllib.request.Request(LLM_BASE_URL, data=payload, method="POST")
    req.add_header("Content-Type",  "application/json")
    req.add_header("Authorization", f"Bearer {LLM_API_KEY}")
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            return json.loads(resp.read())["choices"][0]["message"]["content"]
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"LLM 请求失败 {e.code}: {e.read().decode()[:200]}")


def analyze_today(date_str: str, force: bool = False) -> dict:
    """Generate browsing analysis for the given date; result is written to the daily_analyses table"""
    con = get_con()
    existing = con.execute(
        "SELECT * FROM daily_analyses WHERE date=?", [date_str]
    ).fetchone()
    con.close()

    if existing and not force:
        return {"date": date_str, "analysis": existing["analysis"],
                "model": existing["model"], "created_at": existing["created_at"],
                "cached": True}

    data = collect_today_data(date_str)
    if data["total_visits"] == 0:
        raise ValueError(f"{date_str} 没有浏览记录")

    # Assemble a natural-language data summary
    hrs  = data["total_fg_s"] // 3600
    mins = (data["total_fg_s"] % 3600) // 60
    time_str = f"{hrs}小时{mins}分钟" if hrs else f"{mins}分钟"

    domain_lines = "\n".join(
        f"  - {d['domain']}: {d['fg_s']//60}分钟（{d['visits']}次访问）"
        for d in data["domains"] if d["fg_s"] > 0
    ) or "  （无有效时长数据）"

    hourly_lines = "  " + "  ".join(
        f"{r['hour']:02d}点:{r['visits']}次" for r in data["hourly"]
    )

    search_lines = "\n".join(f"  - {s}" for s in data["searches"][:30]) or "  （无搜索记录）"

    trans_lines = "  " + "、".join(f"{k}:{v}次" for k, v in data["transitions"].items())

    prompt = f"""以下是用户 {date_str} 的浏览行为数据，请你作为个人数字健康顾问进行分析。

## 基本统计
- 总访问次数：{data['total_visits']} 次
- 实际前台专注时长：{time_str}

## 各网站专注时长（前20）
{domain_lines}

## 按小时分布
{hourly_lines}

## 今日搜索内容
{search_lines}

## 访问来源
{trans_lines}

---
请按以下结构输出分析（用中文，格式清晰）：

### 今日浏览概述
（2-4句话总结今天的上网行为）

### 时间分配分析
（分析在哪些类型的活动/网站上花了多少时间，指出主要时间消耗）

### 效率与健康观察
（指出值得注意的模式，如深夜使用、某类网站时间过长、注意力分散等）

### 改进建议
（给出3-5条具体可执行的改进建议）"""

    analysis = call_llm([
        {"role": "system", "content": "你是一个专业的个人数字健康与生产力顾问，擅长分析用户的上网行为模式并给出有建设性的建议。"},
        {"role": "user",   "content": prompt},
    ])

    now = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    con = get_con()
    con.execute("""
        INSERT OR REPLACE INTO daily_analyses (date, created_at, model, data_json, analysis)
        VALUES (?, ?, ?, ?, ?)
    """, [date_str, now, LLM_MODEL, json.dumps(data, ensure_ascii=False), analysis])
    con.commit()
    con.close()

    return {"date": date_str, "analysis": analysis, "model": LLM_MODEL,
            "created_at": now, "cached": False}


def get_analysis_history(limit: int = 30) -> list:
    con = get_con()
    rows = con.execute("""
        SELECT date, created_at, model,
               SUBSTR(analysis, 1, 200) AS preview
        FROM daily_analyses ORDER BY date DESC LIMIT ?
    """, [limit]).fetchall()
    con.close()
    return [dict(r) for r in rows]


def query_stats():
    con = get_con()
    total_visits = con.execute("SELECT COUNT(*) FROM visits").fetchone()[0]
    total_urls   = con.execute("SELECT COUNT(DISTINCT url) FROM visits").fetchone()[0]
    total_dl     = con.execute("SELECT COUNT(*) FROM downloads").fetchone()[0]
    total_search = con.execute("SELECT COUNT(*) FROM keyword_search_terms").fetchone()[0]

    cutoff_ms = int((datetime.datetime.now() - datetime.timedelta(days=30)).timestamp() * 1000)
    daily = con.execute("""
        SELECT DATE(visit_time_ms/1000,'unixepoch','localtime') AS day, COUNT(*) AS cnt
        FROM visits WHERE visit_time_ms >= ? GROUP BY day ORDER BY day
    """, [cutoff_ms]).fetchall()

    trans = con.execute("""
        SELECT (transition & 255) AS core, COUNT(*) AS cnt
        FROM visits GROUP BY core ORDER BY cnt DESC
    """).fetchall()

    sync_row  = con.execute("SELECT value FROM sync_state WHERE key='last_sync_time'").fetchone()
    oldest_ms = con.execute("SELECT MIN(visit_time_ms) FROM visits").fetchone()[0]
    con.close()

    return {
        "total_visits":    total_visits,
        "total_urls":      total_urls,
        "total_downloads": total_dl,
        "total_searches":  total_search,
        "daily_last_30":   [{"date": r["day"], "count": r["cnt"]} for r in daily],
        "transition_dist": [{"type": r["core"], "label": TRANSITION_CORE.get(r["core"], "其他"), "count": r["cnt"]} for r in trans],
        "last_sync":       sync_row["value"] if sync_row else None,
        "oldest_date":     datetime.datetime.fromtimestamp(oldest_ms / 1000).strftime("%Y-%m-%d") if oldest_ms else None,
    }


# ---------------------------------------------------------------------------
# HTTP
# ---------------------------------------------------------------------------

class Handler(SimpleHTTPRequestHandler):
    def log_message(self, *a): pass

    def send_json(self, data, status=200):
        body = json.dumps(data, ensure_ascii=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        p = urlparse(self.path)
        qs = parse_qs(p.query)
        q = lambda k, d="": qs.get(k, [d])[0]

        if p.path in ("/", "/index.html"):
            self._serve_file("index.html", "text/html; charset=utf-8")
        elif p.path == "/api/history":
            try:
                self.send_json(query_history(
                    search=q("search"), domain=q("domain"),
                    date_from=q("date_from"), date_to=q("date_to"),
                    transition_filter=q("transition"),
                    page=int(q("page","1")), per_page=int(q("per_page","50")),
                ))
            except Exception as e:
                self.send_json({"error": str(e)}, 500)
        elif p.path == "/api/domains":
            try:
                self.send_json(query_domains(search=q("search"), limit=int(q("limit","100"))))
            except Exception as e:
                self.send_json({"error": str(e)}, 500)
        elif p.path == "/api/stats":
            try:
                self.send_json(query_stats())
            except Exception as e:
                self.send_json({"error": str(e)}, 500)
        elif p.path == "/api/time-ranking":
            try:
                self.send_json(query_time_ranking(
                    group_by=q("group_by", "domain"),
                    date_from=q("date_from"),
                    date_to=q("date_to"),
                    limit=int(q("limit", "100")),
                ))
            except Exception as e:
                self.send_json({"error": str(e)}, 500)
        elif p.path == "/api/analyze":
            date = q("date", datetime.datetime.now().strftime("%Y-%m-%d"))
            try:
                con = get_con()
                row = con.execute(
                    "SELECT * FROM daily_analyses WHERE date=?", [date]
                ).fetchone()
                con.close()
                if row:
                    self.send_json({"date": row["date"], "analysis": row["analysis"],
                                    "model": row["model"], "created_at": row["created_at"],
                                    "cached": True})
                else:
                    self.send_json({"date": date, "analysis": None})
            except Exception as e:
                self.send_json({"error": str(e)}, 500)
        elif p.path == "/api/analyze/history":
            try:
                self.send_json(get_analysis_history())
            except Exception as e:
                self.send_json({"error": str(e)}, 500)
        elif p.path == "/api/analyze/data":
            date = q("date", datetime.datetime.now().strftime("%Y-%m-%d"))
            try:
                self.send_json(collect_today_data(date))
            except Exception as e:
                self.send_json({"error": str(e)}, 500)
        else:
            self.send_response(404); self.end_headers()

    def do_POST(self):
        path = urlparse(self.path).path
        if path == "/api/sync":
            try:
                self.send_json(sync_from_chrome())
            except Exception as e:
                self.send_json({"error": str(e)}, 500)
        elif path == "/api/analyze":
            try:
                length = int(self.headers.get("Content-Length", 0))
                body = json.loads(self.rfile.read(length)) if length else {}
                date  = body.get("date",  datetime.datetime.now().strftime("%Y-%m-%d"))
                force = body.get("force", False)
                self.send_json(analyze_today(date, force=force))
            except Exception as e:
                self.send_json({"error": str(e)}, 500)
        else:
            self.send_response(404); self.end_headers()

    def _serve_file(self, name, ct):
        path = os.path.join(BASE_DIR, name)
        try:
            data = open(path, "rb").read()
            self.send_response(200)
            self.send_header("Content-Type", ct)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except FileNotFoundError:
            self.send_response(404); self.end_headers()


AUTO_SYNC_INTERVAL = int(os.environ.get("SYNC_INTERVAL", "1800"))  # default 30 minutes


def _auto_sync_loop():
    while True:
        threading.Event().wait(AUTO_SYNC_INTERVAL)
        result = sync_from_chrome()
        if result.get("imported", 0) > 0:
            print(f"[自动同步] 导入 {result['imported']} 条新记录，共 {result['total']} 条")


if __name__ == "__main__":
    if not os.path.exists(CHROME_HISTORY_PATH):
        print(f"错误：找不到 Chrome 历史文件: {CHROME_HISTORY_PATH}")
        exit(1)
    init_db()
    print("正在同步 Chrome 历史记录…")
    r = sync_from_chrome()
    print(f"同步完成：导入 {r['imported']} 条新记录，共 {r['total']} 条")

    t = threading.Thread(target=_auto_sync_loop, daemon=True)
    t.start()
    print(f"自动同步已启动（每 {AUTO_SYNC_INTERVAL//60} 分钟）")

    server = ThreadingHTTPServer((HOST, DEFAULT_PORT), Handler)
    print(f"浏览器历史管理器运行在 http://{HOST}:{DEFAULT_PORT}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n已停止")
