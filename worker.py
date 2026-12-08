import os
import re
import sys
import csv
import gzip
import io
import asyncio
import traceback
import urllib.request
from datetime import datetime, timezone

try:
    asyncio.get_event_loop()
except RuntimeError:
    asyncio.set_event_loop(asyncio.new_event_loop())

from pyrogram import Client
from pyrogram.errors import FloodWait
from motor.motor_asyncio import AsyncIOMotorClient


def log(msg: str):
    print(msg, flush=True)


# --- Environment Variables ---
API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
SESSION_STRING = os.environ["SESSION_STRING"]
MONGO_URI = os.environ["MONGO_URI"]


def parse_target_channel(raw_val: str):
    val = (raw_val or "").strip()
    if val.startswith("https://t.me/"):
        val = val.replace("https://t.me/", "", 1).strip("/").split("/")[0]
    elif val.startswith("http://t.me/"):
        val = val.replace("http://t.me/", "", 1).strip("/").split("/")[0]

    if re.fullmatch(r"-?\d+", val):
        return int(val)

    clean_user = val.lstrip("@")
    return f"@{clean_user}" if clean_user else val


TARGET_CHANNEL = parse_target_channel(os.environ["TARGET_CHANNEL_ID"])

raw_bot = os.environ.get("TARGET_BOT", "Icineeprobot").strip()
if raw_bot.startswith("https://t.me/"):
    raw_bot = raw_bot.replace("https://t.me/", "", 1)
elif raw_bot.startswith("http://t.me/"):
    raw_bot = raw_bot.replace("http://t.me/", "", 1)
TARGET_BOT = raw_bot.lstrip("@").strip("/").split("/")[0]

MONGO_DB = os.environ.get("MONGO_DB", "cinebot_archiver")
CURRENT_DELAY = float(os.environ.get("DELAY_SECONDS", "2.0"))
MAX_DELAY = float(os.environ.get("MAX_DELAY_SECONDS", "6.0"))
LOOP_FOREVER = os.environ.get("LOOP_FOREVER", "true").lower() == "true"
REST_BETWEEN_CYCLES = int(os.environ.get("REST_BETWEEN_CYCLES", "300"))
MAX_INLINE_PAGES = int(os.environ.get("MAX_INLINE_PAGES", "8"))

IMDB_ENABLED = os.environ.get("IMDB_QUERIES_ENABLED", "true").lower() == "true"
IMDB_MAX_QUERIES = int(os.environ.get("IMDB_MAX_QUERIES", "0"))  # 0 = all matching titles
IMDB_MIN_YEAR = int(os.environ.get("IMDB_MIN_YEAR", "1995"))
IMDB_MIN_VOTES = int(os.environ.get("IMDB_MIN_VOTES", "500"))
IMDB_PRIORITIZE_POPULAR = os.environ.get("IMDB_PRIORITIZE_POPULAR", "true").lower() == "true"
IMDB_BASICS_URL = os.environ.get(
    "IMDB_BASICS_URL",
    "https://datasets.imdbws.com/title.basics.tsv.gz",
).strip()
IMDB_RATINGS_URL = os.environ.get(
    "IMDB_RATINGS_URL",
    "https://datasets.imdbws.com/title.ratings.tsv.gz",
).strip()

SERIES_EXPAND_ENABLED = os.environ.get("SERIES_EXPAND_ENABLED", "true").lower() == "true"
SERIES_MAX_SEASONS = int(os.environ.get("SERIES_MAX_SEASONS", "4"))
SERIES_MAX_EPISODES = int(os.environ.get("SERIES_MAX_EPISODES", "8"))

DEFAULT_QUERIES = [
    "2026", "2025", "2024", "2023", "S01", "S02", "S03", "S04", "S05",
    "Hindi", "English", "Dual", "1080p", "720p", "480p", "WEB-DL", "HDRip",
    "a", "e", "i", "o", "u", "s", "m", "p", "d", "k", "r", "t", "b", "c",
    "g", "h", "l", "n", "v", "w", "y", "z"
]


def _build_10k_queries() -> list[str]:
    """Bina external env size limit ke 10,000+ unique search queries generate karta hai."""
    queries: list[str] = []
    seen: set[str] = set()

    def add(q: str):
        item = q.strip()
        if item and item not in seen:
            seen.add(item)
            queries.append(item)

    for q in DEFAULT_QUERIES:
        add(q)

    alphabet = "abcdefghijklmnopqrstuvwxyz"

    for c1 in alphabet:
        add(c1)

    two_letters = []
    for c1 in alphabet:
        for c2 in alphabet:
            pair = f"{c1}{c2}"
            two_letters.append(pair)
            add(pair)

    for y in range(2027, 1949, -1):
        add(str(y))

    for s in range(1, 31):
        add(f"S{s:02d}")
        add(f"Season {s}")
    for e in range(1, 51):
        add(f"E{e:02d}")
        add(f"Episode {e}")
    for s in range(1, 11):
        for e in range(1, 21):
            add(f"S{s:02d}E{e:02d}")

    base_words = [
        "hindi", "english", "tamil", "telugu", "malayalam", "kannada", "punjabi",
        "bhojpuri", "bengali", "marathi", "gujarati", "korean", "japanese", "anime",
        "dual", "multi", "dubbed", "esub", "1080p", "720p", "480p", "2160p", "4k",
        "web-dl", "webdl", "webrip", "hdrip", "dvdrip", "brrip", "bluray", "remux",
        "hdtc", "hdcam", "camrip", "predvd", "x264", "x265", "hevc", "avc", "aac",
        "movie", "film", "series", "web series", "part", "chapter", "vol", "complete",
        "the", "and", "of", "in", "to", "for", "with", "on", "at", "from", "by",
        "love", "war", "king", "queen", "don", "dead", "dark", "night", "day",
        "man", "girl", "boy", "life", "time", "world", "city", "house", "secret",
        "blood", "fire", "shadow", "ghost", "killer", "police", "agent", "mission",
        "khan", "kumar", "singh", "sharma", "kapoor", "verma", "rao", "reddy",
        "raj", "dev", "vir", "veer", "arjun", "karan", "kabir", "rohan", "rahul",
        "vikram", "aditya", "tiger", "lion", "dragon", "wolf", "eagle", "cobra",
        "avengers", "batman", "superman", "spider", "iron", "thor", "hulk", "john",
        "pathaan", "jawan", "dunki", "animal", "kgf", "rrr", "pushpa", "salaar", "kalki",
        "mumbai", "delhi", "kolkata", "chennai", "hyderabad", "bangalore", "jaipur",
        "london", "paris", "tokyo", "seoul", "new york", "dubai", "goa", "kerala",
    ]
    for w in base_words:
        add(w)

    top_suffixes = [
        "2026", "2025", "2024", "2023", "2022", "2021", "2020", "2019", "2018",
        "hindi", "tamil", "telugu", "malayalam", "1080p", "720p", "480p",
        "webdl", "hdrip", "bluray", "camrip", "s01", "s02", "movie", "series",
    ]
    for pair in two_letters:
        for suf in top_suffixes:
            add(f"{pair} {suf}")
            if len(queries) >= 10500:
                break
        if len(queries) >= 10500:
            break

    for c1 in alphabet:
        for c2 in alphabet:
            for c3 in alphabet:
                add(f"{c1}{c2}{c3}")
                if len(queries) >= 12500:
                    break
            if len(queries) >= 12500:
                break
        if len(queries) >= 12500:
            break

    return queries


AUTO_10K_QUERIES = _build_10k_queries()


def _expand_series_queries(title: str, is_series: bool) -> list[str]:
    """
    Kisi series ya season-oriented query ke liye alag-alag season/episode
    queries banata hai taaki zyada episodes mil sakein.
    """
    if not SERIES_EXPAND_ENABLED:
        return []

    lower_t = title.lower()
    has_season_tag = bool(re.search(r"\b(s\d{1,2}|season\s*\d{1,2})\b", lower_t))
    if not is_series and not has_season_tag:
        return []

    base_title = re.sub(r"\b(s\d{1,2}(e\d{1,2})?|season\s*\d{1,2})\b", "", title, flags=re.IGNORECASE).strip()
    base_title = re.sub(r"\s+", " ", base_title)
    if not base_title or len(base_title) > 55:
        return []

    expanded: list[str] = []
    seasons = max(1, min(SERIES_MAX_SEASONS, 10))
    episodes = max(1, min(SERIES_MAX_EPISODES, 20))

    for s in range(1, seasons + 1):
        s_tag = f"S{s:02d}"
        expanded.append(f"{base_title} {s_tag}")
        for e in range(1, episodes + 1):
            expanded.append(f"{base_title} {s_tag}E{e:02d}")

    return expanded


def _fetch_popular_tconsts_sync(min_votes: int = 500) -> dict[str, int]:
    """IMDb title.ratings.tsv.gz se min_votes se zyada vote wale tconst -> votes map laata hai."""
    popular: dict[str, int] = {}
    if not IMDB_PRIORITIZE_POPULAR or not IMDB_RATINGS_URL:
        return popular

    req = urllib.request.Request(
        IMDB_RATINGS_URL,
        headers={"User-Agent": "Mozilla/5.0"},
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            with gzip.GzipFile(fileobj=resp) as gz:
                text_stream = io.TextIOWrapper(gz, encoding="utf-8", errors="ignore", newline="")
                reader = csv.DictReader(text_stream, delimiter="\t")
                for row in reader:
                    tconst = (row.get("tconst") or "").strip()
                    votes_str = (row.get("numVotes") or "0").strip()
                    if tconst and votes_str.isdigit():
                        votes = int(votes_str)
                        if votes >= min_votes:
                            popular[tconst] = votes
    except Exception as e:
        log(f"[IMDB] Ratings lookup skipped ({repr(e)}), continuing with basics stream.")
    return popular


def _iter_all_imdb_titles_sync(max_titles: int = 0):
    """
    IMDb title.ratings + title.basics se popular movies/series pehle aur baaki filtered
    titles baad mein stream karta hai (1890s ke silent shorts skip karke).
    """
    popular_votes = _fetch_popular_tconsts_sync(IMDB_MIN_VOTES)
    if popular_votes:
        log(f"[IMDB] Loaded {len(popular_votes)} popular titles (numVotes>={IMDB_MIN_VOTES}).")

    req = urllib.request.Request(
        IMDB_BASICS_URL,
        headers={"User-Agent": "Mozilla/5.0"},
    )
    prev_norm = None
    yielded = 0
    allowed_types = {"movie", "tvSeries", "tvMovie", "tvMiniSeries"}
    series_types = {"tvSeries", "tvMiniSeries"}

    popular_items: list[tuple[int, str, bool]] = []
    other_items: list[tuple[str, bool]] = []

    with urllib.request.urlopen(req, timeout=60) as resp:
        with gzip.GzipFile(fileobj=resp) as gz:
            text_stream = io.TextIOWrapper(gz, encoding="utf-8", errors="ignore", newline="")
            reader = csv.DictReader(text_stream, delimiter="\t")

            for row in reader:
                t_type = (row.get("titleType") or "").strip()
                if t_type not in allowed_types:
                    continue
                if (row.get("isAdult") or "0").strip() == "1":
                    continue

                year_str = (row.get("startYear") or "").strip()
                if not year_str.isdigit() or int(year_str) < IMDB_MIN_YEAR:
                    continue

                raw_title = (row.get("primaryTitle") or "").strip()
                if not raw_title or len(raw_title) < 2 or len(raw_title) > 80:
                    continue

                clean_title = re.sub(r"\s+", " ", raw_title).strip()
                norm = clean_title.lower()
                if norm in {"\\n", "n/a"}:
                    continue

                tconst = (row.get("tconst") or "").strip()
                is_series = t_type in series_types
                if tconst in popular_votes:
                    popular_items.append((popular_votes[tconst], clean_title, is_series))
                else:
                    other_items.append((clean_title, is_series))

    popular_items.sort(key=lambda x: x[0], reverse=True)

    for _, title, is_series in popular_items:
        norm = title.lower()
        if norm != prev_norm:
            prev_norm = norm
            yield title
            yielded += 1
            if max_titles > 0 and yielded >= max_titles:
                return

        for sub_q in _expand_series_queries(title, is_series):
            sub_norm = sub_q.lower()
            if sub_norm != prev_norm:
                prev_norm = sub_norm
                yield sub_q
                yielded += 1
                if max_titles > 0 and yielded >= max_titles:
                    return

    for title, is_series in other_items:
        norm = title.lower()
        if norm != prev_norm:
            prev_norm = norm
            yield title
            yielded += 1
            if max_titles > 0 and yielded >= max_titles:
                return

        for sub_q in _expand_series_queries(title, is_series):
            sub_norm = sub_q.lower()
            if sub_norm != prev_norm:
                prev_norm = sub_norm
                yield sub_q
                yielded += 1
                if max_titles > 0 and yielded >= max_titles:
                    return


async def stream_imdb_queries(client: Client, dest_chat, sent_col, state_col) -> int:
    """IMDb ke popular aur filtered titles stream karta hai aur MongoDB offset se resume karta hai."""
    state = await state_col.find_one({"_id": "archiver_state"}) or {}
    saved_offset = int(state.get("imdb_offset") or 0)

    log(f"[IMDB] Streaming titles (min_year={IMDB_MIN_YEAR}, resume_offset={saved_offset}, series_expand={SERIES_EXPAND_ENABLED})...")
    loop = asyncio.get_running_loop()
    count = 0
    current_idx = 0
    gen = _iter_all_imdb_titles_sync(IMDB_MAX_QUERIES)

    def _pull_chunk(size: int = 250):
        out = []
        for _ in range(size):
            try:
                out.append(next(gen))
            except StopIteration:
                break
        return out

    while True:
        chunk = await loop.run_in_executor(None, _pull_chunk, 250)
        if not chunk:
            break
        for q in chunk:
            current_idx += 1
            if current_idx <= saved_offset:
                continue
            await process_query(client, q, dest_chat, sent_col, state_col)
            count += 1
            if count % 10 == 0:
                await state_col.update_one(
                    {"_id": "archiver_state"},
                    {"$set": {"imdb_offset": current_idx, "updated_at": datetime.now(timezone.utc)}},
                    upsert=True,
                )

    await state_col.update_one(
        {"_id": "archiver_state"},
        {"$set": {"imdb_offset": 0, "updated_at": datetime.now(timezone.utc)}},
        upsert=True,
    )
    log(f"[IMDB] Finished streaming {count} new IMDb queries.")
    return count


async def get_queries() -> list[str]:
    custom = os.environ.get("SEARCH_QUERIES", "").strip()
    if custom:
        items = [x.strip() for x in custom.split(",") if x.strip()]
        expanded_items: list[str] = []
        seen: set[str] = set()
        for it in items:
            k = it.lower()
            if k not in seen:
                seen.add(k)
                expanded_items.append(it)
            for sub_q in _expand_series_queries(it, is_series=False):
                sk = sub_q.lower()
                if sk not in seen:
                    seen.add(sk)
                    expanded_items.append(sub_q)
        if expanded_items:
            return expanded_items
    return AUTO_10K_QUERIES


def normalize_text(value: str) -> str:
    return re.sub(r"\s+", " ", (value or "").strip().lower())


def build_pre_key(item) -> str:
    title = normalize_text(getattr(item, "title", "") or "")
    desc = normalize_text(getattr(item, "description", "") or "")
    if title and desc and len(desc) >= 15:
        return f"meta:{title}|{desc}"
    return f"inline_id:{getattr(item, 'id', '')}"


def build_final_key(item, msg) -> str:
    for media_attr in ("document", "video", "audio"):
        media = getattr(msg, media_attr, None)
        if media and getattr(media, "file_unique_id", None):
            return f"uniq:{media.file_unique_id}"

    caption = normalize_text(getattr(msg, "caption", None) or getattr(msg, "text", None) or "")
    if caption:
        return f"cap:{caption[:300]}"

    return build_pre_key(item)


app = Client(
    name="cinebot_web_worker",
    api_id=API_ID,
    api_hash=API_HASH,
    session_string=SESSION_STRING,
    in_memory=True,
)


def bump_delay_on_floodwait():
    global CURRENT_DELAY
    CURRENT_DELAY = min(MAX_DELAY, round(CURRENT_DELAY + 0.5, 2))
    log(f"[SPEED] Adjusted DELAY_SECONDS -> {CURRENT_DELAY}s")


async def _load_all_dialogs(client: Client) -> int:
    count = 0
    async for _ in client.get_dialogs():
        count += 1
    return count


async def resolve_destination_chat(client: Client, target):
    try:
        total = await asyncio.wait_for(_load_all_dialogs(client), timeout=45)
        log(f"[PEERS] Loaded {total} dialogs into cache.")
    except asyncio.TimeoutError:
        log("[WARN] _load_all_dialogs timed out after 45s.")
    except Exception as e:
        log(f"[WARN] get_dialogs issue: {repr(e)}")

    try:
        chat = await asyncio.wait_for(client.get_chat(target), timeout=20)
        resolved_id = getattr(chat, "id", target)
        log(f"[TARGET] Resolved -> {getattr(chat, 'title', '') or target} ({resolved_id})")
        return resolved_id
    except Exception as e:
        log(f"[WARN] get_chat({target}) issue: {repr(e)} — will try copy_message directly.")
        return target


async def _process_single_result_page(client: Client, inline_res, query: str, dest_chat, sent_col, page_no: int):
    results = getattr(inline_res, "results", None) or []
    log(f"[INFO] '{query}' (page {page_no}) -> {len(results)} results")
    if not results:
        return False

    for idx, item in enumerate(results, start=1):
        pre_key = build_pre_key(item)
        if pre_key.startswith("meta:") and await sent_col.find_one({"meta_key": pre_key}):
            log(f"[SKIP-PRE] p{page_no} ({idx}/{len(results)}) {pre_key[:65]}")
            continue

        last_saved_id = 0
        try:
            async def _get_last_id():
                async for m in client.get_chat_history("me", limit=1):
                    return m.id
                return 0

            last_saved_id = await asyncio.wait_for(_get_last_id(), timeout=15)
        except Exception:
            last_saved_id = 0

        try:
            await asyncio.wait_for(
                client.send_inline_bot_result(
                    chat_id="me",
                    query_id=inline_res.query_id,
                    result_id=item.id,
                ),
                timeout=25,
            )
        except asyncio.TimeoutError:
            log(f"[TIMEOUT] send_inline p{page_no} ({idx}) >25s, skipping item.")
            continue
        except FloodWait as fw:
            log(f"[FLOODWAIT] send_inline: {fw.value + 2}s")
            bump_delay_on_floodwait()
            await asyncio.sleep(fw.value + 2)
            continue
        except Exception as e:
            log(f"[ERROR] send_inline p{page_no} ({idx}): {repr(e)}")
            await asyncio.sleep(1.5)
            continue

        await asyncio.sleep(0.8)
        new_msg = None
        try:
            async def _fetch_latest():
                async for m in client.get_chat_history("me", limit=3):
                    if m.id > last_saved_id:
                        return m
                return None

            new_msg = await asyncio.wait_for(_fetch_latest(), timeout=20)
        except asyncio.TimeoutError:
            log(f"[TIMEOUT] get_chat_history p{page_no} ({idx}) >20s, skipping item.")
            continue
        except Exception as e:
            log(f"[ERROR] get_chat_history p{page_no} ({idx}): {repr(e)}")
            continue

        if not new_msg:
            log(f"[WARN] p{page_no} ({idx}/{len(results)}) Saved Messages mein naya message nahi mila.")
            continue

        final_key = build_final_key(item, new_msg)
        already = await sent_col.find_one({
            "$or": [
                {"item_key": final_key},
                {"meta_key": pre_key} if pre_key.startswith("meta:") else {"item_key": final_key},
            ]
        })
        if already:
            log(f"[SKIP-DUP] {final_key[:65]}")
            continue

        try:
            await asyncio.wait_for(
                client.copy_message(
                    chat_id=dest_chat,
                    from_chat_id="me",
                    message_id=new_msg.id,
                ),
                timeout=30,
            )

            await sent_col.update_one(
                {"item_key": final_key},
                {
                    "$setOnInsert": {
                        "item_key": final_key,
                        "meta_key": pre_key if pre_key.startswith("meta:") else None,
                        "query": query,
                        "title": getattr(item, "title", "") or "",
                        "copied_at": datetime.now(timezone.utc),
                    }
                },
                upsert=True,
            )
            log(f"[COPIED] p{page_no} ({idx}/{len(results)}) msg_id={new_msg.id} -> {dest_chat}")
            await asyncio.sleep(CURRENT_DELAY)

        except asyncio.TimeoutError:
            log(f"[TIMEOUT] copy_message p{page_no} ({idx}) >30s, skipping item.")
            continue
        except FloodWait as fw:
            log(f"[FLOODWAIT] copy_message: {fw.value + 3}s")
            bump_delay_on_floodwait()
            await asyncio.sleep(fw.value + 3)
        except Exception as e:
            log(f"[ERROR] copy_message: {repr(e)}")
            await asyncio.sleep(1.5)

    return True


async def process_query(client: Client, query: str, dest_chat, sent_col, state_col):
    log(f"[QUERY] Searching '{query}' on @{TARGET_BOT}...")
    offset = None
    seen_offsets: set[str] = set()
    max_pages = max(1, MAX_INLINE_PAGES)
    any_results = False

    for page_no in range(1, max_pages + 1):
        try:
            if offset is None:
                inline_res = await asyncio.wait_for(
                    client.get_inline_bot_results(TARGET_BOT, query=query),
                    timeout=25,
                )
            else:
                inline_res = await asyncio.wait_for(
                    client.get_inline_bot_results(TARGET_BOT, query=query, offset=offset),
                    timeout=25,
                )
        except asyncio.TimeoutError:
            log(f"[TIMEOUT] search ({query}, p{page_no}) >25s, moving to next query.")
            break
        except FloodWait as fw:
            log(f"[FLOODWAIT] search ({query}, p{page_no}): {fw.value + 2}s")
            bump_delay_on_floodwait()
            await asyncio.sleep(fw.value + 2)
            break
        except Exception as e:
            log(f"[ERROR] search ({query}, p{page_no}): {repr(e)}")
            await asyncio.sleep(2)
            break

        has_items = await _process_single_result_page(
            client, inline_res, query, dest_chat, sent_col, page_no
        )
        if has_items:
            any_results = True
        else:
            break

        next_off = getattr(inline_res, "next_offset", None)
        if not next_off:
            break
        next_off_str = str(next_off)
        if next_off_str in seen_offsets:
            break
        seen_offsets.add(next_off_str)
        offset = next_off
        await asyncio.sleep(0.4)

    if not any_results:
        await asyncio.sleep(0.35)

    await state_col.update_one(
        {"_id": "archiver_state"},
        {"$set": {"last_completed_query": query, "updated_at": datetime.now(timezone.utc)}},
        upsert=True,
    )


async def worker_loop():
    while True:
        try:
            mongo_client = AsyncIOMotorClient(MONGO_URI, serverSelectionTimeoutMS=10000)
            db = mongo_client[MONGO_DB]
            sent_col = db["sent_files"]
            state_col = db["worker_state"]
            await sent_col.create_index("item_key", unique=True)
            await sent_col.create_index("meta_key")

            queries = await get_queries()

            async with app:
                me = await app.get_me()
                log(f"[START] Logged in as {me.first_name} (id={me.id}) | delay={CURRENT_DELAY}s | max_pages={MAX_INLINE_PAGES}")
                dest_chat = await resolve_destination_chat(app, TARGET_CHANNEL)

                while True:
                    if IMDB_ENABLED and not os.environ.get("SEARCH_QUERIES", "").strip():
                        try:
                            streamed = await stream_imdb_queries(app, dest_chat, sent_col, state_col)
                            if streamed == 0:
                                log("[IMDB] 0 titles streamed; running fallback queries.")
                                for q in queries:
                                    await process_query(app, q, dest_chat, sent_col, state_col)
                        except Exception as e:
                            log(f"[IMDB] Stream error ({repr(e)}); running fallback queries.")
                            for q in queries:
                                await process_query(app, q, dest_chat, sent_col, state_col)
                    else:
                        state = await state_col.find_one({"_id": "archiver_state"}) or {}
                        last_q = state.get("last_completed_query")
                        start_idx = (queries.index(last_q) + 1) % len(queries) if last_q in queries else 0
                        ordered = queries[start_idx:] + queries[:start_idx]

                        for q in ordered:
                            await process_query(app, q, dest_chat, sent_col, state_col)

                    if not LOOP_FOREVER:
                        break
                    log(f"[SLEEP] Cycle complete. Sleeping {REST_BETWEEN_CYCLES}s...")
                    await asyncio.sleep(REST_BETWEEN_CYCLES)

            mongo_client.close()
            break

        except Exception:
            log("[ERROR] worker_loop caught error, retrying in 10s:\n" + traceback.format_exc())
            await asyncio.sleep(10)


async def keep_alive_loop():
    url = os.environ.get("RENDER_EXTERNAL_URL", "https://cinebot-cloner.onrender.com").strip()
    if not url:
        return
    await asyncio.sleep(30)
    while True:
        try:
            proc = await asyncio.create_subprocess_exec(
                "python",
                "-c",
                f"import urllib.request; urllib.request.urlopen({url!r}, timeout=10).read()",
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )
            await asyncio.wait_for(proc.wait(), timeout=15)
        except Exception:
            pass
        await asyncio.sleep(600)


async def start_http_server():
    port = int(os.environ.get("PORT", "10000"))

    async def handle_client(reader, writer):
        try:
            await reader.read(1024)
            body = b"OK"
            writer.write(
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: text/plain\r\n"
                b"Content-Length: 2\r\n"
                b"Connection: close\r\n\r\n"
                + body
            )
            await writer.drain()
        except Exception:
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    server = await asyncio.start_server(handle_client, "0.0.0.0", port)
    log(f"[WEB] Listening on 0.0.0.0:{port}")
    async with server:
        await server.serve_forever()


async def main():
    await asyncio.gather(start_http_server(), worker_loop(), keep_alive_loop())


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception:
        log("[TOP-FATAL]\n" + traceback.format_exc())
        sys.exit(1)
