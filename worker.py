import os
import re
import asyncio
from datetime import datetime, timezone

try:
    asyncio.get_event_loop()
except RuntimeError:
    asyncio.set_event_loop(asyncio.new_event_loop())
from pyrogram import Client
from pyrogram.errors import FloodWait
from motor.motor_asyncio import AsyncIOMotorClient

# --- Required Environment Variables ---
API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
SESSION_STRING = os.environ["SESSION_STRING"]
TARGET_CHANNEL = int(os.environ["TARGET_CHANNEL_ID"])  # e.g. -1001234567890
MONGO_URI = os.environ["MONGO_URI"]

# --- Optional Environment Variables ---
TARGET_BOT = os.environ.get("TARGET_BOT", "lcineeprobot").lstrip("@")
MONGO_DB = os.environ.get("MONGO_DB", "cinebot_archiver")
DELAY_SECONDS = float(os.environ.get("DELAY_SECONDS", "3.0"))
LOOP_FOREVER = os.environ.get("LOOP_FOREVER", "true").lower() == "true"
REST_BETWEEN_CYCLES = int(os.environ.get("REST_BETWEEN_CYCLES", "1800"))  # 30 min

DEFAULT_QUERIES = [
    "2026", "2025", "2024", "2023", "2022", "2021", "2020",
    "S01", "S02", "S03", "S04", "S05",
    "Hindi", "English", "Tamil", "Telugu", "WEB", "HDRip", "1080p", "720p", "480p",
    "a", "e", "i", "o", "u", "s", "m", "p", "d", "k", "r", "t", "b", "c", "g", "h", "l", "n", "v", "w"
]


def get_queries() -> list[str]:
    custom = os.environ.get("SEARCH_QUERIES", "").strip()
    if custom:
        items = [x.strip() for x in custom.split(",") if x.strip()]
        if items:
            return items
    return DEFAULT_QUERIES


def normalize_text(value: str) -> str:
    return re.sub(r"\s+", " ", (value or "").strip().lower())


def build_pre_key(item) -> str:
    title = normalize_text(getattr(item, "title", "") or "")
    desc = normalize_text(getattr(item, "description", "") or "")
    if title or desc:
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


async def safe_sleep(seconds: float):
    await asyncio.sleep(max(0.5, seconds))


async def process_query(client: Client, query: str, sent_col, state_col):
    print(f"[QUERY] Searching '{query}' on @{TARGET_BOT}...")
    try:
        inline_res = await client.get_inline_bot_results(TARGET_BOT, query=query)
    except FloodWait as fw:
        print(f"[FLOODWAIT] get_inline_bot_results ({query}): sleeping {fw.value + 3}s")
        await safe_sleep(fw.value + 3)
        return
    except Exception as e:
        print(f"[ERROR] get_inline_bot_results ({query}): {e}")
        await safe_sleep(3)
        return

    results = getattr(inline_res, "results", None) or []
    if not results:
        print(f"[INFO] No inline results for '{query}'.")
        return

    print(f"[INFO] Found {len(results)} results for '{query}'.")

    for idx, item in enumerate(results, start=1):
        pre_key = build_pre_key(item)

        if pre_key.startswith("meta:") and await sent_col.find_one({"meta_key": pre_key}):
            print(f"[SKIP-PRE] ({idx}/{len(results)}) Already sent: {pre_key[:80]}")
            continue

        try:
            sent_resp = await client.send_inline_bot_result(
                chat_id="me",
                query_id=inline_res.query_id,
                result_id=item.id,
                hide_via=True,
            )
        except FloodWait as fw:
            print(f"[FLOODWAIT] send_inline_bot_result: sleeping {fw.value + 3}s")
            await safe_sleep(fw.value + 3)
            continue
        except Exception as e:
            print(f"[ERROR] send_inline_bot_result ({idx}): {e}")
            await safe_sleep(2)
            continue

        messages = []
        for upd in getattr(sent_resp, "updates", []) or []:
            msg = getattr(upd, "message", None)
            if msg:
                messages.append(msg)

        if not messages:
            await safe_sleep(1)
            continue

        for msg in messages:
            final_key = build_final_key(item, msg)

            already = await sent_col.find_one({
                "$or": [
                    {"item_key": final_key},
                    {"meta_key": pre_key} if pre_key.startswith("meta:") else {"item_key": final_key},
                ]
            })
            if already:
                print(f"[SKIP-DUP] Already in DB: {final_key[:80]}")
                continue

            try:
                await client.copy_message(
                    chat_id=TARGET_CHANNEL,
                    from_chat_id="me",
                    message_id=msg.id,
                )

                doc = {
                    "item_key": final_key,
                    "meta_key": pre_key if pre_key.startswith("meta:") else None,
                    "query": query,
                    "title": getattr(item, "title", "") or "",
                    "copied_at": datetime.now(timezone.utc),
                }
                await sent_col.update_one(
                    {"item_key": final_key},
                    {"$setOnInsert": doc},
                    upsert=True,
                )
                print(f"[COPIED] ({idx}/{len(results)}) {doc['title'][:65] or final_key[:65]}")
                await safe_sleep(DELAY_SECONDS)

            except FloodWait as fw:
                print(f"[FLOODWAIT] copy_message: sleeping {fw.value + 4}s")
                await safe_sleep(fw.value + 4)
            except Exception as e:
                print(f"[ERROR] copy_message: {e}")
                await safe_sleep(2)

    await state_col.update_one(
        {"_id": "archiver_state"},
        {
            "$set": {
                "last_completed_query": query,
                "updated_at": datetime.now(timezone.utc),
            }
        },
        upsert=True,
    )


async def worker_loop():
    mongo_client = AsyncIOMotorClient(MONGO_URI)
    db = mongo_client[MONGO_DB]
    sent_col = db["sent_files"]
    state_col = db["worker_state"]

    await sent_col.create_index("item_key", unique=True)
    await sent_col.create_index("meta_key")

    queries = get_queries()

    async with app:
        me = await app.get_me()
        print(f"[START] Logged in as {me.first_name} (@{me.username or me.id}) -> Target: {TARGET_CHANNEL}")

        while True:
            state = await state_col.find_one({"_id": "archiver_state"}) or {}
            last_q = state.get("last_completed_query")

            start_idx = 0
            if last_q in queries:
                start_idx = (queries.index(last_q) + 1) % len(queries)

            ordered = queries[start_idx:] + queries[:start_idx]
            print(f"[CYCLE] Starting from index {start_idx} (after '{last_q}'). Total queries: {len(ordered)}")

            for q in ordered:
                await process_query(client=app, query=q, sent_col=sent_col, state_col=state_col)

            print("[CYCLE] All queries completed.")
            if not LOOP_FOREVER:
                break

            print(f"[SLEEP] Resting {REST_BETWEEN_CYCLES}s before next scan cycle...")
            await safe_sleep(REST_BETWEEN_CYCLES)

    mongo_client.close()


async def start_http_server():
    port = int(os.environ.get("PORT", "10000"))

    async def handle_client(reader, writer):
        try:
            await reader.read(1024)
            body = b"OK - Telegram Web Worker Running"
            response = (
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: text/plain; charset=utf-8\r\n"
                + f"Content-Length: {len(body)}\r\n".encode()
                + b"Connection: close\r\n\r\n"
                + body
            )
            writer.write(response)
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
    print(f"[WEB] HTTP server listening on 0.0.0.0:{port}")
    async with server:
        await server.serve_forever()


async def main():
    await asyncio.gather(
        start_http_server(),
        worker_loop(),
    )


if __name__ == "__main__":
    asyncio.run(main())
