import os
import re
import sys
import asyncio
import traceback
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
TARGET_CHANNEL = int(os.environ["TARGET_CHANNEL_ID"])
MONGO_URI = os.environ["MONGO_URI"]

raw_bot = os.environ.get("TARGET_BOT", "Icineeprobot").strip()
TARGET_BOT = raw_bot.replace("https://t.me/", "").replace("http://t.me/", "").lstrip("@").split("/")[0]

MONGO_DB = os.environ.get("MONGO_DB", "cinebot_archiver")
DELAY_SECONDS = float(os.environ.get("DELAY_SECONDS", "3.0"))
LOOP_FOREVER = os.environ.get("LOOP_FOREVER", "true").lower() == "true"
REST_BETWEEN_CYCLES = int(os.environ.get("REST_BETWEEN_CYCLES", "1800"))

DEFAULT_QUERIES = [
    "2026", "2025", "2024", "2023", "S01", "S02", "S03",
    "Hindi", "English", "1080p", "720p", "480p",
    "a", "e", "i", "o", "u", "s", "m", "p", "d", "k", "r", "t", "b", "c"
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


async def process_query(client: Client, query: str, sent_col, state_col):
    log(f"[QUERY] Searching '{query}' on @{TARGET_BOT}...")
    try:
        inline_res = await client.get_inline_bot_results(TARGET_BOT, query=query)
    except FloodWait as fw:
        log(f"[FLOODWAIT] search ({query}): {fw.value + 3}s")
        await asyncio.sleep(fw.value + 3)
        return
    except Exception as e:
        log(f"[ERROR] search ({query}): {repr(e)}")
        await asyncio.sleep(3)
        return

    results = getattr(inline_res, "results", None) or []
    log(f"[INFO] '{query}' -> {len(results)} results")
    if not results:
        return

    for idx, item in enumerate(results, start=1):
        pre_key = build_pre_key(item)
        if pre_key.startswith("meta:") and await sent_col.find_one({"meta_key": pre_key}):
            log(f"[SKIP-PRE] ({idx}/{len(results)}) {pre_key[:65]}")
            continue

        # Send hone se pehle Saved Messages ka last message ID note karein
        last_saved_id = 0
        async for m in client.get_chat_history("me", limit=1):
            last_saved_id = m.id
            break

        try:
            await client.send_inline_bot_result(
                chat_id="me",
                query_id=inline_res.query_id,
                result_id=item.id,
            )
        except FloodWait as fw:
            log(f"[FLOODWAIT] send_inline: {fw.value + 3}s")
            await asyncio.sleep(fw.value + 3)
            continue
        except Exception as e:
            log(f"[ERROR] send_inline ({idx}): {repr(e)}")
            await asyncio.sleep(2)
            continue

        # Saved Messages mein newly arrived message fetch karein
        await asyncio.sleep(1.0)
        new_msg = None
        async for m in client.get_chat_history("me", limit=3):
            if m.id > last_saved_id:
                new_msg = m
                break

        if not new_msg:
            log(f"[WARN] ({idx}/{len(results)}) Saved Messages me naya msg nahi mila.")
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
            # Saved Messages se bina forward tag ke Target Channel mein copy
            await client.copy_message(
                chat_id=TARGET_CHANNEL,
                from_chat_id="me",
                message_id=new_msg.id,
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
            log(f"[COPIED] ({idx}/{len(results)}) msg_id={new_msg.id} -> Channel")
            await asyncio.sleep(DELAY_SECONDS)

        except FloodWait as fw:
            log(f"[FLOODWAIT] copy_message: {fw.value + 4}s")
            await asyncio.sleep(fw.value + 4)
        except Exception as e:
            log(f"[ERROR] copy_message: {repr(e)}")
            await asyncio.sleep(2)

    await state_col.update_one(
        {"_id": "archiver_state"},
        {"$set": {"last_completed_query": query, "updated_at": datetime.now(timezone.utc)}},
        upsert=True,
    )


async def worker_loop():
    try:
        mongo_client = AsyncIOMotorClient(MONGO_URI, serverSelectionTimeoutMS=10000)
        db = mongo_client[MONGO_DB]
        sent_col = db["sent_files"]
        state_col = db["worker_state"]
        await sent_col.create_index("item_key", unique=True)
        await sent_col.create_index("meta_key")

        queries = get_queries()

        async with app:
            me = await app.get_me()
            target_chat = await app.get_chat(TARGET_CHANNEL)
            log(f"[START] User: {me.first_name} -> Channel: {target_chat.title} ({target_chat.id})")

            while True:
                state = await state_col.find_one({"_id": "archiver_state"}) or {}
                last_q = state.get("last_completed_query")
                start_idx = (queries.index(last_q) + 1) % len(queries) if last_q in queries else 0
                ordered = queries[start_idx:] + queries[:start_idx]

                for q in ordered:
                    await process_query(app, q, sent_col, state_col)

                if not LOOP_FOREVER:
                    break
                await asyncio.sleep(REST_BETWEEN_CYCLES)

    except Exception:
        log("[FATAL] worker_loop crashed:\n" + traceback.format_exc())


async def start_http_server():
    port = int(os.environ.get("PORT", "10000"))

    async def handle_client(reader, writer):
        try:
            await reader.read(1024)
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK")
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
    await asyncio.gather(start_http_server(), worker_loop())


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception:
        log("[TOP-FATAL]\n" + traceback.format_exc())
        sys.exit(1)
        
