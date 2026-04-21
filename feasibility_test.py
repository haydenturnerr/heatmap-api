"""heatmap — feasibility test v3 — full pipeline working"""

import os
import time
import json
import asyncio
import logging
import threading
from contextlib import asynccontextmanager
from collections import deque
from typing import Optional

import requests
import websockets
from kickapi import KickAPI
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
import uvicorn


CLIENT_ID = os.getenv("KICK_CLIENT_ID", "")
CLIENT_SECRET = os.getenv("KICK_CLIENT_SECRET", "")
TOP_N = int(os.getenv("TOP_N", "12"))
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL", "30"))
CHAT_WINDOW_SECONDS = 60

KICK_OAUTH_URL = "https://id.kick.com/oauth/token"
KICK_API_BASE = "https://api.kick.com/public/v1"
PUSHER_KEY = "32cbd69e4b950bf97679"
PUSHER_CLUSTER = "us2"
PUSHER_URL = (
    f"wss://ws-{PUSHER_CLUSTER}.pusher.com/app/{PUSHER_KEY}"
    "?protocol=7&client=js&version=7.6.0&flash=false"
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("heatmap")


state = {
    "top_streams": [],
    "chat_velocity_by_slug": {},
    "messages_seen_total": 0,
    "last_updated": None,
    "feasibility": {
        "official_api_ok": False,
        "chatroom_lookup_ok": False,
        "pusher_connected": False,
        "any_message_received": False,
    },
}

token_state = {"access_token": None, "expires_at": 0.0}
chat_log_by_slug: dict[str, deque] = {}
slug_to_chatroom: dict[str, int] = {}
chatroom_to_slug: dict[int, str] = {}

kick_api = KickAPI()


def get_app_token() -> Optional[str]:
    now = time.time()
    if token_state["access_token"] and token_state["expires_at"] > now + 60:
        return token_state["access_token"]
    if not CLIENT_ID or not CLIENT_SECRET:
        log.error("KICK_CLIENT_ID / KICK_CLIENT_SECRET not set")
        return None
    log.info("fetching new app access token")
    try:
        resp = requests.post(KICK_OAUTH_URL, data={
            "grant_type": "client_credentials",
            "client_id": CLIENT_ID,
            "client_secret": CLIENT_SECRET,
        }, timeout=15)
        if resp.status_code != 200:
            log.error(f"token: {resp.status_code} {resp.text[:200]}")
            return None
        data = resp.json()
        token_state["access_token"] = data["access_token"]
        token_state["expires_at"] = now + int(data.get("expires_in", 3600))
        log.info(f"got app token (expires in {data.get('expires_in')}s)")
        return token_state["access_token"]
    except Exception as e:
        log.error(f"token error: {e}")
        return None


def fetch_top_livestreams():
    token = get_app_token()
    if not token:
        return
    try:
        resp = requests.get(
            f"{KICK_API_BASE}/livestreams",
            params={"sort": "viewer_count", "limit": TOP_N},
            headers={"Authorization": f"Bearer {token}"},
            timeout=15,
        )
        if resp.status_code != 200:
            log.error(f"livestreams: {resp.status_code} {resp.text[:200]}")
            return
        data = resp.json()
        streams = data.get("data", [])
        state["top_streams"] = [
            {
                "slug": s.get("slug"),
                "viewer_count": s.get("viewer_count", 0),
                "category": (s.get("category") or {}).get("name"),
            }
            for s in streams
        ]
        state["last_updated"] = int(time.time())
        state["feasibility"]["official_api_ok"] = True
        log.info(f"top {len(state['top_streams'])} streams fetched")
    except Exception as e:
        log.error(f"fetch error: {e}")


def lookup_chatroom_id(slug: str) -> Optional[int]:
    try:
        resp = kick_api.session.get(
            f"https://kick.com/api/v1/channels/{slug}",
            headers=kick_api.headers,
            timeout=15,
        )
        if resp.status_code != 200:
            log.warning(f"chatroom lookup {slug}: HTTP {resp.status_code}")
            return None
        data = resp.json()
        chatroom = data.get("chatroom") or {}
        cid = chatroom.get("id")
        if cid:
            state["feasibility"]["chatroom_lookup_ok"] = True
        return cid
    except Exception as e:
        log.warning(f"chatroom lookup {slug}: {e}")
        return None


async def chat_listener(slugs_to_watch: list[str]):
    for slug in slugs_to_watch:
        cid = lookup_chatroom_id(slug)
        if cid:
            slug_to_chatroom[slug] = cid
            chatroom_to_slug[cid] = slug
            chat_log_by_slug[slug] = deque(maxlen=2000)
            log.info(f"  resolved {slug} -> chatroom_id={cid}")
        else:
            log.warning(f"  could not resolve {slug}")

    if not chatroom_to_slug:
        log.error("no chatrooms resolved — aborting WebSocket")
        return

    while True:
        try:
            log.info(f"connecting to Pusher (watching {len(chatroom_to_slug)} chatrooms)")
            async with websockets.connect(PUSHER_URL, ping_interval=20) as ws:
                state["feasibility"]["pusher_connected"] = True

                first = await asyncio.wait_for(ws.recv(), timeout=10)
                log.info(f"pusher handshake: {first[:120]}")

                for cid, slug in chatroom_to_slug.items():
                    channel_name = f"chatrooms.{cid}.v2"
                    sub = json.dumps({
                        "event": "pusher:subscribe",
                        "data": {"auth": "", "channel": channel_name},
                    })
                    await ws.send(sub)
                    log.info(f"  -> subscribed to {channel_name} ({slug})")
                    await asyncio.sleep(0.05)

                while True:
                    raw = await ws.recv()
                    try:
                        msg = json.loads(raw)
                    except Exception:
                        continue

                    event = msg.get("event", "")
                    channel = msg.get("channel", "")

                    if event == "pusher_internal:subscription_succeeded":
                        log.info(f"  ✓ {channel}")
                    elif "ChatMessage" in event:
                        try:
                            cid = int(channel.split(".")[1])
                            slug = chatroom_to_slug.get(cid)
                            if slug:
                                chat_log_by_slug.setdefault(slug, deque(maxlen=2000)).append(time.time())
                                state["messages_seen_total"] += 1
                                state["feasibility"]["any_message_received"] = True
                                if state["messages_seen_total"] <= 3:
                                    log.info(f"  *** MESSAGE #{state['messages_seen_total']} in {slug}")
                        except (IndexError, ValueError):
                            pass

        except Exception as e:
            log.error(f"WebSocket error: {e} (reconnect in 5s)")
            state["feasibility"]["pusher_connected"] = False
            await asyncio.sleep(5)


def compute_velocities():
    now = time.time()
    cutoff = now - CHAT_WINDOW_SECONDS
    for slug, log_deque in chat_log_by_slug.items():
        recent = [t for t in log_deque if t >= cutoff]
        state["chat_velocity_by_slug"][slug] = round(len(recent) / CHAT_WINDOW_SECONDS, 2)


def heat_loop():
    while True:
        try:
            fetch_top_livestreams()
            compute_velocities()
        except Exception as e:
            log.error(f"heat_loop: {e}")
        time.sleep(POLL_INTERVAL)


@asynccontextmanager
async def lifespan(app: FastAPI):
    fetch_top_livestreams()
    if state["top_streams"]:
        watch = [s["slug"] for s in state["top_streams"][:3]]
        log.info(f"feasibility chat watch list: {watch}")
        loop = asyncio.get_event_loop()
        loop.create_task(chat_listener(watch))
        threading.Thread(target=heat_loop, daemon=True).start()
    else:
        log.error("no top streams — skipping chat listener")
    yield


app = FastAPI(title="heatmap feasibility v3", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["GET"], allow_headers=["*"])


@app.get("/")
def root():
    return {"service": "heatmap feasibility v3", "feasibility": state["feasibility"]}


@app.get("/state")
def get_state():
    return state


if __name__ == "__main__":
    port = int(os.getenv("PORT", "8080"))
    uvicorn.run(app, host="0.0.0.0", port=port)
