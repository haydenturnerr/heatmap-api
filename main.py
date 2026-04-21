"""
heatmap — backend v1

Tracks the top 12 Kick streams by viewer count. For each one:
- monitors chat velocity via Pusher WebSocket
- tracks rolling 5-min viewer-count history
- counts gift-sub bursts in last 5 mins
- computes a heat score (0-100) combining chat / growth / gifts
- flags "surging" streams when heat jumps >= 30% in one update

Exposes /state for the frontend to poll every 5s.
"""

import os
import math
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
SCORE_INTERVAL = int(os.getenv("SCORE_INTERVAL", "10"))
CHAT_WINDOW = 60
GROWTH_WINDOW = 300
GIFT_WINDOW = 300
SURGE_THRESHOLD = 30

KICK_OAUTH_URL = "https://id.kick.com/oauth/token"
KICK_API_BASE = "https://api.kick.com/public/v1"
PUSHER_KEY = "32cbd69e4b950bf97679"
PUSHER_URL = (
    f"wss://ws-us2.pusher.com/app/{PUSHER_KEY}"
    "?protocol=7&client=js&version=7.6.0&flash=false"
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("heatmap")


state = {
    "streams": [],
    "ticker_events": deque(maxlen=50),
    "last_updated": None,
    "total_viewers": 0,
}

token_state = {"access_token": None, "expires_at": 0.0}
channel_data: dict[str, dict] = {}
chatroom_to_slug: dict[int, str] = {}
previous_scores: dict[str, float] = {}

kick_api = KickAPI()
pusher_ws: Optional[websockets.WebSocketClientProtocol] = None


def get_app_token() -> Optional[str]:
    now = time.time()
    if token_state["access_token"] and token_state["expires_at"] > now + 60:
        return token_state["access_token"]
    if not CLIENT_ID or not CLIENT_SECRET:
        log.error("KICK_CLIENT_ID / KICK_CLIENT_SECRET not set")
        return None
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
        return token_state["access_token"]
    except Exception as e:
        log.error(f"token error: {e}")
        return None


def lookup_channel_info(slug: str) -> Optional[dict]:
    try:
        resp = kick_api.session.get(
            f"https://kick.com/api/v1/channels/{slug}",
            headers=kick_api.headers,
            timeout=15,
        )
        if resp.status_code != 200:
            log.warning(f"channel lookup {slug}: HTTP {resp.status_code}")
            return None
        return resp.json()
    except Exception as e:
        log.warning(f"channel lookup {slug}: {e}")
        return None


def fetch_top_livestreams() -> list[dict]:
    token = get_app_token()
    if not token:
        return []
    try:
        resp = requests.get(
            f"{KICK_API_BASE}/livestreams",
            params={"sort": "viewer_count", "limit": TOP_N},
            headers={"Authorization": f"Bearer {token}"},
            timeout=15,
        )
        if resp.status_code != 200:
            log.error(f"livestreams: {resp.status_code} {resp.text[:200]}")
            return []
        return resp.json().get("data", [])
    except Exception as e:
        log.error(f"fetch error: {e}")
        return []


def ensure_channel_tracked(slug: str, initial_viewers: int):
    if slug not in channel_data:
        info = lookup_channel_info(slug)
        if not info:
            return False
        chatroom = info.get("chatroom") or {}
        cid = chatroom.get("id")
        if not cid:
            return False
        user = info.get("user") or {}
        channel_data[slug] = {
            "slug": slug,
            "chatroom_id": cid,
            "avatar": user.get("profile_pic"),
            "username": user.get("username", slug),
            "chat_timestamps": deque(maxlen=3000),
            "viewer_history": deque(maxlen=60),
            "gift_timestamps": deque(maxlen=200),
            "last_seen_viewers": initial_viewers,
        }
        chatroom_to_slug[cid] = slug
        log.info(f"tracking {slug} (chatroom_id={cid})")
    return True


async def subscribe_chatroom(cid: int, slug: str):
    if pusher_ws is None:
        return
    try:
        sub = json.dumps({
            "event": "pusher:subscribe",
            "data": {"auth": "", "channel": f"chatrooms.{cid}.v2"},
        })
        await pusher_ws.send(sub)
        log.info(f"  -> subscribed {slug} (chatrooms.{cid}.v2)")
    except Exception as e:
        log.warning(f"subscribe error {slug}: {e}")


async def chat_listener():
    global pusher_ws
    while True:
        try:
            log.info("connecting to Pusher")
            async with websockets.connect(PUSHER_URL, ping_interval=20) as ws:
                pusher_ws = ws
                first = await asyncio.wait_for(ws.recv(), timeout=10)
                log.info(f"pusher handshake: {first[:100]}")

                for slug, data in channel_data.items():
                    await subscribe_chatroom(data["chatroom_id"], slug)
                    await asyncio.sleep(0.05)

                while True:
                    raw = await ws.recv()
                    try:
                        msg = json.loads(raw)
                    except Exception:
                        continue
                    event = msg.get("event", "")
                    channel = msg.get("channel", "")
                    if "ChatMessage" in event:
                        try:
                            cid = int(channel.split(".")[1])
                            slug = chatroom_to_slug.get(cid)
                            if slug and slug in channel_data:
                                channel_data[slug]["chat_timestamps"].append(time.time())
                        except (IndexError, ValueError):
                            pass
                    elif "GiftedSubscriptions" in event or "SubscriptionEvent" in event:
                        try:
                            cid = int(channel.split(".")[1])
                            slug = chatroom_to_slug.get(cid)
                            if slug and slug in channel_data:
                                channel_data[slug]["gift_timestamps"].append(time.time())
                                _push_event(f"{slug} gift sub bomb")
                        except (IndexError, ValueError):
                            pass
        except Exception as e:
            log.error(f"WebSocket error: {e} (reconnect in 5s)")
            pusher_ws = None
            await asyncio.sleep(5)


def _push_event(text: str):
    state["ticker_events"].append({"t": int(time.time()), "text": text})


def compute_chat_score(slug: str, viewers: int) -> float:
    now = time.time()
    cutoff = now - CHAT_WINDOW
    timestamps = channel_data[slug]["chat_timestamps"]
    recent = sum(1 for t in timestamps if t >= cutoff)
    velocity = recent / CHAT_WINDOW
    if viewers <= 0:
        return 0.0
    normalized = (velocity / math.sqrt(viewers)) * 500
    return min(100.0, normalized)


def compute_growth_score(slug: str, current_viewers: int) -> float:
    history = channel_data[slug]["viewer_history"]
    now = time.time()
    cutoff = now - GROWTH_WINDOW
    relevant = [(t, v) for (t, v) in history if t >= cutoff]
    if len(relevant) < 2:
        return 0.0
    oldest_viewers = relevant[0][1]
    if oldest_viewers <= 0:
        return 0.0
    growth_pct = ((current_viewers - oldest_viewers) / oldest_viewers) * 100
    if growth_pct <= 0:
        return 0.0
    return min(100.0, growth_pct * 5)


def compute_gift_score(slug: str) -> float:
    now = time.time()
    cutoff = now - GIFT_WINDOW
    gifts = channel_data[slug]["gift_timestamps"]
    recent = sum(1 for t in gifts if t >= cutoff)
    return min(100.0, recent * 10)


def compute_velocity(slug: str) -> float:
    now = time.time()
    cutoff = now - CHAT_WINDOW
    timestamps = channel_data[slug]["chat_timestamps"]
    recent = sum(1 for t in timestamps if t >= cutoff)
    return round(recent / CHAT_WINDOW, 2)


def scoring_loop():
    while True:
        try:
            raw_streams = fetch_top_livestreams()
            if not raw_streams:
                time.sleep(POLL_INTERVAL)
                continue

            current_slugs = set()
            for s in raw_streams:
                slug = s.get("slug")
                if not slug:
                    continue
                current_slugs.add(slug)
                viewers = s.get("viewer_count", 0)
                ensure_channel_tracked(slug, viewers)
                if slug in channel_data:
                    channel_data[slug]["viewer_history"].append((time.time(), viewers))
                    channel_data[slug]["last_seen_viewers"] = viewers

            gone = set(channel_data.keys()) - current_slugs
            for slug in gone:
                if len(channel_data[slug]["viewer_history"]) > 0:
                    last = channel_data[slug]["viewer_history"][-1][0]
                    if time.time() - last > 600:
                        cid = channel_data[slug]["chatroom_id"]
                        chatroom_to_slug.pop(cid, None)
                        channel_data.pop(slug, None)
                        log.info(f"dropped {slug} (offline 10min+)")

            streams_out = []
            total_viewers = 0
            for s in raw_streams:
                slug = s.get("slug")
                if slug not in channel_data:
                    continue
                viewers = s.get("viewer_count", 0)
                total_viewers += viewers

                chat_score = compute_chat_score(slug, viewers)
                growth_score = compute_growth_score(slug, viewers)
                gift_score = compute_gift_score(slug)
                heat = (chat_score * 0.5) + (growth_score * 0.3) + (gift_score * 0.2)

                prev = previous_scores.get(slug, heat)
                surging = False
                if prev > 0 and (heat - prev) / max(prev, 1) * 100 >= SURGE_THRESHOLD and heat >= 50:
                    surging = True
                    _push_event(f"{slug} SURGING — chat {compute_velocity(slug)} msg/s")
                previous_scores[slug] = heat

                streams_out.append({
                    "slug": slug,
                    "username": channel_data[slug]["username"],
                    "avatar": channel_data[slug]["avatar"],
                    "viewer_count": viewers,
                    "category": (s.get("category") or {}).get("name"),
                    "title": (s.get("stream_title") or "")[:80],
                    "thumbnail": s.get("thumbnail"),
                    "chat_velocity": compute_velocity(slug),
                    "heat": round(heat, 1),
                    "chat_score": round(chat_score, 1),
                    "growth_score": round(growth_score, 1),
                    "gift_score": round(gift_score, 1),
                    "surging": surging,
                })

            streams_out.sort(key=lambda x: x["heat"], reverse=True)
            state["streams"] = streams_out
            state["total_viewers"] = total_viewers
            state["last_updated"] = int(time.time())
        except Exception as e:
            log.error(f"scoring_loop error: {e}")
        time.sleep(SCORE_INTERVAL)


async def resubscribe_new_channels_loop():
    known = set()
    while True:
        await asyncio.sleep(15)
        try:
            current = set(channel_data.keys())
            new = current - known
            if pusher_ws and new:
                for slug in new:
                    await subscribe_chatroom(channel_data[slug]["chatroom_id"], slug)
            known = current
        except Exception as e:
            log.warning(f"resubscribe loop: {e}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    raw = fetch_top_livestreams()
    for s in raw:
        slug = s.get("slug")
        if slug:
            ensure_channel_tracked(slug, s.get("viewer_count", 0))
    log.info(f"initial tracking: {len(channel_data)} channels")

    threading.Thread(target=scoring_loop, daemon=True).start()
    loop = asyncio.get_event_loop()
    loop.create_task(chat_listener())
    loop.create_task(resubscribe_new_channels_loop())

    yield


app = FastAPI(title="heatmap v1", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["GET"], allow_headers=["*"])


@app.get("/")
def root():
    return {"service": "heatmap v1", "streams_tracked": len(channel_data)}


@app.get("/state")
def get_state():
    return {
        "streams": state["streams"],
        "total_viewers": state["total_viewers"],
        "ticker": list(state["ticker_events"])[-10:],
        "last_updated": state["last_updated"],
    }


@app.get("/health")
def health():
    return {
        "ok": True,
        "tracked": len(channel_data),
        "pusher_connected": pusher_ws is not None,
        "last_updated": state["last_updated"],
    }


if __name__ == "__main__":
    port = int(os.getenv("PORT", "8080"))
    uvicorn.run(app, host="0.0.0.0", port=port)
