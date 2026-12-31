import os
import json
import uuid
import hmac
from dataclasses import dataclass
from typing import Dict, Optional

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Query
from fastapi.responses import JSONResponse
from fastapi.middleware.cors import CORSMiddleware

APP_ORIGINS = [
    x.strip() for x in os.getenv(
        "ALLOWED_ORIGINS",
        "https://bypassinggrock3-spec.github.io/ytd/,https://bypassinggrock3-spec.github.io/ytd/,http://localhost:5500"
    ).split(",") if x.strip()
]
PUBLISHER_TOKEN = os.getenv("PUBLISHER_TOKEN", "")
VIEWER_TOKEN = os.getenv("VIEWER_TOKEN", "")
ROOM_NAME = os.getenv("ROOM_NAME", "main")

app = FastAPI(title="Pawsocks Live Stream Signaling", version="1.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=APP_ORIGINS,
    allow_credentials=False,
    allow_methods=["GET"],
    allow_headers=["*"],
)

@dataclass
class Peer:
    websocket: WebSocket
    role: str

rooms: Dict[str, Dict[str, Peer]] = {}

def token_ok(role: str, supplied: str) -> bool:
    expected = PUBLISHER_TOKEN if role == "publisher" else VIEWER_TOKEN
    return bool(expected) and hmac.compare_digest(expected, supplied)

async def send(peer: Optional[Peer], payload: dict):
    if peer is None:
        return
    try:
        await peer.websocket.send_text(json.dumps(payload))
    except Exception:
        pass

@app.get("/")
async def index():
    return {
        "service": "pawsocks-stream",
        "status": "online",
        "websocket": "/ws/{room}?role=publisher|viewer&token=...",
        "health": "/health"
    }

@app.get("/health")
async def health():
    return {"ok": True, "service": "pawsocks-stream"}

@app.get("/status")
async def status():
    peers = rooms.get(ROOM_NAME, {})
    return {
        "room": ROOM_NAME,
        "publisher_online": any(p.role == "publisher" for p in peers.values()),
        "viewers": sum(1 for p in peers.values() if p.role == "viewer")
    }

@app.websocket("/ws/{room}")
async def signaling(
    websocket: WebSocket,
    room: str,
    role: str = Query(...),
    token: str = Query(...)
):
    if role not in ("publisher", "viewer") or not token_ok(role, token):
        await websocket.close(code=1008, reason="Unauthorized")
        return

    if room != ROOM_NAME:
        await websocket.close(code=1008, reason="Unknown room")
        return

    # Browser WebSocket APIs do not allow custom Authorization headers.
    # Tokens are passed as query parameters; use long random values and HTTPS/WSS.
    await websocket.accept()
    peer_id = uuid.uuid4().hex
    peers = rooms.setdefault(room, {})

    if role == "publisher" and any(p.role == "publisher" for p in peers.values()):
        await websocket.close(code=1013, reason="A publisher is already connected")
        return

    peers[peer_id] = Peer(websocket=websocket, role=role)
    try:
        await websocket.send_text(json.dumps({
            "type": "connected",
            "peer_id": peer_id,
            "role": role,
            "room": room
        }))

        if role == "viewer":
            publisher = next((p for p in peers.values() if p.role == "publisher"), None)
            await send(publisher, {"type": "viewer_joined", "peer_id": peer_id})
        else:
            for other_id, other in list(peers.items()):
                if other.role == "viewer":
                    await send(peers.get(peer_id), {
                        "type": "viewer_joined",
                        "peer_id": other_id
                    })

        while True:
            raw = await websocket.receive_text()
            if len(raw) > 256_000:
                await websocket.close(code=1009, reason="Message too large")
                break
            try:
                message = json.loads(raw)
            except json.JSONDecodeError:
                continue

            msg_type = message.get("type")
            if msg_type == "ping":
                await websocket.send_text(json.dumps({"type": "pong"}))
                continue

            target_id = message.get("target")
            if not isinstance(target_id, str):
                continue
            target = peers.get(target_id)
            if target is None:
                continue

            # Only signaling messages are relayed; media does not pass through Render.
            if msg_type not in ("offer", "answer", "ice", "hangup"):
                continue
            await send(target, {
                "type": msg_type,
                "from": peer_id,
                "sdp": message.get("sdp"),
                "candidate": message.get("candidate")
            })

    except WebSocketDisconnect:
        pass
    except Exception:
        pass
    finally:
        peers.pop(peer_id, None)
        if not peers:
            rooms.pop(room, None)
        else:
            for other in list(peers.values()):
                await send(other, {"type": "peer_left", "peer_id": peer_id})
