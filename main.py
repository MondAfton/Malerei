import os, re, secrets, string, time
from dataclasses import dataclass, field
from typing import Any
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

app = FastAPI(title="Malerei Realtime API", version="2.0.0")
origins = [x.strip() for x in os.getenv("ALLOWED_ORIGINS", "*").split(",") if x.strip()]
app.add_middleware(CORSMiddleware, allow_origins=origins, allow_credentials=False, allow_methods=["GET", "POST"], allow_headers=["*"])

@dataclass
class Room:
    room_id: str
    code: str
    created_at: float = field(default_factory=time.time)
    sockets: set = field(default_factory=set)
    strokes: list[dict[str, Any]] = field(default_factory=list)
    background: str = "#ffffff"

rooms: dict[str, Room] = {}

class JoinRequest(BaseModel):
    code: str = Field(min_length=6, max_length=12)

class Event(BaseModel):
    type: str
    data: dict[str, Any] = Field(default_factory=dict)

ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
def new_code() -> str:
    return "".join(secrets.choice(ALPHABET) for _ in range(8))

def room_by_credentials(room_id: str, code: str) -> Room:
    room = rooms.get(room_id)
    if not room or not secrets.compare_digest(room.code, code.upper()):
        raise HTTPException(status_code=404, detail="房間不存在或邀請碼錯誤")
    return room

@app.get("/")
def health():
    return {"service": "Malerei Realtime API", "status": "ok"}

@app.post("/api/rooms")
def create_room():
    # In-memory prototype: keep a modest room cap and expire idle rooms after 12 hours.
    now = time.time()
    for rid in list(rooms):
        room = rooms[rid]
        if not room.sockets and now - room.created_at > 43200:
            del rooms[rid]
    if len(rooms) >= 200:
        raise HTTPException(status_code=503, detail="目前房間較多，請稍後再試")
    room_id = secrets.token_urlsafe(7).replace("-", "").replace("_", "")[:10]
    while room_id in rooms:
        room_id = secrets.token_urlsafe(7)[:10]
    room = Room(room_id=room_id, code=new_code())
    rooms[room_id] = room
    return {"room_id": room.room_id, "invite_code": room.code}

@app.post("/api/rooms/join")
def join_room(req: JoinRequest):
    code = req.code.strip().upper()
    for room in rooms.values():
        if secrets.compare_digest(room.code, code):
            return {"room_id": room.room_id, "invite_code": room.code}
    raise HTTPException(status_code=404, detail="找不到這個房間，請確認邀請碼是否正確")

@app.websocket("/ws/{room_id}")
async def room_socket(ws: WebSocket, room_id: str):
    code = ws.query_params.get("code", "").upper()
    room = rooms.get(room_id)
    if not room or not code or not secrets.compare_digest(room.code, code):
        await ws.close(code=4404, reason="Room not found or invalid invite code")
        return
    await ws.accept()
    room.sockets.add(ws)
    await ws.send_json({"type": "state", "data": {"background": room.background, "strokes": room.strokes, "online": len(room.sockets)}})
    for peer in list(room.sockets):
        if peer is not ws:
            try: await peer.send_json({"type": "presence", "data": {"online": len(room.sockets)}})
            except Exception: pass
    try:
        while True:
            message = await ws.receive_json()
            kind = message.get("type")
            data = message.get("data", {})
            if kind == "stroke":
                points = data.get("points", [])
                if not isinstance(points, list) or not points or len(points) > 2500:
                    continue
                clean = {
                    "id": str(data.get("id", ""))[:80],
                    "client_id": str(data.get("client_id", ""))[:80],
                    "color": str(data.get("color", "#30213f"))[:20],
                    "width": max(0.001, min(float(data.get("width", 0.006)), 0.08)),
                    "opacity": max(0.05, min(float(data.get("opacity", 1)), 1)),
                    "erase": bool(data.get("erase", False)),
                    "points": [{"x": max(0, min(float(p.get("x", 0)), 1)), "y": max(0, min(float(p.get("y", 0)), 1))} for p in points if isinstance(p, dict)]
                }
                if not clean["points"]: continue
                room.strokes.append(clean)
                if len(room.strokes) > 3000: room.strokes = room.strokes[-3000:]
                outgoing = {"type": "stroke", "data": clean}
            elif kind == "clear":
                room.strokes.clear()
                outgoing = {"type": "clear", "data": {}}
            elif kind == "background":
                bg = str(data.get("color", "#ffffff"))
                if not re.fullmatch(r"#[0-9a-fA-F]{6}", bg): continue
                room.background = bg
                outgoing = {"type": "background", "data": {"color": bg}}
            elif kind == "undo":
                client_id = str(data.get("client_id", ""))[:80]
                for i in range(len(room.strokes)-1, -1, -1):
                    if room.strokes[i].get("client_id") == client_id:
                        room.strokes.pop(i); break
                outgoing = {"type": "redraw", "data": {"background": room.background, "strokes": room.strokes}}
            else:
                continue
            dead = []
            for peer in list(room.sockets):
                try: await peer.send_json(outgoing)
                except Exception: dead.append(peer)
            for peer in dead: room.sockets.discard(peer)
    except WebSocketDisconnect:
        pass
    except Exception:
        pass
    finally:
        room.sockets.discard(ws)
        for peer in list(room.sockets):
            try: await peer.send_json({"type": "presence", "data": {"online": len(room.sockets)}})
            except Exception: pass
