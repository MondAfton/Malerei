from __future__ import annotations

import asyncio
import copy
import secrets
import string
import time
from dataclasses import dataclass, field
from typing import Any

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

APP_VERSION = "4.3.0"
CANVAS_WIDTH = 1414
CANVAS_HEIGHT = 1000  # A4 landscape ratio (approximately 297:210)
ROOM_TTL = 6 * 60 * 60
MAX_ROOMS = 250
MAX_PEOPLE = 12
MAX_CANVASES = 24
MAX_NAME = 24
MAX_ROOM_NAME = 36
MAX_EVENTS = 3000
MAX_IMAGE_CHARS = 5_500_000
MAX_HISTORY = 60

app = FastAPI(title="Malerei Realtime API", version=APP_VERSION)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"], allow_credentials=False,
    allow_methods=["GET", "POST", "OPTIONS"], allow_headers=["*"],
)
rooms: dict[str, "Room"] = {}


def clean_text(value: Any, limit: int, fallback: str) -> str:
    value = "".join(ch for ch in str(value).strip() if ch.isprintable())
    return value[:limit] or fallback


def new_layer(name: str = "共用圖層") -> dict[str, Any]:
    return {
        "id": secrets.token_urlsafe(10), "name": name,
        "scope": "shared", "owner": "shared", "opacity": 1.0,
        "blend": "source-over", "visible": True, "alphaLock": False,
        "locked": False, "x": 0, "y": 0, "scale": 1,
        "rotation": 0, "flipX": 1, "flipY": 1, "data": None,
    }


def new_canvas(name: str) -> dict[str, Any]:
    return {
        "id": secrets.token_urlsafe(10),
        "name": clean_text(name, 36, "未命名畫布"),
        "width": CANVAS_WIDTH,
        "height": CANVAS_HEIGHT,
        "layers": [new_layer()],
        "events": [],
    }


@dataclass
class Room:
    id: str
    code: str
    name: str
    created: float = field(default_factory=time.time)
    clients: dict[WebSocket, dict[str, str]] = field(default_factory=dict)
    canvases: list[dict[str, Any]] = field(default_factory=list)
    history: list[dict[str, Any]] = field(default_factory=list)
    redo_history: list[dict[str, Any]] = field(default_factory=list)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def room_info(self) -> dict[str, Any]:
        return {
            "id": self.id, "name": self.name,
            "people": len(self.clients), "capacity": MAX_PEOPLE,
            "canvas_count": len(self.canvases), "created": int(self.created),
        }


def cleanup() -> None:
    now = time.time()
    for rid, room in list(rooms.items()):
        if not room.clients and now - room.created > ROOM_TTL:
            rooms.pop(rid, None)


def find_canvas(room: Room, canvas_id: Any) -> dict[str, Any] | None:
    if not room.canvases:
        return None
    if canvas_id:
        found = next((item for item in room.canvases if item["id"] == str(canvas_id)), None)
        if found:
            return found
    return room.canvases[0]


def public_layer(layer: dict[str, Any], client_id: str) -> bool:
    return not (layer.get("scope") == "personal" and layer.get("owner") != client_id)


def public_canvas(canvas: dict[str, Any], client_id: str) -> dict[str, Any]:
    visible_layers = [copy.deepcopy(layer) for layer in canvas["layers"] if public_layer(layer, client_id)]
    visible_ids = {layer["id"] for layer in visible_layers}
    events = [copy.deepcopy(event) for event in canvas["events"] if event.get("layer_id") in visible_ids]
    return {
        "id": canvas["id"], "name": canvas["name"],
        "width": canvas["width"], "height": canvas["height"],
        "layers": visible_layers, "events": events,
    }


def capture_state(room: Room) -> dict[str, Any]:
    # Strings containing PNG data are immutable; deepcopy preserves correctness
    # while allowing the history to restore every canvas and every layer.
    return {"canvases": copy.deepcopy(room.canvases)}


def push_history(room: Room) -> None:
    room.history.append(capture_state(room))
    if len(room.history) > MAX_HISTORY:
        del room.history[:-MAX_HISTORY]
    room.redo_history.clear()


def restore_state(room: Room, state: dict[str, Any]) -> None:
    room.canvases = copy.deepcopy(state["canvases"])


class CreateRoom(BaseModel):
    nickname: str = Field(min_length=1, max_length=MAX_NAME)
    name: str = Field(min_length=1, max_length=MAX_ROOM_NAME)


class JoinRoom(BaseModel):
    code: str = Field(min_length=4, max_length=12)


@app.get("/")
async def root():
    return {"status": "ok", "app": "Malerei", "version": APP_VERSION}


@app.get("/health")
async def health():
    return {"status": "ok", "version": APP_VERSION, "rooms": len(rooms)}


@app.post("/api/rooms")
async def create_room(data: CreateRoom):
    cleanup()
    if len(rooms) >= MAX_ROOMS:
        raise HTTPException(503, "目前房間數量已滿，請稍後再試。")
    rid = secrets.token_urlsafe(9).replace("-", "").replace("_", "")[:12]
    code = "".join(secrets.choice(string.ascii_uppercase + string.digits) for _ in range(8))
    name = clean_text(data.name, MAX_ROOM_NAME, "未命名房間")
    room = Room(rid, code, name)
    room.canvases = [new_canvas("畫布 1")]
    rooms[rid] = room
    return {"room_id": rid, "code": code, "name": name}


@app.post("/api/rooms/join")
async def join_by_code(data: JoinRoom):
    code = data.code.strip().upper()
    for room in rooms.values():
        if secrets.compare_digest(room.code, code):
            return {"room_id": room.id, "code": room.code, "name": room.name}
    raise HTTPException(404, "找不到這個邀請碼，房間可能已關閉。")


async def send_event(
    room: Room,
    event: dict[str, Any],
    exclude: WebSocket | None = None,
    owner_only: str | None = None,
) -> None:
    dead = []
    for sock, meta in list(room.clients.items()):
        if sock is exclude:
            continue
        if owner_only and meta["client_id"] != owner_only:
            continue
        try:
            await sock.send_json(event)
        except Exception:
            dead.append(sock)
    for sock in dead:
        room.clients.pop(sock, None)


async def send_history_status(room: Room) -> None:
    await send_event(room, {
        "type": "history_status",
        "can_undo": bool(room.history),
        "can_redo": bool(room.redo_history),
    })


async def broadcast_room_state(room: Room) -> None:
    dead = []
    for sock, meta in list(room.clients.items()):
        cid = meta["client_id"]
        payload = {
            "type": "room_state",
            "canvases": [public_canvas(canvas, cid) for canvas in room.canvases],
            "can_undo": bool(room.history),
            "can_redo": bool(room.redo_history),
            "room": room.room_info(),
        }
        try:
            await sock.send_json(payload)
        except Exception:
            dead.append(sock)
    for sock in dead:
        room.clients.pop(sock, None)


@app.websocket("/ws/{room_id}")
async def websocket_room(
    ws: WebSocket, room_id: str,
    code: str, nickname: str, client_id: str,
):
    room = rooms.get(room_id)
    if not room or not secrets.compare_digest(room.code, code.strip().upper()):
        await ws.close(code=4404, reason="Room not found")
        return
    nick = clean_text(nickname, MAX_NAME, "訪客")
    cid = clean_text(client_id, 80, "guest")
    await ws.accept()

    async with room.lock:
        if len(room.clients) >= MAX_PEOPLE:
            await ws.send_json({"type": "error", "message": f"房間已滿（最多 {MAX_PEOPLE} 人）。"})
            await ws.close(code=4429)
            return
        room.clients[ws] = {"nickname": nick, "client_id": cid}
        await ws.send_json({
            "type": "init",
            "canvases": [public_canvas(canvas, cid) for canvas in room.canvases],
            "users": [meta["nickname"] for meta in room.clients.values()],
            "room": room.room_info(),
            "can_undo": bool(room.history),
            "can_redo": bool(room.redo_history),
        })
        await send_event(room, {"type": "users", "users": [m["nickname"] for m in room.clients.values()]}, exclude=ws)

    try:
        while True:
            data = await ws.receive_json()
            if not isinstance(data, dict):
                continue
            kind = data.get("type")

            async with room.lock:
                if kind == "canvas_create":
                    if len(room.canvases) >= MAX_CANVASES:
                        await ws.send_json({"type": "error", "message": f"同一房間最多建立 {MAX_CANVASES} 張畫布。"})
                        continue
                    name = clean_text(data.get("name", ""), 36, f"畫布 {len(room.canvases) + 1}")
                    push_history(room)
                    canvas = new_canvas(name)
                    room.canvases.append(canvas)
                    await send_event(room, {
                        "type": "canvas_created",
                        "canvas": public_canvas(canvas, cid),
                        "created_by": cid,
                        "can_undo": True,
                        "can_redo": False,
                    })
                    await send_history_status(room)
                    continue

                if kind == "undo":
                    if not room.history:
                        await send_history_status(room)
                        continue
                    room.redo_history.append(capture_state(room))
                    if len(room.redo_history) > MAX_HISTORY:
                        del room.redo_history[:-MAX_HISTORY]
                    restore_state(room, room.history.pop())
                    await broadcast_room_state(room)
                    continue

                if kind == "redo":
                    if not room.redo_history:
                        await send_history_status(room)
                        continue
                    room.history.append(capture_state(room))
                    if len(room.history) > MAX_HISTORY:
                        del room.history[:-MAX_HISTORY]
                    restore_state(room, room.redo_history.pop())
                    await broadcast_room_state(room)
                    continue

                canvas = find_canvas(room, data.get("canvas_id"))
                if canvas is None:
                    continue
                layers = canvas["layers"]
                events = canvas["events"]

                if kind == "layer_add":
                    raw = data.get("layer")
                    if not isinstance(raw, dict):
                        continue
                    scope = "personal" if raw.get("scope") == "personal" else "shared"
                    layer = {
                        "id": clean_text(raw.get("id", ""), 80, ""),
                        "name": clean_text(raw.get("name", ""), 40, "圖層"),
                        "scope": scope, "owner": cid if scope == "personal" else "shared",
                        "opacity": 1.0, "blend": "source-over", "visible": True,
                        "alphaLock": False, "locked": False, "x": 0, "y": 0,
                        "scale": 1, "rotation": 0, "flipX": 1, "flipY": 1, "data": None,
                    }
                    if not layer["id"] or any(item["id"] == layer["id"] for item in layers):
                        continue
                    push_history(room)
                    layers.append(layer)
                    await send_event(room, {"type": "layer_add", "canvas_id": canvas["id"], "layer": layer}, owner_only=cid if scope == "personal" else None)
                    await send_history_status(room)

                elif kind == "layer_update":
                    lid = str(data.get("layer_id", ""))
                    patch = data.get("patch")
                    layer = next((item for item in layers if item["id"] == lid), None)
                    if not layer or not isinstance(patch, dict):
                        continue
                    if layer["scope"] == "personal" and layer["owner"] != cid:
                        continue
                    allowed = {"name", "opacity", "blend", "visible", "alphaLock", "locked", "x", "y", "scale", "rotation", "flipX", "flipY"}
                    clean = {key: value for key, value in patch.items() if key in allowed}
                    if "name" in clean:
                        clean["name"] = clean_text(clean["name"], 40, "圖層")
                    if "opacity" in clean:
                        clean["opacity"] = max(0, min(1, float(clean["opacity"])))
                    if "blend" in clean and clean["blend"] not in {"source-over", "multiply", "screen", "overlay", "darken", "lighten", "color-dodge", "soft-light", "difference"}:
                        clean["blend"] = "source-over"
                    for key, low, high in [("x", -100, 100), ("y", -100, 100), ("scale", .1, 3), ("rotation", -180, 180)]:
                        if key in clean:
                            clean[key] = max(low, min(high, float(clean[key])))
                    for key in ("visible", "alphaLock", "locked"):
                        if key in clean:
                            clean[key] = bool(clean[key])
                    for key in ("flipX", "flipY"):
                        if key in clean:
                            clean[key] = -1 if float(clean[key]) < 0 else 1
                    if not clean or all(layer.get(key) == value for key, value in clean.items()):
                        continue
                    push_history(room)
                    layer.update(clean)
                    await send_event(room, {"type": "layer_update", "canvas_id": canvas["id"], "layer_id": lid, "patch": clean}, owner_only=layer["owner"] if layer["scope"] == "personal" else None)
                    await send_history_status(room)

                elif kind == "layer_delete":
                    lid = str(data.get("layer_id", ""))
                    layer = next((item for item in layers if item["id"] == lid), None)
                    if not layer or (layer["scope"] == "personal" and layer["owner"] != cid):
                        continue
                    push_history(room)
                    layers.remove(layer)
                    canvas["events"] = [event for event in events if event.get("layer_id") != lid]
                    await send_event(room, {"type": "layer_delete", "canvas_id": canvas["id"], "layer_id": lid}, owner_only=layer["owner"] if layer["scope"] == "personal" else None)
                    await send_history_status(room)

                elif kind == "layer_order":
                    order = data.get("order", [])
                    if not isinstance(order, list):
                        continue
                    movable = [layer for layer in layers if layer["scope"] == "shared" or layer["owner"] == cid]
                    by_id = {layer["id"]: layer for layer in movable}
                    arranged = [by_id[item] for item in order if item in by_id]
                    arranged += [layer for layer in movable if layer["id"] not in {item["id"] for item in arranged}]
                    other = [layer for layer in layers if layer not in movable]
                    new_layers = other + arranged
                    if [item["id"] for item in new_layers] == [item["id"] for item in layers]:
                        continue
                    push_history(room)
                    canvas["layers"] = new_layers
                    await send_event(room, {"type": "layer_order", "canvas_id": canvas["id"], "order": [item["id"] for item in arranged]})
                    await send_history_status(room)

                elif kind == "stroke":
                    lid = str(data.get("layer_id", ""))
                    layer = next((item for item in layers if item["id"] == lid), None)
                    if not layer or layer.get("locked") or (layer["scope"] == "personal" and layer["owner"] != cid):
                        continue
                    points = data.get("points", [])
                    if not isinstance(points, list) or not points or len(points) > 500:
                        continue
                    safe = {
                        "type": "stroke", "canvas_id": canvas["id"], "layer_id": lid,
                        "user": nick, "client_id": cid,
                        "color": str(data.get("color", "#24202d"))[:20],
                        "size": max(1, min(40, float(data.get("size", 4)))),
                        "tool": "eraser" if data.get("tool") == "eraser" else "pen",
                        "brush": data.get("brush") if data.get("brush") in {"round", "pencil", "marker", "highlighter", "spray"} else "round",
                        "points": [],
                    }
                    valid = True
                    for point in points:
                        try:
                            x, y = float(point["x"]), float(point["y"])
                        except (TypeError, KeyError, ValueError):
                            valid = False
                            break
                        if not 0 <= x <= 1 or not 0 <= y <= 1:
                            valid = False
                            break
                        safe["points"].append({"x": x, "y": y})
                    if not valid:
                        continue
                    push_history(room)
                    events.append(safe)
                    if len(events) > MAX_EVENTS:
                        del events[:-MAX_EVENTS]
                    await send_event(room, safe, exclude=ws, owner_only=layer["owner"] if layer["scope"] == "personal" else None)
                    await send_history_status(room)

                elif kind == "layer_snapshot":
                    lid = str(data.get("layer_id", ""))
                    raw = data.get("data", "")
                    layer = next((item for item in layers if item["id"] == lid), None)
                    if not layer or (layer["scope"] == "personal" and layer["owner"] != cid):
                        continue
                    if not isinstance(raw, str) or len(raw) > MAX_IMAGE_CHARS or not raw.startswith("data:image/png;base64,"):
                        continue
                    if layer.get("data") == raw and not any(event.get("layer_id") == lid for event in events):
                        continue
                    push_history(room)
                    layer["data"] = raw
                    canvas["events"] = [event for event in events if event.get("layer_id") != lid]
                    await send_event(room, {"type": "layer_snapshot", "canvas_id": canvas["id"], "layer_id": lid, "data": raw}, owner_only=layer["owner"] if layer["scope"] == "personal" else None)
                    await send_history_status(room)

                elif kind == "layer_merge":
                    source_id = str(data.get("source_layer_id", ""))
                    target_id = str(data.get("target_layer_id", ""))
                    raw = data.get("data", "")
                    source = next((item for item in layers if item["id"] == source_id), None)
                    target = next((item for item in layers if item["id"] == target_id), None)
                    if not source or not target or source is target:
                        continue
                    source_index, target_index = layers.index(source), layers.index(target)
                    if source_index != target_index + 1:
                        continue
                    if source.get("locked") or target.get("locked"):
                        continue
                    if source["scope"] == "personal" and source["owner"] != cid:
                        continue
                    if target["scope"] == "personal" and target["owner"] != cid:
                        continue
                    if not isinstance(raw, str) or len(raw) > MAX_IMAGE_CHARS or not raw.startswith("data:image/png;base64,"):
                        continue
                    push_history(room)
                    target["data"] = raw
                    target["opacity"] = 1.0
                    target["blend"] = "source-over"
                    layers.remove(source)
                    canvas["events"] = [event for event in events if event.get("layer_id") not in {source_id, target_id}]
                    await broadcast_room_state(room)

                elif kind == "clear_layer":
                    lid = str(data.get("layer_id", ""))
                    layer = next((item for item in layers if item["id"] == lid), None)
                    if not layer or layer.get("locked") or (layer["scope"] == "personal" and layer["owner"] != cid):
                        continue
                    if layer.get("data") is None and not any(event.get("layer_id") == lid for event in events):
                        continue
                    push_history(room)
                    layer["data"] = None
                    canvas["events"] = [event for event in events if event.get("layer_id") != lid]
                    await send_event(room, {"type": "clear_layer", "canvas_id": canvas["id"], "layer_id": lid}, owner_only=layer["owner"] if layer["scope"] == "personal" else None)
                    await send_history_status(room)

    except WebSocketDisconnect:
        pass
    except Exception:
        # A malformed client event must not terminate the room service.
        pass
    finally:
        async with room.lock:
            room.clients.pop(ws, None)
            await send_event(room, {"type": "users", "users": [meta["nickname"] for meta in room.clients.values()]})
