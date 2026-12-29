from __future__ import annotations
import asyncio, secrets, string, time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Any
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

app = FastAPI(title='Malerei Realtime API', version='3.1.0')
app.add_middleware(CORSMiddleware, allow_origins=['*'], allow_credentials=False, allow_methods=['GET','POST','OPTIONS'], allow_headers=['*'])

ROOM_TTL = 6 * 60 * 60
MAX_ROOMS = 250
MAX_PEOPLE = 12
MAX_NAME = 24
MAX_ROOM_NAME = 36
MAX_POINTS = 500
rooms: dict[str, 'Room'] = {}

@dataclass
class Room:
    id: str
    code: str
    name: str
    public: bool
    created: float = field(default_factory=time.time)
    clients: dict[WebSocket, str] = field(default_factory=dict)
    history: list[dict[str, Any]] = field(default_factory=list)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def public_info(self):
        return {'id': self.id, 'name': self.name, 'people': len(self.clients), 'capacity': MAX_PEOPLE, 'created': int(self.created)}


def clean_text(value: str, limit: int, fallback: str) -> str:
    value = ''.join(ch for ch in value.strip() if ch.isprintable())
    return value[:limit] or fallback


def cleanup():
    now = time.time()
    for rid, room in list(rooms.items()):
        if not room.clients and now - room.created > ROOM_TTL:
            rooms.pop(rid, None)


class CreateRoom(BaseModel):
    nickname: str = Field(min_length=1, max_length=MAX_NAME)
    name: str = Field(min_length=1, max_length=MAX_ROOM_NAME)
    public: bool = True

class JoinRoom(BaseModel):
    code: str = Field(min_length=4, max_length=12)

@app.get('/')
async def root():
    return {'status': 'ok', 'app': 'Malerei', 'version': '3.0.0'}

@app.get('/health')
async def health():
    return {'status': 'ok', 'rooms': len(rooms)}

@app.get('/api/rooms')
async def list_rooms():
    cleanup()
    return {'rooms': [r.public_info() for r in rooms.values() if r.public]}

@app.post('/api/rooms')
async def create_room(data: CreateRoom):
    cleanup()
    if len(rooms) >= MAX_ROOMS:
        raise HTTPException(503, '目前房間數量已滿，請稍後再試。')
    rid = secrets.token_urlsafe(9).replace('-', '').replace('_', '')[:12]
    alphabet = string.ascii_uppercase + string.digits
    code = ''.join(secrets.choice(alphabet) for _ in range(8))
    room = Room(id=rid, code=code, name=clean_text(data.name, MAX_ROOM_NAME, '未命名房間'), public=data.public)
    rooms[rid] = room
    return {'room_id': rid, 'code': code, 'name': room.name, 'public': room.public}

@app.post('/api/rooms/{room_id}/public-join')
async def public_join(room_id: str):
    room = rooms.get(room_id)
    if not room or not room.public:
        raise HTTPException(404, '找不到公開房間。')
    if len(room.clients) >= MAX_PEOPLE:
        raise HTTPException(409, '房間目前已滿。')
    return {'room_id': room.id, 'code': room.code, 'name': room.name, 'public': True}

@app.post('/api/rooms/join')
async def join_by_code(data: JoinRoom):
    code = data.code.strip().upper()
    for room in rooms.values():
        if secrets.compare_digest(room.code, code):
            return {'room_id': room.id, 'code': room.code, 'name': room.name, 'public': room.public}
    raise HTTPException(404, '找不到這個邀請碼，房間可能已關閉。')

async def broadcast(room: Room, payload: dict, exclude: WebSocket | None = None):
    dead = []
    for ws in list(room.clients):
        if ws is exclude: continue
        try: await ws.send_json(payload)
        except Exception: dead.append(ws)
    for ws in dead: room.clients.pop(ws, None)

@app.websocket('/ws/{room_id}')
async def websocket_room(ws: WebSocket, room_id: str, code: str, nickname: str):
    room = rooms.get(room_id)
    if not room or not secrets.compare_digest(room.code, code.strip().upper()):
        await ws.close(code=4404, reason='Room not found')
        return
    nick = clean_text(nickname, MAX_NAME, '訪客')
    await ws.accept()
    async with room.lock:
        if len(room.clients) >= MAX_PEOPLE:
            await ws.send_json({'type':'error','message':f'房間已滿（最多 {MAX_PEOPLE} 人）。'})
            await ws.close(code=4429)
            return
        room.clients[ws] = nick
        await ws.send_json({'type':'init','history':room.history,'users':list(room.clients.values()),'room':room.public_info()})
        await broadcast(room, {'type':'users','users':list(room.clients.values())}, exclude=ws)
    try:
        while True:
            data = await ws.receive_json()
            kind = data.get('type')
            if kind == 'stroke':
                points = data.get('points', [])
                if not isinstance(points, list) or not points or len(points) > MAX_POINTS: continue
                safe = {'type':'stroke','user':nick,'color':str(data.get('color','#24202d'))[:20], 'size':max(1,min(40,float(data.get('size',4)))), 'tool':'eraser' if data.get('tool')=='eraser' else 'pen', 'brush': data.get('brush') if data.get('brush') in {'round','pencil','marker','highlighter','spray'} else 'round', 'points':[]}
                valid = True
                for p in points:
                    if not isinstance(p, dict): valid=False; break
                    try: x=float(p['x']); y=float(p['y'])
                    except (KeyError,TypeError,ValueError): valid=False; break
                    if not (0 <= x <= 1 and 0 <= y <= 1): valid=False; break
                    safe['points'].append({'x':x,'y':y})
                if not valid: continue
                room.history.append(safe)
                if len(room.history) > 3000: room.history = room.history[-2500:]
                await broadcast(room, safe)
            elif kind == 'clear':
                room.history.clear()
                await broadcast(room, {'type':'clear','user':nick})
            elif kind == 'undo':
                for i in range(len(room.history)-1, -1, -1):
                    if room.history[i].get('user') == nick:
                        room.history.pop(i); break
                await broadcast(room, {'type':'redraw','history':room.history})
            elif kind == 'ping':
                await ws.send_json({'type':'pong'})
    except WebSocketDisconnect:
        pass
    except Exception:
        pass
    finally:
        async with room.lock:
            room.clients.pop(ws, None)
            await broadcast(room, {'type':'users','users':list(room.clients.values())})

