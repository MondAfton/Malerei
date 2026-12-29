from __future__ import annotations
import asyncio, secrets, string, time
from dataclasses import dataclass, field
from typing import Any
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

app = FastAPI(title='Malerei Realtime API', version='4.0.0')
app.add_middleware(CORSMiddleware, allow_origins=['*'], allow_credentials=False, allow_methods=['GET','POST','OPTIONS'], allow_headers=['*'])
ROOM_TTL=6*60*60; MAX_ROOMS=250; MAX_PEOPLE=12; MAX_NAME=24; MAX_ROOM_NAME=36; MAX_EVENTS=3000; MAX_IMAGE_CHARS=5_500_000
rooms: dict[str,'Room']={}

@dataclass
class Room:
    id:str; code:str; name:str; created:float=field(default_factory=time.time)
    clients:dict[WebSocket,dict[str,str]]=field(default_factory=dict)
    layers:list[dict[str,Any]]=field(default_factory=list)
    events:list[dict[str,Any]]=field(default_factory=list)
    lock:asyncio.Lock=field(default_factory=asyncio.Lock)
    def room_info(self): return {'id':self.id,'name':self.name,'people':len(self.clients),'capacity':MAX_PEOPLE,'created':int(self.created)}

def clean_text(value:str,limit:int,fallback:str)->str:
    value=''.join(ch for ch in str(value).strip() if ch.isprintable())
    return value[:limit] or fallback

def cleanup():
    now=time.time()
    for rid,r in list(rooms.items()):
        if not r.clients and now-r.created>ROOM_TTL: rooms.pop(rid,None)

class CreateRoom(BaseModel):
    nickname:str=Field(min_length=1,max_length=MAX_NAME)
    name:str=Field(min_length=1,max_length=MAX_ROOM_NAME)
class JoinRoom(BaseModel): code:str=Field(min_length=4,max_length=12)

@app.get('/')
async def root(): return {'status':'ok','app':'Malerei','version':'4.0.0'}
@app.get('/health')
async def health(): return {'status':'ok','version':'4.0.0','rooms':len(rooms)}
@app.post('/api/rooms')
async def create_room(data:CreateRoom):
    cleanup()
    if len(rooms)>=MAX_ROOMS: raise HTTPException(503,'目前房間數量已滿，請稍後再試。')
    rid=secrets.token_urlsafe(9).replace('-','').replace('_','')[:12]
    code=''.join(secrets.choice(string.ascii_uppercase+string.digits) for _ in range(8))
    room=Room(rid,code,clean_text(data.name,MAX_ROOM_NAME,'未命名房間'))
    room.layers=[{'id':secrets.token_urlsafe(10),'name':'共用圖層','scope':'shared','owner':'shared','opacity':1.0,'blend':'source-over','visible':True,'alphaLock':False,'locked':False,'x':0,'y':0,'scale':1,'rotation':0,'flipX':1,'flipY':1,'data':None}]
    rooms[rid]=room
    return {'room_id':rid,'code':code,'name':room.name}
@app.post('/api/rooms/join')
async def join_by_code(data:JoinRoom):
    code=data.code.strip().upper()
    for r in rooms.values():
        if secrets.compare_digest(r.code,code): return {'room_id':r.id,'code':r.code,'name':r.name}
    raise HTTPException(404,'找不到這個邀請碼，房間可能已關閉。')

async def send_event(room:Room,event:dict[str,Any],exclude:WebSocket|None=None,owner_only:str|None=None):
    dead=[]
    for sock,meta in list(room.clients.items()):
        if sock is exclude: continue
        if owner_only and meta['client_id']!=owner_only: continue
        try: await sock.send_json(event)
        except Exception: dead.append(sock)
    for sock in dead: room.clients.pop(sock,None)

def public_layer(layer:dict[str,Any],client_id:str):
    if layer.get('scope')=='personal' and layer.get('owner')!=client_id: return None
    return layer

@app.websocket('/ws/{room_id}')
async def websocket_room(ws:WebSocket,room_id:str,code:str,nickname:str,client_id:str):
    room=rooms.get(room_id)
    if not room or not secrets.compare_digest(room.code,code.strip().upper()):
        await ws.close(code=4404,reason='Room not found'); return
    nick=clean_text(nickname,MAX_NAME,'訪客'); cid=clean_text(client_id,80,'guest')
    await ws.accept()
    async with room.lock:
        if len(room.clients)>=MAX_PEOPLE:
            await ws.send_json({'type':'error','message':f'房間已滿（最多 {MAX_PEOPLE} 人）。'}); await ws.close(code=4429); return
        room.clients[ws]={'nickname':nick,'client_id':cid}
        visible=[x for x in room.layers if public_layer(x,cid) is not None]
        visible_ids={x['id'] for x in visible}
        replay=[ev for ev in room.events if ev.get('layer_id') in visible_ids]
        await ws.send_json({'type':'init','layers':visible,'events':replay,'users':[x['nickname'] for x in room.clients.values()],'room':room.room_info()})
        await send_event(room,{'type':'users','users':[x['nickname'] for x in room.clients.values()]},exclude=ws)
    try:
        while True:
            data=await ws.receive_json(); kind=data.get('type')
            if not isinstance(data,dict): continue
            if kind=='layer_add':
                raw=data.get('layer')
                if not isinstance(raw,dict): continue
                scope='personal' if raw.get('scope')=='personal' else 'shared'
                layer={'id':clean_text(raw.get('id',''),80,''),'name':clean_text(raw.get('name',''),40,'圖層'),'scope':scope,'owner':cid if scope=='personal' else 'shared','opacity':1.0,'blend':'source-over','visible':True,'alphaLock':False,'locked':False,'x':0,'y':0,'scale':1,'rotation':0,'flipX':1,'flipY':1,'data':None}
                if not layer['id'] or any(x['id']==layer['id'] for x in room.layers): continue
                room.layers.append(layer); event={'type':'layer_add','layer':layer}
                await send_event(room,event,owner_only=cid if scope=='personal' else None)
            elif kind=='layer_update':
                lid=str(data.get('layer_id','')); patch=data.get('patch')
                layer=next((x for x in room.layers if x['id']==lid),None)
                if not layer or not isinstance(patch,dict): continue
                if layer['scope']=='personal' and layer['owner']!=cid: continue
                allowed={'name','opacity','blend','visible','alphaLock','locked','x','y','scale','rotation','flipX','flipY'}
                clean={k:v for k,v in patch.items() if k in allowed}
                if 'name' in clean: clean['name']=clean_text(clean['name'],40,'圖層')
                if 'opacity' in clean: clean['opacity']=max(0,min(1,float(clean['opacity'])))
                if 'blend' in clean and clean['blend'] not in {'source-over','multiply','screen','overlay','darken','lighten','color-dodge','soft-light','difference'}: clean['blend']='source-over'
                for k,lo,hi in [('x',-100,100),('y',-100,100),('scale',.1,3),('rotation',-180,180)]:
                    if k in clean: clean[k]=max(lo,min(hi,float(clean[k])))
                for k in ('visible','alphaLock','locked'):
                    if k in clean: clean[k]=bool(clean[k])
                for k in ('flipX','flipY'):
                    if k in clean: clean[k]=-1 if float(clean[k])<0 else 1
                layer.update(clean); await send_event(room,{'type':'layer_update','layer_id':lid,'patch':clean},owner_only=layer['owner'] if layer['scope']=='personal' else None)
            elif kind=='layer_delete':
                lid=str(data.get('layer_id','')); layer=next((x for x in room.layers if x['id']==lid),None)
                if not layer or (layer['scope']=='personal' and layer['owner']!=cid): continue
                room.layers.remove(layer); room.events=[ev for ev in room.events if ev.get('layer_id')!=lid]; await send_event(room,{'type':'layer_delete','layer_id':lid},owner_only=layer['owner'] if layer['scope']=='personal' else None)
            elif kind=='layer_order':
                order=data.get('order',[])
                if not isinstance(order,list): continue
                # Reorder only the caller's personal layers and shared layers; preserve other users' private stacks.
                movable=[x for x in room.layers if x['scope']=='shared' or x['owner']==cid]
                byid={x['id']:x for x in movable}; arranged=[byid[x] for x in order if x in byid]
                arranged += [x for x in movable if x['id'] not in {z['id'] for z in arranged}]
                other=[x for x in room.layers if x not in movable]
                room.layers=other+arranged
                event={'type':'layer_order','order':[x['id'] for x in arranged]}
                await send_event(room,event)
            elif kind=='stroke':
                lid=str(data.get('layer_id','')); layer=next((x for x in room.layers if x['id']==lid),None)
                if not layer or layer.get('locked') or (layer['scope']=='personal' and layer['owner']!=cid): continue
                points=data.get('points',[])
                if not isinstance(points,list) or not points or len(points)>500: continue
                safe={'type':'stroke','layer_id':lid,'user':nick,'client_id':cid,'color':str(data.get('color','#24202d'))[:20],'size':max(1,min(40,float(data.get('size',4)))),'tool':'eraser' if data.get('tool')=='eraser' else 'pen','brush':data.get('brush') if data.get('brush') in {'round','pencil','marker','highlighter','spray'} else 'round','points':[]}
                valid=True
                for pt in points:
                    try: x=float(pt['x']); y=float(pt['y'])
                    except (TypeError,KeyError,ValueError): valid=False; break
                    if not 0<=x<=1 or not 0<=y<=1: valid=False; break
                    safe['points'].append({'x':x,'y':y})
                if not valid: continue
                safe['_owner']=layer['owner'] if layer['scope']=='personal' else 'shared'
                room.events.append(safe)
                if len(room.events)>MAX_EVENTS: room.events=room.events[-MAX_EVENTS:]
                await send_event(room,safe,exclude=ws,owner_only=layer['owner'] if layer['scope']=='personal' else None)
            elif kind=='layer_snapshot':
                lid=str(data.get('layer_id','')); raw=data.get('data',''); layer=next((x for x in room.layers if x['id']==lid),None)
                if not layer or (layer['scope']=='personal' and layer['owner']!=cid): continue
                if not isinstance(raw,str) or len(raw)>MAX_IMAGE_CHARS or not raw.startswith('data:image/png;base64,'): continue
                layer['data']=raw; room.events=[ev for ev in room.events if ev.get('layer_id')!=lid]; await send_event(room,{'type':'layer_snapshot','layer_id':lid,'data':raw},owner_only=layer['owner'] if layer['scope']=='personal' else None)
            elif kind=='undo':
                # Undo only the most recent stroke created by this browser identity.
                idx=next((i for i in range(len(room.events)-1,-1,-1) if room.events[i].get('client_id')==cid and room.events[i].get('type')=='stroke'),None)
                if idx is None: continue
                removed=room.events.pop(idx); lid=removed.get('layer_id')
                layer=next((x for x in room.layers if x['id']==lid),None)
                if not layer: continue
                if layer['scope']=='personal' and layer['owner']!=cid: continue
                related=[ev for ev in room.events if ev.get('layer_id')==lid]
                await send_event(room,{'type':'redraw_layer','layer_id':lid,'data':layer.get('data'),'events':related},owner_only=layer['owner'] if layer['scope']=='personal' else None)
            elif kind=='clear_layer':
                lid=str(data.get('layer_id','')); layer=next((x for x in room.layers if x['id']==lid),None)
                if not layer or layer.get('locked') or (layer['scope']=='personal' and layer['owner']!=cid): continue
                layer['data']=None; room.events=[ev for ev in room.events if ev.get('layer_id')!=lid]; await send_event(room,{'type':'clear_layer','layer_id':lid},owner_only=layer['owner'] if layer['scope']=='personal' else None)
            elif kind=='ping': await ws.send_json({'type':'pong'})
    except WebSocketDisconnect: pass
    except Exception: pass
    finally:
        async with room.lock:
            room.clients.pop(ws,None)
            await send_event(room,{'type':'users','users':[x['nickname'] for x in room.clients.values()]})
