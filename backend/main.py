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
