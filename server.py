import asyncio, json, os, socket, io, base64, secrets
from aiohttp import web, WSMsgType
import qrcode
ROOT=os.path.dirname(__file__)
players={}; sockets={}; hosts=set(); running=False; finish=False; winners=[]; MAX=50; DIST=100

def address(request):
    return f'{request.scheme}://{request.host}'

def snapshot():
    return {'type':'state','players':list(players.values()),'running':running,'finished':finish,'winners':winners,'max':MAX}

async def broadcast():
    payload=json.dumps(snapshot(),ensure_ascii=False)
    for ws in list(sockets.values())+list(hosts):
        if not ws.closed:
            try: await ws.send_str(payload)
            except Exception: pass

async def index(request): return web.FileResponse(os.path.join(ROOT,'index.html'))
async def qr(request):
    image=qrcode.make(address(request)+'/?play=1'); out=io.BytesIO(); image.save(out,format='PNG'); return web.Response(body=out.getvalue(),content_type='image/png')

async def ws_handler(request):
    global running,finish,winners
    ws=web.WebSocketResponse(heartbeat=20); await ws.prepare(request)
    pid=None; is_host=False
    async for msg in ws:
        if msg.type!=WSMsgType.TEXT: continue
        try: data=json.loads(msg.data)
        except Exception: continue
        action=data.get('action')
        if action=='host':
            is_host=True; hosts.add(ws); await ws.send_json(snapshot())
        elif action=='join' and not pid:
            if running or finish: await ws.send_json({'type':'error','message':'การแข่งขันเริ่มแล้ว รอรอบถัดไปนะ'}); continue
            if len(players)>=MAX: await ws.send_json({'type':'error','message':'ห้องเต็มแล้ว (50 คน)'}); continue
            name=str(data.get('name','')).strip()[:24]
            if not name: await ws.send_json({'type':'error','message':'กรุณาใส่ชื่อ'}); continue
            animal=str(data.get('animal','rabbit'))
            if animal not in ['rabbit','bear','cat','panda','fox','frog','dog','koala']: animal='rabbit'
            pid=secrets.token_hex(5); players[pid]={'id':pid,'name':name,'animal':animal,'score':0,'place':0,'online':True}; sockets[pid]=ws
            await ws.send_json({'type':'joined','id':pid}); await broadcast()
        elif action=='tap' and pid and running and not finish:
            p=players.get(pid)
            if p and p['score']<DIST:
                now=asyncio.get_running_loop().time(); prev=p.get('_last',0)
                if now-prev>=0.075:
                    p['_last']=now; p['score']=min(DIST,p['score']+1)
                    if p['score']==DIST:
                        p['place']=len(winners)+1; winners.append({'name':p['name'],'animal':p['animal']})
                        if len(winners)>=3 or all(x['score']>=DIST for x in players.values()): finish=True; running=False
                    await broadcast()
        elif action=='start' and is_host:
            if players and not running:
                running=True; finish=False; winners=[]
                for p in players.values(): p['score']=0;p['place']=0
                await broadcast()
        elif action=='reset' and is_host:
            running=False; finish=False; winners=[]
            for p in players.values(): p['score']=0;p['place']=0
            await broadcast()
        elif action=='clear' and is_host:
            running=False; finish=False; winners=[]
            for sock in list(sockets.values()):
                if not sock.closed: await sock.send_json({'type':'error','message':'ผู้จัดเปิดห้องใหม่ กรุณาเข้าร่วมอีกครั้ง'}); await sock.close()
            players.clear();sockets.clear();await broadcast()
    if is_host: hosts.discard(ws)
    if pid and pid in players:
        sockets.pop(pid,None); players[pid]['online']=False
        if not running and not finish: players.pop(pid,None)
        await broadcast()
    return ws

app=web.Application();app.router.add_get('/',index);app.router.add_get('/qr',qr);app.router.add_get('/ws',ws_handler)
if __name__=='__main__':
    print('Open on your computer: http://localhost:8080')
    print('For phones on same Wi-Fi use http://YOUR-COMPUTER-IP:8080')
    web.run_app(app,host='0.0.0.0',port=int(os.getenv('PORT','8080')))
