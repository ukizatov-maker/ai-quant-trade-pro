import os,time,threading,requests
from flask import Flask,jsonify
from concurrent.futures import ThreadPoolExecutor
app=Flask(__name__)
base='https://contract.mexc.com/api/v1/contract/'
state={'signals':[],'scanned':0,'error':'Starting','updated':0}
def get(path,params=None):
 r=requests.get(base+path,params=params,timeout=6);r.raise_for_status();j=r.json()
 if not j.get('success'): raise ValueError(str(j.get('message','API error')))
 return j['data']
def ema(a,n):
 s=a[0]
 for x in a[1:]: s+=(x-s)*2/(n+1)
 return s
def scan(t):
 try:
  s=t['symbol']; d=get('kline/'+s,{'interval':'Min1','start':int(time.time())-7200,'end':int(time.time())})
  a=list(map(float,d['close']))[:-1];h=list(map(float,d['high']))[:-1];l=list(map(float,d['low']))[:-1]
  if len(a)<50:return None
  p=a[-1]; atr=sum(max(h[i]-l[i],abs(h[i]-a[i-1]),abs(l[i]-a[i-1])) for i in range(len(a)-14,len(a)))/14
  if not p or not atr or atr/p>.02 or abs(a[-1]-a[-2])>3*atr:return None
  e9,e21,e50=[ema(a,n) for n in (9,21,50)]
  side=1 if e9>e21>e50 and p>e9 else -1 if e9<e21<e50 and p<e9 else 0
  if not side:return None
  risk=max(atr*1.5,p*.003)
  return {'symbol':s,'side':'LONG' if side==1 else 'SHORT','entry':p,'sl':p-side*risk,'tp':p+side*risk*2,'score':round(abs(e9-e50)/atr,2)}
 except Exception as e:
  print('Kline error',t.get('symbol'),str(e),flush=True)
  return None
def loop():
 while True:
  try:
   tick=get('ticker'); tick=[x for x in tick if x['symbol'].endswith('_USDT')]
   tick.sort(key=lambda x:float(x.get('amount24',0)),reverse=True)
   rows=[]
   state.update(error='',scanned=0,total=len(tick),updated=time.time(),signals=[])
   for i in range(0,len(tick),8):
    with ThreadPoolExecutor(max_workers=4) as pool: rows.extend(x for x in pool.map(scan,tick[i:i+8]) if x)
    state.update(signals=sorted(rows,key=lambda x:x['score'],reverse=True),scanned=min(i+8,len(tick)),updated=time.time())
    time.sleep(1)
   state.update(signals=sorted(rows,key=lambda x:x['score'],reverse=True),scanned=len(tick),error='',updated=time.time())
  except Exception as e:state.update(error=str(e))
  time.sleep(30)
@app.get('/api')
def api():return jsonify(state)
@app.get('/')
def home():return '''<!doctype html><html lang="ru"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>AI QUANT TRADE PRO</title><style>body{background:#0b111c;color:#e8eef8;font:15px system-ui;margin:16px}h2{color:#55e6a5}article{background:#152131;padding:15px;border-radius:12px;margin:10px 0}small{color:#aab8ca}input{background:#152131;color:white;padding:12px;border:1px solid #345;border-radius:8px;width:90%}.LONG{color:#55e6a5}.SHORT{color:#fb7185}</style><h2>AI QUANT TRADE PRO</h2><p id="status">Загрузка...</p><input id="q" placeholder="Поиск токена"><div id="rows"></div><small>Только аналитика. Оценка тренда не является вероятностью. Уровни без комиссий. Журнал и проверка результатов пока не реализованы.</small><script>let data=[];const rows=document.getElementById('rows'),q=document.getElementById('q');const fmt=x=>Number(x).toLocaleString('ru-RU',{maximumSignificantDigits:9});function draw(){rows.replaceChildren();if(!data.length){rows.textContent='Пока нет подтверждённых сигналов. Сканирование продолжается.';}for(const x of data.filter(x=>x.symbol.includes(q.value.toUpperCase()))){let a=document.createElement('article');a.innerHTML='<b>'+x.symbol+'</b> <b class="'+x.side+'">'+x.side+'</b><p>Вход '+fmt(x.entry)+' | SL '+fmt(x.sl)+' | TP '+fmt(x.tp)+'</p><small>RR 1:2 · Trend score '+x.score+'</small>';rows.append(a)}}q.oninput=draw;async function refresh(){try{let r=await fetch('/api');let d=await r.json();statusEl.textContent=d.error||('Просканировано '+d.scanned+'/'+(d.total||d.scanned)+' · '+new Date(d.updated*1000).toLocaleTimeString());data=d.error||Date.now()/1000-d.updated>300?[]:d.signals;draw()}catch(e){statusEl.textContent='Нет соединения';data=[];draw()}}const statusEl=document.getElementById('status');refresh();setInterval(refresh,5000)</script></html>'''
if __name__=='__main__':
 threading.Thread(target=loop,daemon=True).start()
 app.run(host='0.0.0.0',port=int(os.getenv('PORT','10000')))
