import os,time,threading,requests,sqlite3,math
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
lock=threading.Lock()
db=sqlite3.connect(os.getenv('JOURNAL_PATH','journal.sqlite'),check_same_thread=False)
db.execute("CREATE TABLE IF NOT EXISTS journal (symbol TEXT, side TEXT, bucket TEXT, created INTEGER, entry REAL, sl REAL, tp REAL, outcome TEXT, PRIMARY KEY(symbol,created))")
db.execute("CREATE TABLE IF NOT EXISTS trials (symbol TEXT, created INTEGER, side TEXT, cohort TEXT, sl REAL, tp REAL, friction REAL, outcome TEXT, pnl REAL, PRIMARY KEY(symbol,created))")
db.commit()
def learn(symbol,d,candidate):
 now=int(time.time())
 with lock:
  pending=db.execute("SELECT created,side,sl,tp,entry FROM journal WHERE symbol=? AND outcome='OPEN'",(symbol,)).fetchall()
  candles=sorted({int(t):(int(t),float(h),float(l),float(o)) for t,h,l,o in zip(d['time'],d['high'],d['low'],d['open'])}.values())
  for created,side,sl,tp,entry in pending:
   outcome=None
   expected=created
   for ts,hi,lo,op in candles:
    ts=int(ts);hi=float(hi);lo=float(lo)
    if ts<created or ts+60>now:continue
    if ts>=created+3600:outcome='TIMEOUT';break
    if ts!=expected:outcome='DATA_GAP';break
    expected+=60
    if ts==created and not (lo<=entry<=hi):outcome='NO_FILL';break
    stop=lo<=sl if side=='LONG' else hi>=sl
    target=hi>=tp if side=='LONG' else lo<=tp
    if stop or target:
     outcome='AMBIGUOUS' if (stop and target) or (ts==created and ((side=='LONG' and op>entry) or (side=='SHORT' and op<entry))) else 'SL' if stop else 'TP';break
   if not outcome and now>=created+3660:outcome='TIMEOUT' if expected>=created+3600 else 'DATA_GAP'
   if outcome:db.execute("UPDATE journal SET outcome=? WHERE symbol=? AND created=?",(outcome,symbol,created))
  if candidate:
   bucket=candidate['side']+(' strong' if candidate['score']>=2 else ' normal')
   w,n=db.execute("SELECT COALESCE(SUM(outcome='TP'),0),COUNT(*) FROM journal WHERE bucket=? AND outcome IN ('TP','SL')",(bucket,)).fetchone()
   candidate.update(samples=n,winrate=round(100*w/n,1) if n else None,raw_score=candidate['score'])
   candidate['score']=round(candidate['score']*(1 if n<30 else max(.5,min(1.5,2*(w+5)/(n+10)))),2)
   if not db.execute("SELECT 1 FROM journal WHERE symbol=? AND outcome='OPEN'",(symbol,)).fetchone():
    db.execute("INSERT OR IGNORE INTO journal VALUES (?,?,?,?,?,?,?,?)",(symbol,candidate['side'],bucket,(now//60+1)*60,candidate['entry'],candidate['sl'],candidate['tp'],'OPEN'))
  db.commit()
 return candidate
def adaptive_levels(s,side,p,atr,h,l,friction):
 # Context is optional; missing feeds are explicitly reported.
 try:
  with app.app_context():
   flowdata=flow(s)
   flowdata=flowdata.get_json() if not isinstance(flowdata,tuple) else {}
 except Exception:flowdata={}
 try:
  with binance_lock:
   cached=binance_cache.get(s.replace('_',''))
   bn=cached[1] if cached and time.time()-cached[0]<180 and not cached[1].get('error') else {}
 except Exception:bn={}
 support=[l[i] for i in range(max(2,len(l)-60),len(l)-2) if l[i]<=min(l[i-2:i]+l[i+1:i+3])]
 resistance=[h[i] for i in range(max(2,len(h)-60),len(h)-2) if h[i]>=max(h[i-2:i]+h[i+1:i+3])]
 for key,arr in [('buy_zone',support),('sell_zone',resistance)]:
  z=flowdata.get(key)
  if z:arr.extend([z['low'],z['high']])
 aligned=flowdata.get('status')==('buy' if side==1 else 'sell')
 opposed=flowdata.get('status')==('sell' if side==1 else 'buy')
 bn_aligned=bn.get('bias')==('BUY' if side==1 else 'SELL')
 bn_opposed=bn.get('bias')==('SELL' if side==1 else 'BUY')
 buffer=max(.35*atr,friction)
 risk=max(1.5*atr,p*.003)
 anchors=[side*(p-v) for v in (support if side==1 else resistance) if .5*atr<=side*(p-v)<=3*atr]
 if anchors:risk=max(risk,min(anchors)+buffer)
 if risk>max(3.5*atr,p*.008):return None
 sl=p-side*risk
 obstacles=sorted(side*(v-p)-buffer for v in (resistance if side==1 else support) if side*(v-p)>buffer)
 obstacles=[v for v in obstacles if v>=.5*risk]
 # Do not assume a nearby opposing zone will be broken.
 cap=obstacles[0] if obstacles else risk*(3 if aligned and bn_aligned else 2.5 if aligned or bn_aligned else 2)
 if opposed or bn_opposed:cap=min(cap,1.8*risk)
 target2=min(cap,2.2*risk)
 net=(target2-friction)/(risk+friction)
 if net<1.2:return None
 target1=min(risk,target2*.65)
 target3=min(cap,target2+.75*risk)
 # Third target is conditional extension when no distinct room remains.
 if target3<=target2:target3=None
 levels=dict(sl=sl,tp=p+side*target2,tp1=p+side*target1,tp3=p+side*target3 if target3 else None,net_rr=round(net,2),flow_context=flowdata.get('status','unavailable'),binance_context=bn.get('bias','MEXC fallback' if flowdata.get('status') in ('buy','sell','neutral') else 'unavailable'))
 if sl<=0 or levels['tp']<=0 or levels['tp1']<=0 or (levels['tp3'] is not None and levels['tp3']<=0):return None
 return levels
scan_local=threading.local()
def scan(t):
 scan_local.reason='unknown'
 result=scan_impl(t)
 return result,('signal' if result else scan_local.reason)
def scan_impl(t):
 try:
  s=t['symbol']; d=get('kline/'+s,{'interval':'Min1','start':int(time.time())-7200,'end':int(time.time())})
  now=int(time.time())
  candles=sorted((int(ts),float(o),float(h),float(l),float(c),float(v)) for ts,o,h,l,c,v in zip(d['time'],d['open'],d['high'],d['low'],d['close'],d['vol']) if int(ts)+60<=now)
  candles=sorted({x[0]:x for x in candles}.values())
  if len(candles)<60:scan_local.reason='candles';return None
  # Require continuous recent data; tolerate isolated older gaps.
  if any(b[0]-a[0]!=60 for a,b in zip(candles[-15:],candles[-14:])) or candles[-1][0]-candles[-60][0]>62*60:scan_local.reason='data_gap';return None
  if now-candles[-1][0]>150:scan_local.reason='stale';return None
  a=[x[4] for x in candles];h=[x[2] for x in candles];l=[x[3] for x in candles]
  if not all(math.isfinite(v) and v>0 for v in a+h+l):scan_local.reason='invalid_prices';return None
  learn(s,d,None)
  if len(a)<50:scan_local.reason='history';return None
  p=a[-1]; atr=sum(max(h[i]-l[i],abs(h[i]-a[i-1]),abs(l[i]-a[i-1])) for i in range(len(a)-14,len(a)))/14
  if not p or not atr or atr/p>.02 or abs(a[-1]-a[-2])>3*atr:scan_local.reason='volatility';return None
  e9,e21,e50=[ema(a,n) for n in (9,21,50)]
  # Permit early trend continuation after a pullback, with 5m confirmation below.
  side=1 if e9>e21 and p>e9 and (e21>e50 or e9>ema(a[:-3],9)) else -1 if e9<e21 and p<e9 and (e21<e50 or e9<ema(a[:-3],9)) else 0
  if not side:scan_local.reason='trend';return None
  # Confirm direction on aggregated closed five-minute candles.
  groups={}
  for x in candles:groups.setdefault(x[0]//300,[]).append(x)
  five=[g[-1][4] for k,g in sorted(groups.items()) if len(g)==5 and (k+1)*300<=now]
  if len(five)<12 or side*(ema(five,4)-ema(five,10))<=0:scan_local.reason='trend_5m';return None
  changes=[a[i]-a[i-1] for i in range(len(a)-14,len(a))]
  up=sum(max(0,x) for x in changes);down=sum(max(0,-x) for x in changes)
  rsi=100*up/(up+down) if up+down else 50
  if not (50<=rsi<=75 if side==1 else 25<=rsi<=50):scan_local.reason='rsi';return None
  avgvol=sum(x[5] for x in candles[-21:-1])/20
  rv=candles[-1][5]/avgvol if avgvol>0 else 0
  recent_rv=sum(x[5] for x in candles[-3:])/(3*avgvol) if avgvol>0 else 0
  if rv<0.75 and (rv<0.4 or recent_rv<0.9):scan_local.reason='volume';return None
  # Avoid chasing extended impulses; require a directional close.
  if abs(p-e9)>1.6*atr:scan_local.reason='extended';return None
  last=candles[-1]
  if side*(last[4]-last[1])<=0 and side*(a[-1]-a[-2])<=0:scan_local.reason='candle_direction';return None
  if side*(p-a[-2])>1.5*atr:scan_local.reason='impulse';return None
  # Refresh ticker for the individual candidate, not the start of a long market sweep.
  fresh=get('ticker',{'symbol':s})
  if isinstance(fresh,list):fresh=next((x for x in fresh if x.get('symbol')==s),{})
  if float(fresh.get('amount24') or 0)<=400000:scan_local.reason='turnover';return None
  t=fresh
  live=float(t.get('lastPrice') or 0)
  if live<=0 or abs(live-p)>atr:scan_local.reason='price_moved';return None
  bid=float(t.get('bid1') or 0);ask=float(t.get('ask1') or 0)
  if not (bid>0 and ask>=bid) or (ask-bid)/live>.0015:scan_local.reason='spread';return None
  risk=max(atr*1.5,p*.003)
  p=ask if side==1 else bid
  # Conservative illustrative round-trip friction, not an exchange fee quote.
  friction=p*.0015+(ask-bid)
  levels=adaptive_levels(s,side,p,atr,h,l,friction)
  if not levels:scan_local.reason='risk_reward';return None
  return learn(s,d,{'symbol':s,'side':'LONG' if side==1 else 'SHORT','entry':p,**levels,'score':round(abs(e9-e50)/atr,2),'rsi':round(rsi,1),'relative_volume':round(rv,2),'timestamp':int(time.time()),'turnover':float(t['amount24']),'friction':friction})
 except Exception as e:
  scan_local.reason='api_error'
  print('Kline error',t.get('symbol'),str(e),flush=True)
  return None
def loop():
 while True:
  try:
   tick=get('ticker'); tick=[x for x in tick if x['symbol'].endswith('_USDT') and float(x.get('amount24') or 0)>400000]
   tick.sort(key=lambda x:float(x.get('amount24',0)),reverse=True)
   eligible={x['symbol'] for x in tick}
   rows={x['symbol']:x for x in state['signals'] if x['symbol'] in eligible and time.time()-x.get('timestamp',0)<180}
   state.update(error='',scanned=0,total=len(tick),updated=time.time(),signals=list(rows.values()))
   diagnostics={}
   for i in range(0,len(tick),8):
    batch=tick[i:i+8]
    with ThreadPoolExecutor(max_workers=4) as pool: results=list(pool.map(scan,batch))
    for item,(result,reason) in zip(batch,results):
     diagnostics[reason]=diagnostics.get(reason,0)+1
     rows.pop(item['symbol'],None)
     if result:rows[result['symbol']]=result
    state.update(signals=sorted(rows.values(),key=lambda x:x['score'],reverse=True),scanned=min(i+8,len(tick)),updated=time.time(),diagnostics=dict(diagnostics))
    time.sleep(1)
   state.update(signals=sorted(rows.values(),key=lambda x:x['score'],reverse=True),scanned=len(tick),error='',updated=time.time())
   print('SCAN SUMMARY',len(tick),diagnostics,flush=True)
  except Exception as e:state.update(error=str(e))
  time.sleep(30)
@app.get('/api')
def api():
 with lock:
  counts=dict(db.execute("SELECT outcome,COUNT(*) FROM journal GROUP BY outcome").fetchall())
 return jsonify({**state,'signals':[x for x in state['signals'] if time.time()-x.get('timestamp',0)<180],'learning':counts})
@app.get('/chart/<symbol>/<tf>')
def chart(symbol,tf):
 import re
 if not re.fullmatch(r'[A-Z0-9]+_USDT',symbol) or tf not in ('Min1','Min5','Min15','Min60','Hour4','Day1'):return jsonify(error='Invalid selection'),400
 seconds={'Min1':60,'Min5':300,'Min15':900,'Min60':3600,'Hour4':14400,'Day1':86400}[tf]
 try:
  d=get('kline/'+symbol,{'interval':tf,'start':int(time.time())-seconds*100,'end':int(time.time())})
  order=sorted(range(len(d['time'])),key=lambda i:int(d['time'][i]))
  return jsonify({k:[v[i] for i in order] if isinstance(v,list) and len(v)==len(order) else v for k,v in d.items()})
 except Exception as e:return jsonify(error=str(e)),502
@app.get('/flow/<symbol>')
def flow(symbol):
 import re
 if not re.fullmatch(r'[A-Z0-9]+_USDT',symbol):return jsonify(error='Invalid symbol'),400
 try:
  trades=get('deals/'+symbol,{'limit':100})
  now=time.time()*1000
  recent=[x for x in trades if 0<=now-(float(x['t'])*1000 if float(x['t'])<1e12 else float(x['t']))<=300000 and int(x['T']) in (1,2)]
  sizes=sorted(float(x['v']) for x in recent if float(x['v'])>0)
  if len(sizes)<10:return jsonify(status='insufficient',count=len(sizes))
  median=sizes[len(sizes)//2]
  large=[x for x in recent if float(x['v'])>=5*median]
  buy=sum(float(x['v']) for x in large if int(x['T'])==1)
  sell=sum(float(x['v']) for x in large if int(x['T'])==2)
  total=sum(sizes)
  flag='buy' if buy>=.25*total and buy>2*sell else 'sell' if sell>=.25*total and sell>2*buy else 'neutral'
  def zone(direction):
   items=[(float(x['p']),float(x['v'])) for x in large if int(x['T'])==direction and float(x['p'])>0 and float(x['v'])>0]
   if not items:return None
   return dict(low=min(p for p,v in items),high=max(p for p,v in items),vwap=sum(p*v for p,v in items)/sum(v for p,v in items),count=len(items))
  return jsonify(status=flag,buy=buy,sell=sell,count=len(recent),buy_zone=zone(1),sell_zone=zone(2))
 except Exception as e:return jsonify(error=str(e)),502
binance_cache={}
binance_lock=threading.Lock()
binance_next=0
@app.get('/binance/<symbol>')
def binance(symbol):
 import re
 global binance_next
 if not re.fullmatch(r'[A-Z0-9]+_USDT',symbol):return jsonify(error='Invalid symbol'),400
 s=symbol.replace('_','')
 with binance_lock:
  now=time.time()
  cached=binance_cache.get(s)
  if cached and now-cached[0]<60:return jsonify(cached[1])
  if now<binance_next:return jsonify(error='Binance cooldown'),429
  binance_next=now+2
  try:
   def series(path,key):
    r=requests.get('https://fapi.binance.com/futures/data/'+path,params={'symbol':s,'period':'5m','limit':4},timeout=5)
    if r.status_code in (418,429):raise RuntimeError('RATE_LIMIT')
    r.raise_for_status()
    a=sorted(r.json(),key=lambda x:int(x['timestamp']))
    if len(a)<2 or abs(time.time()*1000-int(a[-1]['timestamp']))>900000:raise ValueError('Missing or stale Binance data')
    v=[float(x[key]) for x in a]
    if not all(math.isfinite(x) and x>0 for x in v):raise ValueError('Invalid ratio')
    return v,int(a[-1]['timestamp'])
   a,ta=series('topLongShortAccountRatio','longShortRatio')
   p,tp=series('topLongShortPositionRatio','longShortRatio')
   t,tt=series('takerlongshortRatio','buySellRatio')
   o,to=series('openInterestHist','sumOpenInterest')
   if max(ta,tp,tt,to)-min(ta,tp,tt,to)>300000:raise ValueError('Unaligned data')
   delta=100*(o[-1]/o[-2]-1)
   bias='BUY' if t[-1]>1.15 and p[-1]>p[-2] else 'SELL' if t[-1]<1/1.15 and p[-1]<p[-2] else 'MIXED'
   result=dict(account=a[-1],position=p[-1],taker=t[-1],oi_change=round(delta,3),position_change=round(100*(p[-1]/p[-2]-1),3),bias=bias,timestamp=min(ta,tp,tt,to),period='5m')
   binance_cache[s]=(time.time(),result)
   return jsonify(result)
  except Exception as e:
   if str(e)=='RATE_LIMIT':binance_next=time.time()+300
   result={'error':'Binance data unavailable: '+str(e)}
   binance_cache[s]=(time.time(),result)
   return jsonify(result),502
@app.get('/quote/<symbol>')
def quote(symbol):
 import re
 if not re.fullmatch(r'[A-Z0-9]+_USDT',symbol):return jsonify(error='Invalid symbol'),400
 try:
  t=get('ticker',{'symbol':symbol})
  if isinstance(t,list):t=next(x for x in t if x.get('symbol')==symbol)
  return jsonify(price=float(t['lastPrice']),received=time.time())
 except Exception as e:return jsonify(error=str(e)),502
@app.get('/')
def home():return '''<!doctype html><html lang="ru"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>AI QUANT TRADE PRO</title><style>
*{box-sizing:border-box}body{background:#101018;color:#eeeaf7;font:14px system-ui;margin:0;padding:14px}header{display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:8px}h2{font-size:19px;color:#c6a8ff;margin:8px 0}main{display:grid;grid-template-columns:minmax(0,2fr) minmax(280px,1fr);gap:12px}.panel{background:#1b1925;border:1px solid #373044;border-radius:13px;padding:13px;margin-bottom:12px}button,input,select{background:#282335;border:1px solid #51436a;color:#eeeaf7;border-radius:8px;padding:9px;font:inherit}button{cursor:pointer}input{width:130px}.green{color:#8ce7b2}.red{color:#e9a0f4}small{color:#a7a0b7}table{width:100%;border-collapse:collapse}td,th{text-align:left;padding:7px;border-bottom:1px solid #373044}article{padding:10px;border-bottom:1px solid #373044;cursor:pointer}article:hover{background:#30273e}svg{width:100%;height:auto;display:block}#rows{max-height:560px;overflow:auto}#status{font-size:12px;color:#a7a0b7}@media(max-width:760px){main{grid-template-columns:1fr}#rows{max-height:420px}}
summary{cursor:pointer;font-weight:600;color:#c6a8ff}.tradelevels{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px;margin:8px 0}.tradelevels div{padding:9px;background:#282335;border-radius:8px;overflow-wrap:anywhere}.tradelevels b{display:block;font-size:16px}.signalrow{display:grid;grid-template-columns:1fr auto;gap:5px}.signalrow small{grid-column:1/-1}@media(max-width:760px){aside{display:flex;flex-direction:column}aside>.panel:last-child{order:-1}#rows{max-height:300px}}</style><header><h2>◈ AI QUANT TRADE PRO</h2><small>MEXC FUTURES · ELITE 5.0 · 24h оборот > 400 000 USDT</small></header><p id="status">Подключение...</p><details class="panel"><summary>Диагностика сканера</summary><p id="diagnostics">Ожидание</p></details><main><section><div class="panel"><input id="symbol" value="SOL_USDT"><select id="tf"><option value="Min1">1m</option><option value="Min5">5m</option><option value="Min15">15m</option><option value="Min60">1h</option><option value="Hour4">4h</option><option value="Day1">1d</option></select> <button id="load">График</button><div id="scalphint" style="font-size:20px;font-weight:700;margin-top:12px">ЖДАТЬ · загрузка</div><small id="pressurehint">Давление: —</small><div id="entryhint" style="margin-top:6px;color:#c6a8ff"></div><div id="liveprice" style="font-size:30px;font-weight:700;color:#8ce7b2;margin-top:12px">—</div><details><summary>Binance / MEXC — подробности</summary><div id="binance" style="white-space:pre-line;margin:10px 0;color:#c6a8ff">Ожидание данных</div></details><div id="whale" style="font-size:18px;margin:8px 0">Активность крупных сделок: —</div><small id="quotestatus">Ожидание котировки</small><p id="chartstatus"></p><svg id="chart" viewBox="0 0 600 440"></svg><div id="levels" class="tradelevels">Выберите сигнал</div><small>Сигналы сканера: 1m с подтверждением 5m. Другие интервалы — просмотр графика.</small></div></section><aside><details class="panel"><summary>СТАТИСТИКА ОБУЧЕНИЯ</summary><table><tr><th>TP</th><th>SL</th><th>Win rate</th></tr><tr><td id="wins">—</td><td id="loss">—</td><td id="rate">—</td></tr></table><p id="learning"></p><small>Адаптация рейтинга после 30 завершённых прогнозов в группе. Локальный журнал может сбрасываться.</small></details><details class="panel"><summary>АНАЛИЗ СИГНАЛА</summary><p id="analysis">Выберите сигнал справа.</p><small>Алгоритмический анализ EMA/ATR, не генеративный ИИ.</small></details><div class="panel"><b>СВЕЖИЕ СИГНАЛЫ</b><p><input id="q" placeholder="Поиск токена"><select id="side"><option>Все</option><option>LONG</option><option>SHORT</option></select></p><div id="rows"></div></div></aside></main><script>
const $=x=>document.getElementById(x),fmt=x=>Number(x).toLocaleString('ru-RU',{maximumSignificantDigits:10});let data=[],selected=null,seq=0,chartBusy=false,quoteBusy=false,activeKey='',quoteKey='',lastQuote=null;function marketKey(){let s=$('symbol').value.trim().toUpperCase().replace('/','_');return s.endsWith('_USDT')?s:s+'_USDT'}
function draw(){const root=$('rows');root.replaceChildren();for(const x of data.filter(x=>x.symbol.includes($('q').value.toUpperCase())&&($('side').value==='Все'||x.side===$('side').value))){let a=document.createElement('article');a.classList.add('signalrow');let name=document.createElement('b'),side=document.createElement('b'),meta=document.createElement('small');name.textContent=x.symbol;side.textContent=x.side;meta.textContent='Вход '+fmt(x.entry)+' · RR '+x.net_rr+' · '+new Date(x.timestamp*1000).toLocaleTimeString();a.append(name,side,meta);a.classList.add(x.side==='LONG'?'green':'red');a.onclick=()=>{selected={...x};$('symbol').value=x.symbol;$('tf').value='Min1';load()};root.append(a)}if(!root.children.length)root.textContent='Нет актуальных сигналов по выбранным фильтрам. Причины — в диагностике.'}
async function load(){if(chartBusy)return;chartBusy=true;let id=++seq,s=$('symbol').value.toUpperCase().replace('/','_'),tf=$('tf').value;if(!s.endsWith('_USDT'))s+='_USDT';let key=s+'/'+tf;if(activeKey!==key){activeKey=key;$('chartstatus').textContent='Загрузка '+s;$('chart').replaceChildren();$('levels').textContent='';$('analysis').textContent='Нет выбранного сигнала';}try{let r=await fetch('/chart/'+encodeURIComponent(s)+'/'+tf),d=await r.json();if(id!==seq||marketKey()!==s||$('tf').value!==tf)return;if(!r.ok||d.error)throw Error(d.error||'API error');let a=d.close.map((v,i)=>({c:+v,o:+d.open[i],h:+d.high[i],l:+d.low[i]})).slice(-65);if(!a.length)throw Error('Нет свечей');let x=data.find(v=>v.symbol===s&&Date.now()/1000-v.timestamp<180)||null;if(!x){$('levels').textContent='Нет актуального сигнала';$('analysis').textContent='Нет актуального сигнала';}let prices=a.flatMap(v=>[v.h,v.l]);if(x)prices.push(x.sl,x.tp,(x.tp3??x.tp));let zones=flowSymbol===s&&Date.now()-flowTime<15000&&flowData?[['buy_zone','#facc15','BUY'],['sell_zone','#60a5fa','SELL']].filter(([k])=>flowData[k]):[];for(let [k] of zones){let z=flowData[k];prices.push(z.low,z.high)}let lo=Math.min(...prices),hi=Math.max(...prices),y=v=>390-(v-lo)/(hi-lo||1)*350,svg=$('chart');svg.replaceChildren();function el(tag,attrs,text){let e=document.createElementNS('http://www.w3.org/2000/svg',tag);for(let k in attrs)e.setAttribute(k,attrs[k]);if(text)e.textContent=text;svg.append(e)}for(let i=0;i<6;i++){let v=lo+(hi-lo)*i/5;el('line',{x1:0,x2:510,y1:y(v),y2:y(v),stroke:'#393344'});el('text',{x:515,y:y(v)+4,fill:'#bdb5cc','font-size':10},fmt(v))}for(let [k,col,label] of zones){let z=flowData[k];el('rect',{x:0,y:y(z.high),width:400,height:Math.max(2,y(z.low)-y(z.high)),fill:col,opacity:.13});for(let v of [z.low,z.high])el('line',{x1:0,x2:400,y1:y(v),y2:y(v),stroke:col,'stroke-dasharray':'4 4',opacity:.8});el('text',{x:12,y:Math.max(12,y(z.vwap)-5),fill:col,'font-size':12},'★ '+label+' '+fmt(z.low)+' – '+fmt(z.high))}a.forEach((v,i)=>{let px=8+i*400/a.length,col=v.c>=v.o?'#9ce6bd':'#d38adf';el('line',{x1:px,x2:px,y1:y(v.h),y2:y(v.l),stroke:col});el('rect',{x:px-2,y:Math.min(y(v.o),y(v.c)),width:4,height:Math.max(1,Math.abs(y(v.o)-y(v.c))),fill:col})});if(!x){$('levels').textContent='Нет выбранного сигнала';$('analysis').textContent='Нет выбранного сигнала';}if(x){let tp3=x.tp3??x.tp,tp1=x.tp1??(x.entry+x.tp)/2;for(let [v,col] of [[x.sl,'#a36bd4'],[tp3,'#4da87a']])el('rect',{x:405,y:Math.min(y(v),y(x.entry)),width:100,height:Math.abs(y(v)-y(x.entry)),fill:col,opacity:.22,stroke:col});for(let [name,v,col] of [['SL',x.sl,'#e9a0f4'],['ENTRY',x.entry,'#ffffff'],['TP1',tp1,'#8ce7b2'],['TP2',x.tp,'#8ce7b2'],['TP3',x.tp3,'#8ce7b2']]){if(v==null)continue;el('line',{x1:405,x2:505,y1:y(v),y2:y(v),stroke:col});el('text',{x:405,y:y(v)-4,fill:col,'font-size':10},name+' '+fmt(v))}$('levels').replaceChildren();for(let [label,value,col] of [['ENTRY · '+x.side,x.entry,'#eeeaf7'],['STOP LOSS',x.sl,'#f87171'],['TP1',tp1,'#8ce7b2'],['TP2',x.tp,'#8ce7b2'],['TP3',x.tp3,'#8ce7b2'],['NET RR',x.net_rr,'#c6a8ff']]){let box=document.createElement('div'),cap=document.createElement('small'),val=document.createElement('b');cap.textContent=label;val.textContent=value==null?'—':fmt(value);val.style.color=col;box.append(cap,val);$('levels').append(box)}$('analysis').textContent=x.side+' · рейтинг '+x.score+' · RSI '+x.rsi+' · объём x'+x.relative_volume+' · Расчётный net RR '+x.net_rr+'. Контекст MEXC '+x.flow_context+' / Binance '+x.binance_context+'. Журнал проверяет TP2.'}$('chartstatus').textContent=s+' · '+tf+' · '+fmt(a.at(-1).c)}catch(e){if(id===seq)$('chartstatus').textContent='График не обновлён: '+e.message}finally{chartBusy=false}}
let refreshBusy=false;async function refresh(){if(refreshBusy)return;refreshBusy=true;try{let r=await fetch('/api'),d=await r.json();$('status').textContent=d.error||('Сканирование '+d.scanned+'/'+(d.total||d.scanned)+' · '+new Date(d.updated*1000).toLocaleTimeString());$('diagnostics').textContent=Object.entries(d.diagnostics||{}).map(([k,v])=>({trend:'Тренд',trend_5m:'Тренд 5m',risk_reward:'RR',volume:'Объём',rsi:'RSI',spread:'Спред',api_error:'Ошибка API'}[k]||k)+': '+v).join(' · ');data=d.error||Date.now()/1000-d.updated>300?[]:d.signals;let l=d.learning||{},w=l.TP||0,n=l.SL||0;$('wins').textContent=w;$('loss').textContent=n;$('rate').textContent=w+n?(100*w/(w+n)).toFixed(1)+'%':'—';$('learning').textContent='Открыто '+(l.OPEN||0)+' · Неоднозначно '+(l.AMBIGUOUS||0)+' · Истекло '+(l.TIMEOUT||0)+' · Без входа '+(l.NO_FILL||0)+' · Завершено TP/SL '+(w+n);draw()}catch(e){$('status').textContent='Нет соединения';data=[];draw()}finally{refreshBusy=false}}$('q').oninput=draw;$('side').onchange=draw;$('load').onclick=()=>{selected=null;load()};$('tf').onchange=load;let quoteTime=0;async function quote(){let s=marketKey();if(quoteKey!==s){quoteKey=s;lastQuote=null;$('liveprice').textContent='—';$('quotestatus').textContent='Ожидание котировки '+s}if(quoteBusy)return;quoteBusy=true;try{let r=await fetch('/quote/'+encodeURIComponent(s),{cache:'no-store'}),d=await r.json();if(marketKey()!==s)return;if(!r.ok||!Number.isFinite(d.price)||d.price<=0)throw Error('Нет цены');$('liveprice').textContent=fmt(d.price)+' USDT';$('liveprice').style.color=lastQuote!==null&&d.price<lastQuote?'#e9a0f4':'#8ce7b2';lastQuote=d.price;quoteTime=Date.now();$('quotestatus').textContent='Получено '+new Date(d.received*1000).toLocaleTimeString()}catch(e){if(marketKey()===s){quoteTime=0;$('quotestatus').textContent='Котировка не обновлена; последняя цена может быть устаревшей'}}finally{quoteBusy=false}}
let flowBusy=false,flowData=null,flowSymbol='',flowTime=0;async function flow(){if(flowBusy)return;flowBusy=true;let s=marketKey();try{let r=await fetch('/flow/'+encodeURIComponent(s),{cache:'no-store'}),d=await r.json();if(marketKey()!==s)return;flowData=r.ok?d:null;flowSymbol=s;flowTime=Date.now();let e=$('whale');e.style.color=d.status==='buy'?'#facc15':d.status==='sell'?'#60a5fa':'#a7a0b7';e.replaceChildren();let shown=false;for(let [key,color,label] of [['buy_zone','#facc15','★ Крупные агрессивные покупки'],['sell_zone','#60a5fa','★ Крупные агрессивные продажи']]){let z=d[key];if(!z)continue;shown=true;let line=document.createElement('div');line.style.color=color;line.style.marginBottom='8px';line.textContent=(ready&&aligned?'★ ':'')+label+' · '+fmt(z.low)+' – '+fmt(z.high)+' USDT'; e.append(line)}if(!shown)e.textContent='Недостаточно данных о крупных сделках';else{let note=document.createElement('small');note.textContent='Последние 5 минут, до 100 сделок. '+(d.status==='buy'?'Преобладают покупки':d.status==='sell'?'Преобладают продажи':'Без выраженного дисбаланса');e.append(note)}}catch(e){if(marketKey()===s){flowData=null;flowTime=0;$('whale').textContent='Данные крупных сделок недоступны'}}finally{flowBusy=false}}
let bnBusy=false,bnSymbol='';let pressure=null;
function scalpHint(){let s=marketKey(),e=$('scalphint'),x=data.find(v=>v.symbol===s&&Date.now()/1000-v.timestamp<180),b=pressure&&pressure.symbol===s&&Date.now()-pressure.time<90000?pressure.bias:null,m=flowSymbol===s&&Date.now()-flowTime<15000&&flowData?flowData.status:null;let votes=[b==='BUY'?1:b==='SELL'?-1:0,m==='buy'?1:m==='sell'?-1:0];let side=x?(x.side==='LONG'?1:-1):0;let opposed=side&&votes.includes(-side),aligned=side&&votes.includes(side);let price=quoteKey===s&&Date.now()-quoteTime<5000?lastQuote:null;let valid=price!=null&&x&&side*(price-x.sl)>0&&side*(x.tp1-price)>0&&Math.abs(price-x.entry)<=Math.abs(x.entry-x.sl)*.25;let rr=x&&price!=null?(side*(x.tp-price)-(x.friction||0))/(side*(price-x.sl)+(x.friction||0)):null;let ready=x&&valid&&!opposed&&rr>=1.2;let label=ready?x.side:'ЖДАТЬ';e.style.color=ready?(side===1?'#8ce7b2':'#f87171'):'#c6a8ff';e.textContent=(ready&&aligned?'★ ':'')+label+' · '+(ready?(aligned?'Поток подтверждает сигнал':'Тренд подтверждён, поток не подтвердил') : x?(opposed?'Поток против сигнала':price==null?'Нет свежей цены':!valid?'Цена вне зоны входа':'Недостаточный RR'):'Нет свежего подтверждённого входа');$('entryhint').textContent=x?'Зона входа: '+fmt(x.entry-Math.abs(x.entry-x.sl)*.25)+' – '+fmt(x.entry+Math.abs(x.entry-x.sl)*.25)+(rr!=null&&Number.isFinite(rr)&&rr>0?' · Текущий RR '+rr.toFixed(2):''):'';$('pressurehint').textContent='Давление: '+(votes.includes(1)&&votes.includes(-1)?'противоречивое':votes.includes(1)?'покупки':votes.includes(-1)?'продажи':b||m?'нейтральное / не выражено':'нет данных');}
async function bn(){let s=marketKey();if(bnSymbol!==s){bnSymbol=s;pressure=null;$('binance').textContent='Загрузка'}if(bnBusy)return;bnBusy=true;try{let r=await fetch('/binance/'+encodeURIComponent(s),{cache:'no-store'}),d=await r.json();if(marketKey()!==s)return;if(!r.ok||d.error)throw Error();pressure={symbol:s,bias:d.bias,time:Math.min(Date.now(),Number(d.timestamp)+300000)};$('binance').textContent='Binance: '+(d.bias==='BUY'?'давление покупок':d.bias==='SELL'?'давление продаж':'нет явного направления')}catch(e){if(marketKey()===s){pressure=null;$('binance').textContent='Binance недоступен. Используется поток MEXC, если доступен.'}}finally{bnBusy=false;scalpHint()}}
setInterval(scalpHint,1000);
bn();setInterval(bn,60000);setInterval(()=>{if(bnSymbol!==marketKey())bn()},1000);flow();setInterval(flow,5000);refresh();load();quote();setInterval(refresh,5000);setInterval(()=>{quote();load()},1000);
</script></html>'''
if __name__=='__main__':
 threading.Thread(target=loop,daemon=True).start()
 app.run(host='0.0.0.0',port=int(os.getenv('PORT','10000')))
