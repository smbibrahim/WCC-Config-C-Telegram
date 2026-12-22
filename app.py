import os, math, threading, time
from flask import Flask, request, jsonify
import requests
app=Flask(__name__)
lock=threading.Lock()
seen={}
@app.get('/health')
def health():
    return jsonify(ok=True)
def decode(d):
    if d.get('ticker') not in ('ICPUSDT.P','ICPUSDT'):
        raise ValueError('unsupported ticker')
    msg=d['message']
    kind=msg.split('|',1)[0]
    if kind in ('WCC_CLOSE_LONG','WCC_CLOSE_SHORT'):
        return msg.split('|',1)[1].replace('~','\n')
    if kind not in ('WCC_LONG','WCC_SHORT'):
        raise ValueError('unsupported signal')
    _,tp,sl,lev,margin,mult,template=msg.split('|',6)
    price=float(d['price'])*float(mult)
    tp,sl=float(tp),float(sl)
    if not math.isfinite(price) or price<=0 or not 0<tp<100 or not 0<sl<100 or not 1<=int(lev)<=20 or margin not in ('Isolated','Cross'):
        raise ValueError('invalid parameters')
    sign=1 if kind=='WCC_LONG' else -1
    vals={'entry':f'{price:.3f}','tp':f'{price*(1+sign*tp/100):.3f}','sl':f'{price*(1-sign*sl/100):.3f}','leverage':lev,'margin':margin}
    for k,v in vals.items():
        template=template.replace('{'+k+'}',v)
    return template.replace('~','\n')
@app.post('/webhook')
def webhook():
    try:
        d=request.get_json(force=True)
        msg=decode(d)
        key=(d['ticker'],d['time'],d['order_id'],d['message'],d['price'])
    except (ValueError,KeyError,TypeError,AttributeError):
        return jsonify(error='invalid payload'),400
    with lock:
        now=time.monotonic()
        for k in list(seen):
            if now-seen[k]>86400: del seen[k]
        if key in seen: return jsonify(ok=True,duplicate=True)
        try:
            r=requests.post('https://api.telegram.org/bot'+os.environ['TELEGRAM_BOT_TOKEN']+'/sendMessage',json={'chat_id':os.environ['TELEGRAM_CHAT_ID'],'text':msg},timeout=8)
            if not r.ok or not r.json().get('ok'): return jsonify(error='telegram rejected'),502
        except (requests.RequestException,ValueError,KeyError):
            return jsonify(error='telegram unavailable'),502
        seen[key]=now
    return jsonify(ok=True)
