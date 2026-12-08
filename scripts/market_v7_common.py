"""GitHub Actions publisher shared by price and OHLC. Standard library only.
mosquitto-clients must be installed by workflow. Public demo brokers are untrusted.
"""
import json, math, os, subprocess, time, urllib.parse, urllib.request

BASE=os.environ.get('MQTT_TOPIC_BASE','btc/javado13_0922709/v7').strip('/')
BROKERS=(('broker.emqx.io',1883),('broker.hivemq.com',1883))
MARKETS={
 'BTC':('bitcoin','XBTUSD'),
 'ETH':('ethereum','ETHUSD'),
 'SOL':('solana','SOLUSD'),
 'XRP':('ripple','XRPUSD'),
 'ADA':('cardano','ADAUSD'),
 'DOGE':('dogecoin','XDGUSD'),
}
INTERVALS={'1H':60,'4H':240,'1D':1440,'1W':10080}


def fetch_json(url,headers=None,cap=600000):
    h={'Accept':'application/json','User-Agent':'BTC-Monitor-v7-Data/1.0'}
    if headers:h.update(headers)
    request=urllib.request.Request(url,headers=h)
    with urllib.request.urlopen(request,timeout=18) as response:
        raw=response.read(cap+1)
    if len(raw)>cap:raise ValueError('Response too large')
    return json.loads(raw.decode('utf-8'))


def valid_price(x):
    try:
        value=float(x)
        return math.isfinite(value) and 0<value<100000000
    except (ValueError,TypeError,OverflowError):return False


def publish_all(topic,payload):
    if isinstance(payload,dict):payload=json.dumps(payload,separators=(',',':'),allow_nan=False)
    if not isinstance(payload,str):payload=str(payload)
    delivered=[]
    for broker,port in BROKERS:
        try:
            subprocess.run(['mosquitto_pub','-h',broker,'-p',str(port),
                            '-q','1','-r','-t',topic,'-m',payload],
                           check=True,timeout=18,capture_output=True)
            delivered.append(broker)
        except Exception as exc:
            print('WARN publish',broker,topic,str(exc),flush=True)
    if not delivered:raise RuntimeError('No broker accepted topic '+topic)
    print('PUBLISHED',topic,'to',','.join(delivered),flush=True)
    return delivered


def coingecko_quotes():
    ids=','.join(v[0] for v in MARKETS.values())
    params={'ids':ids,'vs_currencies':'usd','include_24hr_change':'true'}
    url='https://api.coingecko.com/api/v3/simple/price?'+urllib.parse.urlencode(params)
    key=os.environ.get('CG_DEMO_API_KEY','').strip()
    headers={'x-cg-demo-api-key':key} if key else None
    return fetch_json(url,headers,cap=50000)


def kraken_ticker(pair):
    data=fetch_json('https://api.kraken.com/0/public/Ticker?'+
                    urllib.parse.urlencode({'pair':pair}),cap=20000)
    if data.get('error'):raise ValueError(str(data['error']))
    results=data.get('result',{})
    if not results:raise ValueError('No ticker: '+pair)
    price=next(iter(results.values()))['c'][0]
    if not valid_price(price):raise ValueError('Invalid ticker quote')
    return float(price)


def kraken_candles(pair,asset,tf):
    url='https://api.kraken.com/0/public/OHLC?'+urllib.parse.urlencode(
        {'pair':pair,'interval':INTERVALS[tf]})
    data=fetch_json(url,cap=600000)
    if data.get('error'):raise ValueError(str(data['error']))
    items=[v for k,v in data.get('result',{}).items() if k!='last']
    if len(items)!=1 or not isinstance(items[0],list):raise ValueError('No candle array')
    rows=items[0][-26:]
    if len(rows)<2:raise ValueError('Not enough candle rows')
    out={'asset':asset,'tf':tf,'src':'KRAKEN','open':True,
         't':[],'o':[],'h':[],'l':[],'c':[]}
    for row in rows:
        stamp=int(row[0])*1000
        o,h,l,c=(float(row[k]) for k in (1,2,3,4))
        if not all(valid_price(n) for n in (o,h,l,c)):
            raise ValueError('Invalid OHLC values')
        if h<max(o,c) or l>min(o,c):raise ValueError('OHLC ordering invalid')
        if out['t'] and stamp<=out['t'][-1]:raise ValueError('Bad OHLC timestamps')
        for k,v in (('t',stamp),('o',o),('h',h),('l',l),('c',c)):
            out[k].append(v)
    return out
