#!/usr/bin/env python3
"""A SINGLE batched CoinGecko request for six crypto spot prices, 5-min schedule.
Kraken Ticker supplies a per-market fallback. No fake 24h changes when unavailable.
"""
import time
from market_v7_common import (MARKETS,BASE,coingecko_quotes,
                              kraken_ticker,valid_price,publish_all)

def build_quotes(cg=None,now=None):
    if now is None:now=int(time.time())
    results={}
    for ticker,(cg_id,pair) in MARKETS.items():
        item=(cg or {}).get(cg_id,{})
        p=item.get('usd')
        if valid_price(p):
            c=item.get('usd_24h_change')
            try:
                c=float(c)
                if not -100<=c<=10000:c=None
            except (TypeError,ValueError):c=None
            results[ticker]={'asset':ticker,'p':float(p),'ch':c,'ts':now,'src':'CG'}
        else:
            try:
                p=kraken_ticker(pair)
                results[ticker]={'asset':ticker,'p':p,'ch':None,'ts':now,'src':'KRAKEN'}
            except Exception as e:
                print('WARN quote unavailable:',ticker,repr(e),flush=True)
    return results


def main():
    try:cg=coingecko_quotes()
    except Exception as e:
        print('WARN CoinGecko unavailable, Kraken fallbacks:',repr(e),flush=True)
        cg={}
    quotes=build_quotes(cg)
    if not quotes:raise RuntimeError('No valid quotes; do not publish nulls')
    delivered=0
    for ticker,data in quotes.items():
        try:
            publish_all(BASE+'/'+ticker.lower()+'/live',data)
            delivered+=1
        except Exception as e:print('ERROR',ticker,repr(e),flush=True)
    if delivered==0:raise RuntimeError('No quote delivered anywhere')
    print('PRICE RUN COMPLETE',delivered,'of',len(MARKETS),flush=True)

if __name__=='__main__':main()
