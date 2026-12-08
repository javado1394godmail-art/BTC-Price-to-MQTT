#!/usr/bin/env python3
"""Publish compact OHLC JSON for six assets x four timeframes every 30 minutes."""
import time
from market_v7_common import BASE,MARKETS,INTERVALS,kraken_candles,publish_all


def main():
    successes=0;failures=0
    for ticker,(_,pair) in MARKETS.items():
        for tf in INTERVALS:
            try:
                data=kraken_candles(pair,ticker,tf)
                topic=BASE+'/'+ticker.lower()+'/candles/'+tf.lower()
                publish_all(topic,data)
                successes+=1
            except Exception as e:
                failures+=1
                print('WARN candle failed',ticker,tf,repr(e),flush=True)
            time.sleep(.45)
    print('CANDLES COMPLETE',successes,'ok,',failures,'failed',flush=True)
    if successes<4:raise RuntimeError('Too few candles published')

if __name__=='__main__':main()
