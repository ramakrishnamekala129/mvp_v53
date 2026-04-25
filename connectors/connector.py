# import MetaTrader5 as mt5
import warnings
import math
import json
import logging
import yaml
import threading
import atexit
import enum
import pandas as pd
from finta import TA
import pymongo
import asyncio
import aiohttp

from models import *
from urllib.parse import parse_qs,urlparse
import os
from dateutil.relativedelta import relativedelta
import time
from typing import *
import typing
import requests
try:
    from TradeMaster import TradeHub as Aliceblue
except ImportError:
    from pya3 import Aliceblue
import pyotp
import datetime
import numpy as np
import sqlite3
import concurrent.futures
import platform
import pathlib
import hashlib
from rkindicator import *

import upstox_client
from upstox_client import ApiClient, Configuration

if platform.system()=='Windows':
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

# mt5.initialize()
warnings.filterwarnings('ignore')
'''tf={"1m": mt5.TIMEFRAME_M1, "2m": mt5.TIMEFRAME_M2, "3m": mt5.TIMEFRAME_M3,
                         "4m": mt5.TIMEFRAME_M4, "5m": mt5.TIMEFRAME_M5, "6m": mt5.TIMEFRAME_M6,
                         "10m": mt5.TIMEFRAME_M10, "15m": mt5.TIMEFRAME_M15,"30m": mt5.TIMEFRAME_M30,
                         "1h": mt5.TIMEFRAME_H1,"4h": mt5.TIMEFRAME_H4, "1D": mt5.TIMEFRAME_D1}'''
logger = logging.getLogger()
from collections import namedtuple


#Instrument = namedtuple('Instrument', ['exchange', 'token', 'symbol','name', 'expiry', 'lot_size'])

Instrument = namedtuple('Instrument', ['exchange', 'token', 'symbol', 'name', 'expiry', 'lot_size'])


class TransactionType(enum.Enum):
    Buy = 'BUY'
    Sell = 'SELL'

class LiveFeedType(enum.IntEnum):
    MARKET_DATA     = 1
    COMPACT         = 2
    SNAPQUOTE       = 3
    FULL_SNAPQUOTE  = 4

class OrderType(enum.Enum):
    Market = 'MKT'
    Limit = 'L'
    StopLossLimit = 'SL'
    StopLossMarket = 'SL-M'

class ProductType(enum.Enum):
    Intraday = 'MIS'
    Delivery = 'CNC'
    CoverOrder = 'CO'
    BracketOrder = 'BO'
    Normal = 'NRML'

# ── Upstox API wrapper ───────────────────────────────────────────────────────
# Wraps the Upstox ApiClient so it can be passed around as `self.api`
# and exposes helper methods with the same call-shape used in Exchange.
class UpstoxApiWrapper:
    """Thin wrapper around upstox_client.ApiClient providing helper methods
    that replace the old Shoonya NorenApi surface used inside Exchange."""

    def __init__(self, api_client: ApiClient):
        self._client = api_client
        self._history_api = upstox_client.HistoryV3Api(api_client)
        self._market_quote_api = upstox_client.MarketQuoteApi(api_client)
        # Streamer is set up separately via start_websocket()
        self._streamer = None
        self._subscribed_instruments: list = []

    # ── Historical candles ──────────────────────────────────────────────────
    def get_time_price_series(self, exchange: str, token: str,
                              starttime: float, endtime: float,
                              interval: str = "1") -> list:
        """Fetch complete OHLCV candles via Upstox HistoryV3Api.

        Automatically merges:
          • Historical candles  (get_historical_candle_data1) — past sessions
          • Intraday candles    (get_intra_day_candle_data)   — today's live data

        Upstox's historical API returns data up to *yesterday*; the intraday
        API covers *today only*.  Combining both gives gapless OHLCV for the
        entire requested range.

        Parameters mirror the old Shoonya signature so callers need no changes.
        `exchange` and `token` together form the Upstox instrument key, e.g.
        exchange='NSE_INDEX', token='Nifty Bank'  →  'NSE_INDEX|Nifty Bank'
        """
        try:
            instrument_key = f"{exchange}|{token}"
            from_date = datetime.datetime.fromtimestamp(starttime).strftime('%Y-%m-%d')
            to_date   = datetime.datetime.fromtimestamp(endtime).strftime('%Y-%m-%d')

            # Upstox V3 signature: (instrument_key, unit, interval, to_date, from_date)
            # unit='minutes' or 'days'; interval='1', '5', '15', '30', '60', etc.
            unit_map = {
                "1":   ("minutes", "1"),  "2":  ("minutes", "2"),
                "3":   ("minutes", "3"),  "5":  ("minutes", "5"),
                "10":  ("minutes", "10"), "15": ("minutes", "15"),
                "30":  ("minutes", "30"), "60": ("minutes", "60"),
                "75":  ("minutes", "75"), "120":("minutes", "120"),
                "D":   ("days",    "1"),
            }
            unit, intv = unit_map.get(str(interval), ("minutes", "1"))

            all_candles: list = []

            # ── 1. Historical candles (yesterday and before) ─────────────────
            try:
                hist_resp = self._history_api.get_historical_candle_data1(
                    instrument_key, unit, intv, to_date, from_date
                )
                all_candles.extend(hist_resp.data.candles or [])
            except Exception as e:
                logger.warning(f"[UpstoxApiWrapper] Historical candles error for {instrument_key}: {e}")

            # ── 2. Intraday candles (today's live session) ───────────────────
            today_str = datetime.date.today().strftime('%Y-%m-%d')
            if to_date >= today_str:          # requested range includes today
                try:
                    intra_resp = self._history_api.get_intra_day_candle_data(
                        instrument_key, unit, intv
                    )
                    all_candles.extend(intra_resp.data.candles or [])
                except Exception as e:
                    logger.warning(f"[UpstoxApiWrapper] Intraday candles error for {instrument_key}: {e}")

            if not all_candles:
                return []

            # ── 3. Convert, deduplicate, sort ────────────────────────────────
            records = {}   # keyed by unix-timestamp to deduplicate overlaps
            for c in all_candles:
                try:
                    ts = pd.to_datetime(c[0])
                    epoch = int(ts.timestamp())
                    records[epoch] = {
                        'time':  ts.strftime('%d-%m-%Y %H:%M:%S'),
                        'into':  str(c[1]),        # open
                        'inth':  str(c[2]),        # high
                        'intl':  str(c[3]),        # low
                        'intc':  str(c[4]),        # close
                        'intv':  str(int(c[5])),   # volume
                        'ssboe': str(epoch),
                    }
                except Exception:
                    continue

            # Return sorted newest-first (Upstox default) so downstream
            # iloc[-1] patterns and concat logic remain correct.
            sorted_records = [records[k] for k in sorted(records.keys(), reverse=True)]
            return sorted_records

        except Exception as e:
            logger.error(f"[UpstoxApiWrapper] get_time_price_series error: {e}")
            return []

    # ── Live quote (fallback for get_quotes) ────────────────────────────────
    def get_quotes(self, exchange: str, token: str) -> dict:
        """Fetch a snapshot quote for a single instrument."""
        try:
            instrument_key = f"{exchange}|{token}"
            resp = self._market_quote_api.ltp(instrument_key, '2.0')
            
            ltp = 0
            if hasattr(resp, 'data') and resp.data:
                # Upstox returns keys as 'EXCHANGE:TRADINGSYMBOL' instead of the requested token
                # Since we only ask for 1 token here, just get the first/only value in the dict
                data_dict = resp.data if isinstance(resp.data, dict) else vars(resp.data)
                if data_dict:
                    first_val = list(data_dict.values())[0]
                    if hasattr(first_val, 'last_price'):
                        ltp = first_val.last_price
                    elif isinstance(first_val, dict):
                        ltp = first_val.get('last_price', 0)
                        
            return {'lp': str(ltp)}
        except Exception as e:
            logger.error(f"[UpstoxApiWrapper] get_quotes error: {e}")
            return {'lp': '0'}

    # ── WebSocket / Streamer ────────────────────────────────────────────────
    def start_websocket(self, subscribe_callback=None,
                        order_update_callback=None,
                        socket_open_callback=None,
                        socket_close_callback=None,
                        socket_error_callback=None):
        """Start the Upstox MarketDataStreamerV3 in a background thread."""
        self._subscribe_callback  = subscribe_callback
        self._open_callback       = socket_open_callback
        self._close_callback      = socket_close_callback
        self._error_callback      = socket_error_callback

        def _launch():
            try:
                if not self._subscribed_instruments:
                    logger.warning("[UpstoxApiWrapper] No instruments to subscribe — streamer not started.")
                    return
                self._streamer = upstox_client.MarketDataStreamerV3(
                    self._client,
                    self._subscribed_instruments,
                    "ltpc"
                )
                if subscribe_callback:
                    self._streamer.on("message", self._on_message)
                if socket_open_callback:
                    self._streamer.on("open", self._on_open)
                if socket_close_callback:
                    self._streamer.on("close", self._on_close)
                if socket_error_callback:
                    self._streamer.on("error", socket_error_callback)
                self._streamer.connect()
            except Exception as e:
                logger.error(f"[UpstoxApiWrapper] Streamer error: {e}")

        t = threading.Thread(target=_launch, daemon=True)
        t.start()

    def _on_message(self, msg):
        """Translate Upstox feed message → Shoonya-style dict then call back."""
        try:
            # Upstox ltpc feed: {'instrument_key': '...', 'last_price': ..., ...}
            feeds = msg.get('feeds', {})
            for instrument_key, feed_data in feeds.items():
                ltpc = feed_data.get('ltpc') or feed_data.get('ltp') or {}
                lp = ltpc.get('ltp') or ltpc.get('last_price')
                if lp is None:
                    continue
                # Convert instrument_key back to exchange|token format
                parts = instrument_key.split('|', 1)
                exch  = parts[0] if len(parts) == 2 else ''
                tok   = parts[1] if len(parts) == 2 else instrument_key
                shoonya_msg = {
                    'e': exch,
                    'tk': tok,
                    'lp': str(lp)
                }
                if self._subscribe_callback:
                    self._subscribe_callback(shoonya_msg)
        except Exception as e:
            logger.error(f"[UpstoxApiWrapper] _on_message error: {e}")

    def _on_open(self, *args):
        if self._open_callback:
            self._open_callback()

    def _on_close(self, *args):
        if self._close_callback:
            self._close_callback()

    def subscribe(self, instruments):
        """Add instruments to the streamer (or queue them for when it starts)."""
        if isinstance(instruments, str):
            instruments = [instruments]
        new = [i for i in instruments if i not in self._subscribed_instruments]
        self._subscribed_instruments.extend(new)
        if self._streamer is not None and new:
            try:
                self._streamer.subscribe(new, "ltpc")
            except Exception as e:
                logger.error(f"[UpstoxApiWrapper] subscribe error: {e}")

    def unsubscribe(self, instruments):
        if isinstance(instruments, str):
            instruments = [instruments]
        if self._streamer is not None:
            try:
                self._streamer.unsubscribe(instruments)
            except Exception as e:
                logger.error(f"[UpstoxApiWrapper] unsubscribe error: {e}")



class Exchange:
    def __init__(self, api, db, cred, reapi, sessionusertoken):
        # Wrap the raw upstox_client.ApiClient in our compatibility shim
        if isinstance(api, upstox_client.ApiClient):
            api = UpstoxApiWrapper(api)
        if isinstance(reapi, upstox_client.ApiClient):
            reapi = UpstoxApiWrapper(reapi)
            
        self.api = api
        self.reapi = reapi
        self._shutdown_event = threading.Event()
        atexit.register(self._shutdown_event.set)
        self.cred = cred
        self.db = db
        self.real = False
        self.deltasym = {}
        self.fyers = {}
        self.zerodha = {}
        self.dhan = {}
        self.smc = {}
        self.mofs = {}
        self.angelone = {}
        self.alice = dict()
        self.shoonya = dict()
        self.mstock = {}
        self.testmode = False
        self.sessionusertoken = sessionusertoken
        self.warm_option_chains = {} # Store pre-fetched option chain data
        
        # ── Symbol master downloads — Background Daemon ────────────────────────
        self._masters_ready = threading.Event()
        self._master_results = {}
        
        def _bg_load_masters():
            start_total = time.time()
            _cache_dir = pathlib.Path('cache')
            _cache_dir.mkdir(exist_ok=True)

            def _cached_read(name, url, reader, ttl_hours=20):
                s = time.time()
                key = hashlib.md5(url.encode()).hexdigest()
                path = _cache_dir / key
                df = None
                if path.exists():
                    age = (datetime.datetime.now() - datetime.datetime.fromtimestamp(path.stat().st_mtime))
                    if age.total_seconds() < ttl_hours * 3600:
                        try:
                            df = pd.read_pickle(path)
                        except: pass
                
                if df is None:
                    try:
                        df = reader(url)
                        df.to_pickle(path)
                        print(f'[init] {name} downloaded in {time.time()-s:.2f}s')
                    except Exception as e:
                        print(f'[init] {name} download failed: {e}')
                        df = pd.DataFrame()
                else:
                    print(f'[init] {name} loaded from cache in {time.time()-s:.2f}s')
                return df

            _fetches = [
                ('upstoxmaster',    'https://assets.upstox.com/market-quote/instruments/exchange/complete.csv.gz', pd.read_csv),
                ('kite',            'https://api.kite.trade/instruments', pd.read_csv),
                ('fyers_nse_fo',    'https://public.fyers.in/sym_details/NSE_FO_sym_master.json',  lambda u: pd.read_json(u).T),
                ('fyers_nse_cm',    'https://public.fyers.in/sym_details/NSE_CM_sym_master.json',  lambda u: pd.read_json(u).T),
                ('fyers_bse_fo',    'https://public.fyers.in/sym_details/BSE_FO_sym_master.json',  lambda u: pd.read_json(u).T),
                ('fyers_bse_cm',    'https://public.fyers.in/sym_details/BSE_CM_sym_master.json',  lambda u: pd.read_json(u).T),
                ('fyers_mcx',       'https://public.fyers.in/sym_details/MCX_COM_sym_master.json', lambda u: pd.read_json(u).T),
            ]
            
            with concurrent.futures.ThreadPoolExecutor(max_workers=15) as _pool:
                _futs = {k: _pool.submit(_cached_read, k, url, fn) for k, url, fn in _fetches}
                
                for k, fut in _futs.items():
                    self._master_results[k] = fut.result()

            self.tokdf              = pd.DataFrame()
            self.upstoxsymbolmaster = self._master_results.get('upstoxmaster', pd.DataFrame())
            self.kiteSymboldf       = self._master_results.get('kite', pd.DataFrame())
            self.Fyers_NSE = pd.concat([self._master_results.get('fyers_nse_fo', pd.DataFrame()), self._master_results.get('fyers_nse_cm', pd.DataFrame())], ignore_index=True)
            self.Fyers_BSE = pd.concat([self._master_results.get('fyers_bse_fo', pd.DataFrame()), self._master_results.get('fyers_bse_cm', pd.DataFrame())], ignore_index=True)
            self.Fyers_MCX = self._master_results.get('fyers_mcx', pd.DataFrame())
            self.angelone_scripts   = pd.DataFrame()
            self.samlist            = []
            
            print(f'[init] Background master data load completed in {time.time()-start_total:.2f}s')
            self._masters_ready.set()

        # Start background load
        threading.Thread(target=_bg_load_masters, daemon=True).start()
        self.orders_collection = self.db["orders"]
        self.users_collection = self.db["users"]
        self.apis_collection = self.db["apis"]
        self.positions_collection = self.db["positions"]
        self.strategy_collection = self.db["strategies"]
        self.eqstrategy_collection = self.db["eqstrategies"]
        self.opositions_collection=self.db['Opositions']
        self.epositions_collection=self.db['Epositions']
        self.history_collection = self.db["historical"]
        self.payreceipt_collection=self.db['payreceipt']
        self.subscriptionperiod_collection=self.db['subscriptionperiod']
        self.admincontrol_collection=self.db['admincontrol']
        self.stockstoday_collection=self.db['stocktoday']
        self.strategyinput_collection=self.db['strategyinput']
        self.broker_collection=self.db['broker']
        self.topbottomlist=False
        self.equitytime=0
        self.dupper={}
        self.eqlastupdate=0
        self.fibsdf={}
        # Start background master data load
        threading.Thread(target=_bg_load_masters, daemon=True).start()
        
        # Start background option chain warmup
        threading.Thread(target=self._bg_warm_option_chains, daemon=True).start()

        self.userstockcount={}
        self.userstocklist={}
        self.currentstocklist=[]
        self.newsignalstocklist=[]
        self.equitytransformer={}
        self.inverseequitytransformer={}
        self.topbottomsymbol=[]
        self.topbottombuylist=[]
        self.topbottomselllist=[]
        self.atmstrikelist={}
        self.breakoutexitsell={}
        self.fractalbreakout={}
        self.fractalbreakoutsell={}
        self.timestamp=0
        self.dataframe1={}
        self.dataframe2={}
        #self.samcolist=pd.read_csv('https://developers.stocknote.com/doc/ScripMaster.csv')
        #print(self.samcolist)
        self.Nse, self.Cds, self.Mcx, self.Nfo ,self.Bse,self.Bfo= self.contracts()

        # Alice Blue contract masters are loaded on demand; eager preload here
        # breaks startup on newer SDK versions and is not required because
        # contracts() already hydrates exchange data independently.
        self.testalice = None
        ##self.NfoAB=pd.read_csv('https://v2api.aliceblueonline.com/restpy/static/contract_master/NFO.csv')
        #self.NseAB, self.CdsAB, self.McxAB, self.NfoAB = self._ABcontracts()
        self.symbols = ['BANKNIFTY', 'NIFTY', 'CRUDEOIL']
        self.Nselist = list(self.Nse['Symbol'].unique())
        self.Nfolist = list(self.Nfo['Symbol'].unique())
        self.Cdslist = list(self.Cds['Symbol'].unique())
        self.Mcxlist = list(self.Mcx['Symbol'].unique())
        self.Bselist = list(self.Bse['Symbol'].unique())
        self.Bfolist = list(self.Bfo['Symbol'].unique())
        #self.ws=None
        self.sprices = {}
        self.ws = None
        self.session_token = None

        self.date=str(datetime.datetime.now().date())
        self.symbols.extend(list(self.Mcx['TradingSymbol']))
        self.symbols.extend(list(self.Nse['TradingSymbol']))
        self.symbols.extend(list(self.Nfo['TradingSymbol']))
        self.symbols.extend(list(self.Cds['TradingSymbol']))
        self.symbols.extend(list(self.Bse['TradingSymbol']))
        self.symbols.extend(list(self.Bfo['TradingSymbol']))
        self.timeswitch={'1m':'1','2m':'2','3m':'3','5m':'5','10m':'10','15m':'15','30m':'30','75m':'75','1h':'60','2h':'120'}
        self.candleswitch={'1m':500,'2m':500,'3m':500,'5m':1000,'10m':2000,'15m':2000,'30m':5000,'1h':6000,'2h':10000}
        self.controls={'BANKNIFTY':self.admincontrol_collection.find_one({'symbol':"BANKNIFTY"}),
        'NIFTY':self.admincontrol_collection.find_one({'symbol':"NIFTY"}),
        'FINNIFTY':self.admincontrol_collection.find_one({'symbol':"FINNIFTY"}),
        'MIDCPNIFTY':self.admincontrol_collection.find_one({'symbol':"MIDCPNIFTY"}) 
        ,
        'SENSEX':self.admincontrol_collection.find_one({'symbol':"SENSEX"}) }
        
        self.strategyinputs={'EMA':self.strategyinput_collection.find_one({'strategy':"EMA"}),
        'SSALGO':self.strategyinput_collection.find_one({'strategy':"SSALGO"}),
        'SSAUTO':self.strategyinput_collection.find_one({'strategy':"SSAUTO"}),
        'PEMA':self.strategyinput_collection.find_one({'strategy':"PEMA"}),
        'SSEQUITYFNO':self.strategyinput_collection.find_one({'strategy':"SSEQUITYFNO"}),
        'RF':self.strategyinput_collection.find_one({'strategy':"RF"}),
        'EQSSALGO':self.strategyinput_collection.find_one({'strategy':"EQSSALGO"}),
        }
        
        self.breakoutexit={}
        self.dataframes={
        'BANKNIFTY':[],
        'NIFTY':[],
        'SENSEX':[],
        'CRUDEOIL':[],
        'FINNIFTY':[],
        'MIDCPNIFTY':[],

        'BANKNIFTY-I':[],

        'NIFTY-I':[],
        'FINNIFTY-I':[],
        'MIDCPNIFTY-I':[]
        ,
        'SENSEX-I':[]
        ,'BANKNIFTY-II':[],
        'NIFTY-II':[],
        'FINNIFTY-II':[],
        'MIDCPNIFTY-II':[]
        ,
        'SENSEX-II':[]
        ,'BANKNIFTY-III':[],
        'NIFTY-III':[],
        'FINNIFTY-III':[],
        'MIDCPNIFTY-III':[]
        ,
        'SENSEX-III':[]

        }
        self.dataframes1m=dict()
        self.dataframes2m=dict()
        self.dataframes3m=dict()
        #self.dataframes4m=dict()
        self.dataframes5m=dict()
        self.dataframes10m=dict()
        self.dataframes15m=dict()
        self.dataframes30m=dict()
        self.dataframes1h=dict()
        self.dataframes2h=dict()
        self.dataframes4h=dict()
        self.dataframes1d={}
        #self.dataframes1w=dict()
        self.allpos={}
        self.userloggedin=list()
        self.usernotloggedin=list()
        self.alice=dict()
        self.ordersids=[]
        self.tank = []
        self.prices = dict()
        self.candles1m = dict()
        self.candles15m = dict()
        self.mindata = dict()
        self.loadedwatchsymbols = []
        self.oistrikelvldata = {}
        # ── Optimize Symbol Mappings ────────────────────────────────────────
        # Pre-filter master dataframes once to avoid expensive repeated scanning
        # and .dt.date calls inside dictionary comprehensions.
        today = datetime.date.today()
        
        # Pre-filter indices and futures for efficiency
        _nfo_fut = self.Nfo[(self.Nfo['Expiry_'].dt.date >= today) & (self.Nfo['OptionType'] == 'XX')].copy()
        _bfo_fut = self.Bfo[(self.Bfo['Expiry_'].dt.date >= today) & (self.Bfo['OptionType'] == 'XX')].copy()
        _mcx_fut = self.Mcx[(self.Mcx['Expiry_'].dt.date >= today) & (self.Mcx['OptionType'] == 'XX')].copy()

        def _get_token(df, sym, idx=0, col='FToken'):
            try:
                matches = df[df['Symbol'] == sym]
                if not matches.empty:
                    return matches.iloc[idx][col]
            except: pass
            return ""

        self.symbols_tok = {
            'BSE|1': 'SENSEX', 'NSE|26037': 'FINNIFTY', 'NSE|26009': 'BANKNIFTY', 
            'NSE|26074': 'MIDCPNIFTY', 'NSE|26000': 'NIFTY',
            _get_token(_mcx_fut, 'CRUDEOIL'):    'CRUDEOIL',
            _get_token(_bfo_fut, 'SENSEX'):      'SENSEX-I',
            _get_token(_bfo_fut, 'SENSEX', 1):   'SENSEX-II',
            _get_token(_mcx_fut, 'CRUDEOILM'):   'CRUDEOILM',
            _get_token(_mcx_fut, 'SILVERM'):     'SILVERM',
            _get_token(_mcx_fut, 'SILVERMIC'):   'SILVERMIC',
            _get_token(_nfo_fut, 'NIFTY'):       'NIFTY-I',
            _get_token(_nfo_fut, 'NIFTY', 1):    'NIFTY-II',
            _get_token(_nfo_fut, 'BANKNIFTY'):   'BANKNIFTY-I',
            _get_token(_nfo_fut, 'BANKNIFTY', 1): 'BANKNIFTY-II',
            _get_token(_nfo_fut, 'FINNIFTY'):    'FINNIFTY-I',
            _get_token(_nfo_fut, 'FINNIFTY', 1): 'FINNIFTY-II',
            _get_token(_nfo_fut, 'MIDCPNIFTY'):  'MIDCPNIFTY-I',
            _get_token(_nfo_fut, 'MIDCPNIFTY', 1): 'MIDCPNIFTY-II',
        }
        
        self.tok_symbols = {
            'SENSEX': 'BSE|1', 'FINNIFTY': 'NSE|26037', 'BANKNIFTY': 'NSE|26009',
            'MIDCPNIFTY': 'NSE|26074', 'NIFTY': 'NSE|26000',
            'CRUDEOIL':     _get_token(_mcx_fut, 'CRUDEOIL'),
            'NIFTY-I':      _get_token(_nfo_fut, 'NIFTY'),
            'NIFTY-II':     _get_token(_nfo_fut, 'NIFTY', 1),
            'BANKNIFTY-I':  _get_token(_nfo_fut, 'BANKNIFTY'),
            'BANKNIFTY-II': _get_token(_nfo_fut, 'BANKNIFTY', 1),
            'FINNIFTY-I':   _get_token(_nfo_fut, 'FINNIFTY'),
            'FINNIFTY-II':  _get_token(_nfo_fut, 'FINNIFTY', 1),
            'MIDCPNIFTY-I': _get_token(_nfo_fut, 'MIDCPNIFTY'),
            'MIDCPNIFTY-II': _get_token(_nfo_fut, 'MIDCPNIFTY', 1),
            'SENSEX-I':     _get_token(_bfo_fut, 'SENSEX'),
            'SENSEX-II':    _get_token(_bfo_fut, 'SENSEX', 1),
            'CRUDEOILM':    _get_token(_mcx_fut, 'CRUDEOILM'),
            'SILVERM':      _get_token(_mcx_fut, 'SILVERM'),
            'SILVERMIC':    _get_token(_mcx_fut, 'SILVERMIC'),
        }
        self.upstoxtok_symbols = {
            'SENSEX': 'BSE_INDEX|SENSEX', 'FINNIFTY': 'NSE_INDEX|Nifty Fin Service', 
            'BANKNIFTY': 'NSE_INDEX|Nifty Bank', 'MIDCPNIFTY': 'NSE_INDEX|NIFTY MIDCAP 150', 
            'NIFTY': 'NSE_INDEX|Nifty 50',
            'CRUDEOIL':      _get_token(_mcx_fut, 'CRUDEOIL', col='UToken'),
            'NIFTY-I':       _get_token(_nfo_fut, 'NIFTY', col='UToken'),
            'NIFTY-II':      _get_token(_nfo_fut, 'NIFTY', 1, col='UToken'),
            'BANKNIFTY-I':   _get_token(_nfo_fut, 'BANKNIFTY', col='UToken'),
            'BANKNIFTY-II':  _get_token(_nfo_fut, 'BANKNIFTY', 1, col='UToken'),
            'FINNIFTY-I':    _get_token(_nfo_fut, 'FINNIFTY', col='UToken'),
            'FINNIFTY-II':   _get_token(_nfo_fut, 'FINNIFTY', 1, col='UToken'),
            'MIDCPNIFTY-I':  _get_token(_nfo_fut, 'MIDCPNIFTY', col='UToken'),
            'MIDCPNIFTY-II': _get_token(_nfo_fut, 'MIDCPNIFTY', 1, col='UToken'),
            'CRUDEOILM':     _get_token(_mcx_fut, 'CRUDEOILM', col='UToken'),
            'SILVERM':       _get_token(_mcx_fut, 'SILVERM', col='UToken'),
            'SILVERMIC':     _get_token(_mcx_fut, 'SILVERMIC', col='UToken'),
            'SENSEX-I':      _get_token(_bfo_fut, 'SENSEX', col='UToken'),
            'SENSEX-II':     _get_token(_bfo_fut, 'SENSEX', 1, col='UToken'),
        }
        self.upstoxsymbols_tok = {
            'NSE_INDEX|Nifty Fin Service': 'FINNIFTY',
            'NSE_INDEX|Nifty Bank': 'BANKNIFTY',
            'NSE_INDEX|NIFTY MIDCAP 150': 'MIDCPNIFTY',
            'NSE_INDEX|Nifty 50': 'NIFTY',
            'BSE_INDEX|SENSEX': 'SENSEX',
            _get_token(_mcx_fut, 'CRUDEOIL', col='UToken'): 'CRUDEOIL',
            _get_token(_nfo_fut, 'NIFTY', col='UToken'): 'NIFTY-I',
            _get_token(_nfo_fut, 'NIFTY', 1, col='UToken'): 'NIFTY-II',
            _get_token(_nfo_fut, 'BANKNIFTY', col='UToken'): 'BANKNIFTY-I',
            _get_token(_nfo_fut, 'BANKNIFTY', 1, col='UToken'): 'BANKNIFTY-II',
            _get_token(_nfo_fut, 'FINNIFTY', col='UToken'): 'FINNIFTY-I',
            _get_token(_nfo_fut, 'FINNIFTY', 1, col='UToken'): 'FINNIFTY-II',
            _get_token(_nfo_fut, 'MIDCPNIFTY', col='UToken'): 'MIDCPNIFTY-I',
            _get_token(_nfo_fut, 'MIDCPNIFTY', 1, col='UToken'): 'MIDCPNIFTY-II',
            _get_token(_bfo_fut, 'SENSEX', col='UToken'): 'SENSEX-I',
            _get_token(_bfo_fut, 'SENSEX', 1, col='UToken'): 'SENSEX-II',
        }
        
        self.updatelist=True
        self.symbols_expiry = {}
        self.SYMBOLDICT = dict()
        self.oi_data = {'BANKNIFTY': 0, 'NIFTY': 0, 'USDINR': 0}
        self.sublist=list(self.upstoxsymbols_tok.keys())
        self.subscribe_list = []
        self.subscribe_list.extend(self.sublist)

        self.subscribe_slist=[]
        self.stok_symbols = {
            'CRUDEOIL':     _get_token(_mcx_fut, 'CRUDEOIL', col='SToken'),
            'NIFTY-I':      _get_token(_nfo_fut, 'NIFTY', col='SToken'),
            'NIFTY-II':     _get_token(_nfo_fut, 'NIFTY', 1, col='SToken'),
            'BANKNIFTY-I':  _get_token(_nfo_fut, 'BANKNIFTY', col='SToken'),
            'BANKNIFTY-II': _get_token(_nfo_fut, 'BANKNIFTY', 1, col='SToken'),
            'FINNIFTY-I':   _get_token(_nfo_fut, 'FINNIFTY', col='SToken'),
            'FINNIFTY-II':  _get_token(_nfo_fut, 'FINNIFTY', 1, col='SToken'),
            'MIDCPNIFTY-I': _get_token(_nfo_fut, 'MIDCPNIFTY', col='SToken'),
            'MIDCPNIFTY-II': _get_token(_nfo_fut, 'MIDCPNIFTY', 1, col='SToken'),
            'SENSEX-I':     _get_token(_bfo_fut, 'SENSEX', col='SToken'),
            'SENSEX-II':    _get_token(_bfo_fut, 'SENSEX', 1, col='SToken'),
        }
        self.symbols_stok = {v: k for k, v in self.stok_symbols.items()}

        self.Mcxlist=list(self.Mcx['Symbol'].unique())
        self.subscribe_slist = []
        self.subslist=list(self.symbols_stok.keys())
        self.subscribe_slist.extend(self.subslist)
        self.tenstrikes, self.fivestrikes, self.eodstrikes, self.all_oi = {}, {}, {}, {}
        self.Markettime = {
            'NSE': {'start': datetime.time(9, 15, 1, 0), 'end': datetime.time(15, 25, 0, 0)},
            'NFO': {'start': datetime.time(9, 15, 1, 0), 'end': datetime.time(15, 25, 0, 0)},
            'CDS': {'start': datetime.time(9, 0, 1, 0), 'end': datetime.time(16, 55, 0, 0)},
            'MCX': {'start': datetime.time(9, 0, 1, 0), 'end': datetime.time(23, 55, 0, 0)},
        }
        self.stocksunfil=list(self.Nfo[(self.Nfo['OptionType']=='XX') & (self.Nfo['Instrument']=='FUTSTK')]['Symbol'].unique())
        self.nsestocksunfil=[]
        self.stocks=[]
        for i in self.stocksunfil:
            if 'NSETEST' not in i:
                self.stocks.append(i)
        for i in self.stocks:
            self.nsestocksunfil.append(self.Nse[self.Nse['Symbol']==i].to_dict('records')[0])
        #self.nsestocksunfil=pd.DataFrame(self.nsestocksunfil)
        self.websocketretry=0
        self.lastoiupdate = {}
        self.api = api
        self.lastupdate=0
        self.lastupdates={}
        self.feed_opened = False
    
        # Pre-load subscribed instruments (UToken format) before starting streamer
        self.api.subscribe(self.sublist)  # queue UToken keys from upstoxtok_symbols
        self.api.start_websocket(
            order_update_callback=self.event_handler_order_update,
            subscribe_callback=self.event_handler_feed_update,
            socket_open_callback=self.open_callback,
            socket_close_callback=self.close_callback
        )
    
        

        self.oi_ = []
        # self.alloi()

        # self.subscribe_list=['NSE|26000','NSE|26009']

        self.strategies: typing.Dict[int,
                                     typing.Union[TechnicalStrategy, BreakoutStrategy]] = dict()
        self.levelbasedstrats: typing.Dict[int,
                                           typing.Union[HuntLevel, HuntLevel]] = dict()
        self.oibasedstrats: typing.Dict[int,
                                        typing.Union[OILevel, OILevel]] = dict()
        self.breakoutstrats: typing.Dict[int,
                                           typing.Union[HuntLevel, HuntLevel]]=dict()
        self.trades = []
        self.fakeorders={}
        self.positions={}
        self.closedpositions={}
        self.positionsids=[]
        self.ostrategies=[]
        self.marketdays=8
        
        self.logs = []
        self.reconnect = True

        
        # ── Parallel cold-start hist() load ─────────────────────────────────
        # All 12 symbols are fetched concurrently in a BACKGROUND daemon thread.
        # This prevents Upstox API latency from blocking app startup.
        _HIST_SYMBOLS = [
            'BANKNIFTY', 'NIFTY', 'SENSEX', 'FINNIFTY', 'MIDCPNIFTY',
            'NIFTY-I', 'FINNIFTY-I', 'MIDCPNIFTY-I',
            'BANKNIFTY-II', 'NIFTY-II', 'FINNIFTY-II', 'MIDCPNIFTY-II',
        ]
        def _bg_hist_load():
            import time as _time
            _start = _time.time()
            print(f'[init] Background hist() loading {len(_HIST_SYMBOLS)} symbols...')
            with concurrent.futures.ThreadPoolExecutor(max_workers=6) as _hpool:
                futs = {s: _hpool.submit(self.hist, s, tf='1', initial=True) for s in _HIST_SYMBOLS}
                for s, fut in futs.items():
                    try:
                        fut.result(timeout=30)
                        print(f'[init] hist({s}) done')
                    except Exception as e:
                        print(f'[init] hist({s}) failed: {e}')
            print(f'[init] Background hist() completed in {_time.time()-_start:.1f}s')
        threading.Thread(target=_bg_hist_load, daemon=True).start()
        self.dbfile={}
        try:
            with open('db.pkl', 'rb') as file:
                #with open('2023-10-22_NIFTY MIDCAP 150.pkl'.format(datetime.date.today(),option), 'rb') as file:
                self.dbfile = pickle.load(file)
            # Do something with loaded_data
        except FileNotFoundError:
            print("File not found.")
        except EOFError:
            print(f"EOFError while loading data from ")
        except Exception as e:
            print(f"An error occurred: {e}")
        self._start_all_threads()
        print('[init] Exchange __init__ completed - app is READY')

    def _bg_warm_option_chains(self):
        """Warm up option chain data for major indices in the background."""
        try:
            # Wait for master data to be ready
            self._masters_ready.wait()
            # Small delay to ensure API client is fully initialized
            time.sleep(2)
            
            print("[init] Warming up option chains for major indices...")
            from upstox_client import OptionsApi
            opt_api = OptionsApi(self.api._client)
            
            base_keys = {
                'NIFTY': 'NSE_INDEX|Nifty 50',
                'BANKNIFTY': 'NSE_INDEX|Nifty Bank',
                'FINNIFTY': 'NSE_INDEX|Nifty Fin Service'
            }
            
            for symbol, base_key in base_keys.items():
                try:
                    df_sym = self.Nfo[self.Nfo['Symbol'] == symbol]
                    if df_sym.empty: continue
                    
                    # Get nearest expiry
                    expiry_dates = sorted(pd.to_datetime(df_sym['Expiry']).dt.date.unique())
                    if not expiry_dates: continue
                    
                    target_expiry = expiry_dates[0].strftime('%Y-%m-%d')
                    print(f"[init] Pre-fetching {symbol} option chain ({target_expiry})...")
                    
                    oc_resp = opt_api.get_put_call_option_chain(base_key, target_expiry)
                    if hasattr(oc_resp, 'data') and oc_resp.data:
                        # Store in warm_option_chains keyed by symbol
                        self.warm_option_chains[symbol] = oc_resp.data
                        print(f"[init] {symbol} option chain warmed up ({len(oc_resp.data)} strikes)")
                except Exception as e:
                    print(f"[init] Warmup failed for {symbol}: {e}")
        except Exception as e:
            print(f"[init] Option chain warmup thread failed: {e}")

        # ============== Helper Methods ==============

    def _get_active_users(self):
        """Get list of users with active subscriptions"""
        dd = pd.DataFrame(list(self.subscriptionperiod_collection.find()))
        dd['end'] = pd.to_datetime(dd['end'])
        dd['result'] = dd['end'] >= pd.to_datetime(datetime.datetime.now())
        return list(dd[dd['result'] == True]['user'])

    def _get_broker_users(self, broker_name, active_users=None):
        """Get API credentials for users of a specific broker"""
        if active_users is None:
            active_users = self._get_active_users()
        
        users = []
        for user in active_users:
            try:
                broker_info = self.broker_collection.find_one({'user': user})
                if broker_info and broker_info.get('selectedbroker') == broker_name:
                    api_info = self.apis_collection.find_one({'user': user, 'broker': broker_name})
                    if api_info:
                        users.append(dict(api_info))
            except Exception as e:
                print(f"Error getting {broker_name} user info for {user}: {str(e)}")
        return users

    def _get_non_logged_broker_users(self, broker_name):
        """Get users of a broker who are not currently logged in"""
        items = list(self.apis_collection.find({
            'user': {'$nin': self.userloggedin},
            'broker': broker_name
        }))
        self.userloggedin = list(set(self.userloggedin))
        active_users = self._get_active_users()
        
        users = []
        for i in items:
            if i['user'] in active_users:
                j = self.broker_collection.find_one({'user': i['user']})
                if j and j.get('selectedbroker') == broker_name:
                    api_info = self.apis_collection.find_one({'user': i['user'], 'broker': broker_name})
                    if api_info:
                        users.append(dict(api_info))
        return users

    def _update_user_login_state(self, user_id, instance, session_data, broker_dict, success_key):
        """Update user login state based on session data"""
        if instance and session_data and success_key in session_data:
            if not hasattr(self, broker_dict):
                setattr(self, broker_dict, {})
            getattr(self, broker_dict)[user_id] = instance
            if user_id not in self.userloggedin:
                self.userloggedin.append(user_id)
        else:
            if user_id not in self.usernotloggedin:
                self.usernotloggedin.append(user_id)

    def _save_session_to_db(self, collection_name, filter_key, filter_value, session_data):
        """Save session data to database"""
        getattr(self.db, collection_name).update_one(
            {filter_key: filter_value},
            {
                '$set': {
                    'date': str(datetime.datetime.now().date()),
                    **session_data
                }
            },
            upsert=True
        )

    def _get_existing_session(self, collection_name, filter_key, filter_value):
        """Get existing session from database"""
        return getattr(self.db, collection_name).find_one({
            filter_key: filter_value,
            'date': str(datetime.datetime.now().date())
        })

    def _ensure_collection_exists(self, collection_name):
        """Ensure database collection exists"""
        if collection_name not in self.db.list_collection_names():
            self.db.create_collection(collection_name)

    # ============== Broker-Specific Login Handlers ==============

    # ============== Original Thread Start Code (Refactored) ==============

    def _start_all_threads(self):
        """Start all login and background threads"""
        threads = [


            threading.Thread(target=self._dataloader),
            threading.Thread(target=self._positionshold),
            threading.Thread(target=self._datascript),
            #threading.Thread(target=self.equityhisrun),
        ]
        
        for t in threads:
            t.daemon = True
            t.start()

    
    


    def _positionshold(self):
        while True:
            try:
                # Fetch the list of open positions
                g = list(self.opositions_collection.find({'status': {'$in': ['open']}}))
                
                # Initialize a dictionary to hold positions by user
                z = {}
                
                # Group positions by user
                for i in g:
                    if 'user' in i:
                        if i['user'] not in z:
                            z[i['user']] = []
                        del i['_id']
                        z[i['user']].append(i)
                
                # Update self.allpos with the grouped positions
                for user, positions in z.items():
                    if user not in self.allpos:
                        self.allpos[user] = []
                    self.allpos[user] = positions
                for user in list(self.allpos.keys()):
                    if user not in list(z.keys()):
                        self.allpos[user]=[]
                #print(self.allpos)
                time.sleep(2)
            except:
                pass
    def _dataloader(self):
        #tt=self.hist('BANKNIFTY')
        #self.history_collection = self.db["historical"]
        for i in list(self.tok_symbols.keys()):
            self.hist(i, tf="1",initial=True)
        #self.hist('CRUDEOIL', tf="1",initial=True)
        #t=pd.to_timedelta(1, unit='minute')
        #symbols = list(self.tok_symbols.keys()).copy()#['BANKNIFTY', 'NIFTY', 'FINNIFTY','MIDCPNIFTY','BANKNIFTY-I', 'NIFTY-I', 'FINNIFTY-I','MIDCPNIFTY-I','BANKNIFTY-II', 'NIFTY-II', 'FINNIFTY-II','MIDCPNIFTY-II']
        symbols=['FINNIFTY', 'BANKNIFTY','SENSEX', 'MIDCPNIFTY', 'NIFTY', 'CRUDEOIL','SILVER', 'NIFTY-I', 'NIFTY-II', 'BANKNIFTY-I', 'BANKNIFTY-II', 'FINNIFTY-I', 'FINNIFTY-II', 'MIDCPNIFTY-I', 'MIDCPNIFTY-II','SENSEX-I','SENSEX-II', 'CRUDEOILM', 'SILVERM', 'NATURALGAS', 'NATGASMINI']#datadf=list(self.history_collection.find({'symbol':'BANKNIFTY'}).sort('_id', pymongo.DESCENDING).limit(5000))
        #print(datadf)
        #self.dataframes['BANKNIFTY']=[]
        #print(self.dataframes.keys())
        
        while True:
         
            try:
                #print('tannng')
                if ((datetime.datetime.today().weekday() < self.marketdays) and datetime.time(8,59) < datetime.datetime.now().time() and datetime.time(23,40) > datetime.datetime.now().time()) or self.testmode:
                    # Check if it's been more than 2 minutes since the last update
                    #print('juuuuuuuuuuuuuuuuuuuttttttttt')
                    
                    with concurrent.futures.ThreadPoolExecutor() as executor:
                        futures = [executor.submit(lambda symbol: self.hist(symbol, '1', False), symbol) for symbol in symbols]

                        for future in concurrent.futures.as_completed(futures):
                            result = future.result()
                        #print(self.dataframes['BANKNIFTY'])

                        #print('I am done with that')
                        print(self.prices)
                        #print(self.lastupdate)

                        #self.dataframes['BANKNIFTY']=list(self.history_collection.find({'symbol':'BANKNIFTY'}).sort('_id', pymongo.DESCENDING).limit(5000))[::-1]
                        
                        # Pause for 1 second before the next iteration
                #self.api.subscribe(self.subscribe_list)
                time.sleep(1)
            except Exception as e:
                # Print any exception that occurs during data loading
                print(f'Data Loader Error: {e}')
                #print(symbols)
                time.sleep(30)
                pass


    def _symboltransformmonthfut(self,date,symbol):
        if 'Current Month' in date:
            return symbol.upper()+'-I'
        elif 'Next Month' in date:
            return symbol.upper()+'-II'
        elif 'Third Month' in date:
            return symbol.upper()+'-III'

    def process_strategy(self,trade):
        #if trade['user'] in list(self.alice.keys()):
        #if (trade['status'] != 'closed' ):
            #print('hello')
        if trade['strategy']=='FRACTALNUBIATIMEHEDGEORDER':
            self.FRACTALNUBIATIMEHEDGEORDER(trade)

    def _datascript(self):
        
        self.api.subscribe(self.subscribe_list)
        while not self._shutdown_event.is_set():
            try:
                
                mains = list(self.strategy_collection.find({'$or': [{'status': {'$in': ['opened', 'paused']}}, {'position': 'in'}]}))

                with concurrent.futures.ThreadPoolExecutor() as executor:
                    executor.map(self.process_strategy, mains)
                if self.testmode:
                    #print(self.prices)
                    if self._shutdown_event.wait(1):
                        break
                #print(f'data : {str(datetime.datetime.now())}')
            except Exception as e:
                #"staprint(Exception)
                if self._shutdown_event.is_set() or 'shutdown' in str(e).lower():
                    break
                print(f"Error in _datascript: {e}")
                if self._shutdown_event.wait(1):
                    break
                pass
    



    


    def FRACTALNUBIATIMEHEDGEORDER(self,trade):
        #signal-1 for buy -1 for sell
        if self.testmode or ((trade['user'] in self.userloggedin)):# and (datetime.date.today().weekday() < self.marketdays)):
            try:
                #print('hrel;lklk')
                if trade:
                    symbol=trade['symbol']
                    if symbol in ['BANKNIFTY','NIFTY','FINNIFTY','MIDCPNIFTY']:
                        symbol=symbol+'-I'
                    trades=list(self.opositions_collection.find({'botcode':trade['botcode'],'status':'open','user':trade['user']}))
                    if len(trades)>0:
                        if trade['position']=='out':
                            trade['position']='in'
                        #trade['position']='in'
                    #if len(trades)==0:
                    #print(' thank uy')
                    df1=pd.DataFrame()
                    #print(self.shoonya.keys())
                    #print(self.prices.keys())
                    #print(trade)
                    if True:#
                        if 'None' not in trade['method']:
                            if True:#trade['status']=='opened':
                                print(self.dataframes.keys())
                                if 'On Spot' in trade['trigger_type']:
                                    symb=trade['symbol']
                                else:
                                    symb=symbol
                                print('de;llllllll')
                                if  len(self.dataframes[symb]) >0:#.empty:

                                    tf='1m'
                                    tf=trade['timeframe']
                                    df=self.dataframes[symb].iloc[-self.candleswitch['15m']:]

                                    # Convert time to datetime
                                    print(df)  
                                    df['date'] = pd.to_datetime(df['time'], format='%d-%m-%Y %H:%M:%S')  
                                    df['dates'] = df['date'].dt.date  
                                    #print("After creating 'dates' column - unique dates:", df['dates'].unique())  

                                    # Set index to date  
                                    df.set_index('date', inplace=True)  
                                    #print("After setting date index - index type:", df.index)  

                                    # Filter trading hours based on symbol  
                                    if trade['symbol'] in self.Mcxlist:  
                                        df = df.between_time('8:59', '23:55')  
                                    else:  
                                        df = df.between_time('9:14', '15:30')  
                                    # Resample for the current timeframe  
                                    gp = df.groupby('dates')  
                                    dfList = []  
                                    for k, res in gp:    
                                        resampledf = res.resample('{}T'.format(self.timeswitch['5m']), origin='start').agg({  
                                            'open': 'first',   
                                            'high': 'max',   
                                            'low': 'min',   
                                            'close': 'last',  
                                            'volume': 'sum'  
                                        })  
                                        resampledf.reset_index(inplace=True)  
                                        dfList.append(resampledf)  
                                    df1 = pd.concat(dfList, ignore_index=True)
                                    # Adjust last row based on time  
                                    lasttimedate = df1['date'].iloc[-1] + pd.to_timedelta(int(self.timeswitch['5m'])-1, 'minutes')
                                    #print("Last original df 
                                    if lasttimedate != df.index[-1]:  
                                        df1 = df1.iloc[:-1]  
                                    # Resample for 15-minute timeframe  
                                    df5mList = []  
                                    for k, res in gp:    
                                        resampledf5m = res.resample('{}T'.format(self.timeswitch['5m']), origin='start').agg({  
                                            'open': 'first',   
                                            'high': 'max',   
                                            'low': 'min',   
                                            'close': 'last',  
                                            'volume': 'sum'  
                                        })  
                                        resampledf5m.reset_index(inplace=True)  
                                        df5mList.append(resampledf5m)  
                                    df5m1 = pd.concat(df5mList, ignore_index=True)  
                                    
                                    # Adjust last row for 15-minute timeframe  
                                    lasttimedate = df5m1['date'].iloc[-1] + pd.to_timedelta(int(self.timeswitch['15m'])-1, 'minutes')
                                    if lasttimedate != df.index[-1]:  
                                        df5m1 = df5m1.iloc[:-1]

                                    df5m1['WMA']=TA.WMA(df5m1,period=5,column='close')
                                    df5m1['EMA']=TA.EMA(df5m1,period=5,column='open')
                                    df5m1['wcross']=np.where(df5m1['WMA']>df5m1['EMA'],1,np.where(df5m1['WMA']<df5m1['EMA'],-1,0))

                                    #gp = df.groupby('dates')  
                                    df15mList = []  
                                    for k, res in gp:    
                                        resampledf15m = res.resample('{}T'.format(self.timeswitch['15m']), origin='start').agg({  
                                            'open': 'first',   
                                            'high': 'max',   
                                            'low': 'min',   
                                            'close': 'last',  
                                            'volume': 'sum'  
                                        })  
                                        resampledf15m.reset_index(inplace=True)  
                                        df15mList.append(resampledf15m)  
                                    df15m1 = pd.concat(df15mList, ignore_index=True)  
                                    
                                    # Adjust last row for 15-minute timeframe  
                                    lasttimedate = df15m1['date'].iloc[-1] + pd.to_timedelta(int(self.timeswitch['15m'])-1, 'minutes')
                                    if lasttimedate != df.index[-1]:  
                                        df15m1 = df15m1.iloc[:-1]

                                    df15m1['WMA']=TA.WMA(df15m1,period=5,column='close')
                                    df15m1['EMA']=TA.EMA(df15m1,period=5,column='open')
                                    df15m1['wcross']=np.where(df15m1['WMA']>df15m1['EMA'],1,np.where(df15m1['WMA']<df15m1['EMA'],-1,0))

                                    # Similar checkpoints can be added for the 75-minute timeframe processing  
                                    # Resample for 75-minute timeframe  
                                    #gp = df.groupby('dates')  
                                    df75mList = []  
                                    for k, res in gp:    
                                        resampledf75m = res.resample('{}T'.format(self.timeswitch['75m']), origin='start').agg({  
                                            'open': 'first',   
                                            'high': 'max',   
                                            'low': 'min',   
                                            'close': 'last',  
                                            'volume': 'sum'  
                                        })  
                                        resampledf75m.reset_index(inplace=True)  
                                        df75mList.append(resampledf75m)  
                                    df75m1 = pd.concat(df75mList, ignore_index=True) 
                                    # Reset df75m before checking last row  

                                    # Adjust last row for 75-minute timeframe  
                                    lasttimedate = df75m1['date'].iloc[-1] + pd.to_timedelta(int(self.timeswitch['75m'])-1, 'minutes')  
                                    if lasttimedate != df.index[-1]:  
                                        df75m1 = df75m1.iloc[:-1] 
                                    df75m1['WMA']=TA.WMA(df75m1,period=5,column='close')
                                    df75m1['EMA']=TA.EMA(df75m1,period=5,column='open')
                                    df75m1['wcross']=np.where(df75m1['WMA']>df75m1['EMA'],1,np.where(df75m1['WMA']<df75m1['EMA'],-1,0))


                                    df = df.reset_index()  

                                    #& (df1['wcross'].shift(1)!=1)
                                    #& (df1['wcross'].shift(1)!=-1)
                                    df1['buySignal']=1
                                    df1['sellSignal']=1
                                    if 'WMA' == trade['method']:
                                        df1['buySignal'] = np.where((df5m1['wcross'].iloc[-1]==1)  & (df15m1['wcross'].iloc[-1]==1)& (df75m1['wcross'].iloc[-1]==1),0,1)
                                        df1['sellSignal'] =np.where((df5m1['wcross'].iloc[-1]==-1) & (df15m1['wcross'].iloc[-1]==-1)& (df75m1['wcross'].iloc[-1]==-1),0,1)
                                    
                                    #print(df1)
                                    Signal=0
                                    cvd_period = 21
                                    n = 2
                                    if 'Nubia' in trade['method']:

                                        df1=nubia_indicator(df1)
                                    if 'Cvd' in trade['method']:
                                        df1=calculate_cvd(df1,cvd_period) 
                                    df1=calculate_fractals(df1)
                                    df1=alphatrend_cal(df1)
                                    #print(df1[['date','close','fractaldir','out']].tail(5))
                                    if 'Fractal' == trade['method']:
                                        df1['buySignal'] = np.where((df1['fractaldir']==1),0,1)
                                        df1['sellSignal'] =np.where((df1['fractaldir']==-1),0,1)
                                        
                                    if 'Alpha' == trade['method']:
                                        df1['buySignal'] = np.where((df1['out']==1)&(df1['out'].shift(1)==-1),0,1)
                                        df1['sellSignal'] =np.where((df1['out']==-1)&(df1['out'].shift(1)==1),0,1)
                                    elif 'Fractal & Nubia' == trade['method']:
                                        df1['buySignal'] = np.where((df1['fractaldir']==1)&(df1['ma1_trend']==0),0,1)
                                        df1['sellSignal'] =np.where((df1['fractaldir']==-1)&(df1['ma1_trend']==1),0,1)
                                    elif 'Fractal & Alpha' == trade['method']:
                                        df1['buySignal'] = np.where((df1['fractaldir']==1)&(df1['out']==1),0,1)
                                        df1['sellSignal'] =np.where((df1['fractaldir']==-1)&(df1['out']==-1),0,1)
                                    elif 'Fractal & Nubia & Laggingspan' == trade['method']:
                                        df1['buySignal'] = np.where((df1['fractaldir']==1)&(df1['ma1_trend']==0) &((df1['dirlagspan']=='up')),0,1)
                                        df1['sellSignal'] =np.where((df1['fractaldir']==-1)&(df1['ma1_trend']==1) &((df1['dirlagspan']=='dn')),0,1)
                                    elif 'Fractal & Nubia & (Laggingspan & Cvd)' == trade['method']:
                                        df1['buySignal'] = np.where((df1['fractaldir']==1)&(df1['ma1_trend']==0) &((df1['dirlagspan']=='up') &(df1['cvd']>0)),0,1)
                                        df1['sellSignal'] =np.where((df1['fractaldir']==-1)&(df1['ma1_trend']==1) &((df1['dirlagspan']=='dn')&(df1['cvd']<0)),0,1)
                                            
                                    elif 'Fractal & Nubia & (Laggingspan | Cvd)' == trade['method']:
                                        df1['buySignal'] = np.where((df1['fractaldir']==1)&(df1['ma1_trend']==0) &((df1['dirlagspan']=='up') |(df1['cvd']>0)),0,1)
                                        df1['sellSignal'] =np.where((df1['fractaldir']==-1)&(df1['ma1_trend']==1) &((df1['dirlagspan']=='dn')|(df1['cvd']<0)),0,1)
                                            

                        if trade['position']=='in':
                            #print(trade)
                            #print('zcross')
                             
                            #self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': {'position':'out'} })
                            Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                            positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                            if Intraday or positional or self.testmode:
                                Signal=False
                                if trade['slsignal']:
                                    if trade['direction_type']=='Up Side':
                                        if 'Fractal' in trade['method']:
                                            Signal=(df1['fractaldir'].iloc[-1]==-1) 
                                        elif 'Alpha' in trade['method']:
                                            Signal= (df1['out'].iloc[-1]==-1)
                                        elif 'WMA' in trade['method']:
                                            Signal= (df5m1['wcross'].iloc[-1]==-1)

                                    else:
                                        if 'Fractal' in trade['method']:
                                            Signal=(df1['fractaldir'].iloc[-1]==1) 
                                        elif 'Alpha' in trade['method']:
                                            Signal= (df1['out'].iloc[-1]==1)
                                        elif 'WMA' in trade['method']:
                                            Signal= (df5m1['wcross'].iloc[-1]==1)

                                ztrade=(list(self.opositions_collection.find({'botcode':trade['botcode'],'status':'open'})))
                                if len(ztrade)==0:
                                    self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': {'position':'out'} })
                                for itrade in ztrade:
                                    pos=[]
                                    #tradec=(pd.DataFrame(itrade['pos']))
                                    pnl=0
                                    #print('112')
                                    tp1=False
                                    tp2=False
                                    sl=False
                                    for i in range(0,len(itrade['pos'])):

                                        de=(itrade['pos'][i])
                                        if de['type']!='FUT':
                                            if de['optionname'] not in list(self.prices.keys()):
                                                print('dogs1')
                                                try:
                                                    self.add_symbol_to_websocket(de['optionname'])
                                                except:
                                                    pass
                                                #print('gggg')
                                                if de['optionname'] not in list(self.prices.keys()):
                                                    #print('he')
                                                    print(self.api.get_quotes(itrade['exch'],de['optionname']))
                                                    self.prices[de['optionname']]=float(self.api.get_quotes(itrade['exch'],str(de['optiontoken']))['lp'])
                                                    print(de['optionname'])
                                                    print(self.prices)
                                            itrade['pos'][i]['optionexit']=self.prices[de['optionname']]
                                        else:
                                            if trade['symbol'] in self.Mcxlist:
                                                futureprices=float(self.prices[(str(trade['symbol']))])
                                            else:
                                                futureprices=float(self.prices[(str(trade['symbol']+'-I'))])
                                            
                                            itrade['pos'][i]['optionexit']=futureprices#float(self.prices[(str(trade['symbol']+'-I'))])
                                        itrade['pos'][i]['cpnl']=np.where(itrade['pos'][i]['side']=='BUY',float(float(itrade['pos'][i]['optionexit']-itrade['pos'][i]['optionentry'])*int(itrade['pos'][i]['optionlot'])*int(itrade['pos'][i]['lot'])),float(float(itrade['pos'][i]['optionentry']-itrade['pos'][i]['optionexit'])*int(itrade['pos'][i]['optionlot'])*int(itrade['pos'][i]['lot'])))
                                        itrade['pos'][i]['cpnl']=int(itrade['pos'][i]['cpnl'])
                                        pnl=pnl+itrade['pos'][i]['cpnl']
                                        itrade['pos'][i]['current_price']=self.prices[itrade['pos'][i]['symbol']]
                                        
                                        #print(itrade['pos'][i])
                                        if trade['tptrigger_type'] == 'On Spot':
                                            if trade['direction_type'] == 'Up Side':
                                                tp1=itrade['pos'][i]['current_price']>=(itrade['pos'][i]['entry_price']+trade['tp1'])
                                                tp2=itrade['pos'][i]['current_price']>=(itrade['pos'][i]['entry_price']+trade['tp2'])
                                                sl=itrade['pos'][i]['current_price']<=(itrade['pos'][i]['entry_price']-trade['sl'])
                                            elif trade['direction_type'] == 'Dn Side':
                                                tp1=itrade['pos'][i]['current_price']<=(itrade['pos'][i]['entry_price']-trade['tp1'])
                                                tp2=itrade['pos'][i]['current_price']<=(itrade['pos'][i]['entry_price']-trade['tp2'])
                                                sl=itrade['pos'][i]['current_price']>=(itrade['pos'][i]['entry_price']+trade['sl'])
                                        elif trade['tptrigger_type'] == 'On Future':
                                            if 'futureprice' in itrade['pos'][i]:
                                                if trade['direction_type'] == 'Up Side':
                                                    tp1=itrade['pos'][i][itrade['pos'][i]['symbol']+'-I']>=(itrade['pos'][i]['entry_price']+trade['tp1'])
                                                    tp2=itrade['pos'][i][itrade['pos'][i]['symbol']+'-I']>=(itrade['pos'][i]['entry_price']+trade['tp2'])
                                                    sl=itrade['pos'][i][itrade['pos'][i]['symbol']+'-I']<=(itrade['pos'][i]['entry_price']-trade['sl'])
                                                elif trade['direction_type'] == 'Dn Side':
                                                    tp1=itrade['pos'][i][itrade['pos'][i]['symbol']+'-I']<=(itrade['pos'][i]['entry_price']-trade['tp1'])
                                                    tp2=itrade['pos'][i][itrade['pos'][i]['symbol']+'-I']<=(itrade['pos'][i]['entry_price']-trade['tp2'])
                                                    sl=itrade['pos'][i][itrade['pos'][i]['symbol']+'-I']>=(itrade['pos'][i]['entry_price']+trade['sl'])


                                        if trade['sltrigger_type'] == 'On Spot':
                                            if trade['direction_type'] == 'Up Side':
                                                sl=itrade['pos'][i]['current_price']<=(itrade['pos'][i]['entry_price']-trade['sl'])
                                            elif trade['direction_type'] == 'Dn Side':
                                                sl=itrade['pos'][i]['current_price']>=(itrade['pos'][i]['entry_price']+trade['sl'])
                                        elif trade['sltrigger_type'] == 'On Future':
                                            if 'futureprice' in itrade['pos'][i]:
                                                if trade['direction_type'] == 'Up Side':
                                                    sl=itrade['pos'][i][itrade['pos'][i]['symbol']+'-I']<=(itrade['pos'][i]['entry_price']-trade['sl'])
                                                elif trade['direction_type'] == 'Dn Side':
                                                    sl=itrade['pos'][i][itrade['pos'][i]['symbol']+'-I']>=(itrade['pos'][i]['entry_price']+trade['sl'])
                                        #print('113')
                                    rollover=datetime.datetime.strptime(itrade['pos'][i]['optionexpiry'], "%Y-%m-%d")-datetime.timedelta(days=int(trade['DaysHead']))
                                    #pnl=900
                                    #rollover=str(rollover.date())
                                    #print('1131')
                                    itrade['pnl']=pnl
                                    #print('114')
                                    userr=trade['user']
                                    perlotpnl=pnl#int((pricesss-trade['optionentry'])*trade['optionlot'])
                                    
                                    #print(userr)
                                    if trade['trail']==1:
                                        if 'trail_stoploss' not in list(itrade.keys()):
                                            itrade['trail_stoploss']=0
                                        kti=trade['trail_stoploss']*2
                                        dti=int(perlotpnl/trade['trail_stoploss'])
                                        if perlotpnl>=kti and itrade['trail_stoploss']==0:
                                            itrade['trail_stoploss']=trade['trail_stoploss']
                                        elif perlotpnl>=kti and itrade['trail_stoploss'] !=0:
                                            fti=int(itrade['trail_stoploss']/trade['trail_stoploss'])
                                            #if fti >1:
                                            if (dti-fti) > 1:
                                                itrade['trail_stoploss']=itrade['trail_stoploss']+trade['trail_stoploss']
                                    else:
                                        itrade['trail_stoploss']=0
                                    if isinstance(rollover, datetime.datetime):
                                        rollover = rollover.date()
                                    else:
                                        rollover = rollover 

                                    reason=''
                                    
                                    if  (itrade['pnl'] <= (itrade['trail_stoploss'])) and itrade['trail_stoploss']!=0 and trade['trail']==1:
                                        pnl=float(itrade['pnl'])
                                        reason=reason+f'Trail Stop Loss hit Exit pnl is {str(pnl)} '
                                        Signal=True
                                    if datetime.datetime.now().time()>datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time() and trade['Intraday']:
                                        pnl=float(itrade['pnl'])
                                        reason=reason+f'Intraday hit Exit pnl is {str(pnl)} '
                                        Signal=True
                                    if datetime.datetime.now().time()>datetime.datetime.strptime(trade['RolloverTime'], '%H:%M').time() and ( ((datetime.date.today())>=rollover)):
                                        pnl=float(itrade['pnl'])
                                        reason=reason+f'Rollover time hit Exit pnl is {str(pnl)} '
                                        Signal=True
                                    if sl:
                                        pnl=float(itrade['pnl'])
                                        reason=reason+f'Stop Loss hit Exit pnl is {str(pnl)} '
                                        Signal=True
                                    if tp1:
                                        pnl=float(itrade['pnl'])
                                        reason=reason+f'Take Profit hit Exit pnl is {str(pnl)} '
                                        Signal=True
                                    if 'pnl' in list(trade.keys()) and float(itrade['pnl'])>float(trade['pnl']):
                                        pnl=float(itrade['pnl'])
                                        reason=reason+f'Profit Exit pnl is {str(pnl)} '
                                        Signal=True
                                    #print(itrade)
                                    #print('check')
                                    if Signal or (trade['status'] in ['paused','closed']) :#or (itrade['decision']=='exitit'):
                                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### USER EXIT HIT ### {reason}')
                                        #trade['lot']=0
                                        itrade['reason']=f'{str(datetime.datetime.now())} :: {userr} :: ### USER EXIT HIT ### {reason}'
                                        
                                        itrade['status']='close'
                                        trade['position']='out'

                                        for trad in itrade['pos'][::-1]:

                                            if trad['live']:
                                                lot=trad['lot']
                                                #place_trade('NFO',trade['EntryOption'], trade['Lot'], 'sell')
                                                z=self.broker_collection.find_one({'user':trade['user']})
                                                if z['selectedbroker']=='shoonya':
                                                    dire='S'
                                                    if 'SELL' in trad['side']:
                                                        dire='B'
                                                    ret = self.shoonya[trad['user']].place_order(buy_or_sell=dire, product_type='M',
                                                        exchange=trad['exch'], tradingsymbol=trad['optionname'], 
                                                        quantity=int(trad['optionlot'])*int(trad['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                                        retention='DAY', remarks='my_order_001')
                                                elif z['selectedbroker']=='aliceblue':
                                                    dire=TransactionType.Sell 
                                                    if 'SELL' in trad['side']:
                                                        dire=TransactionType.Buy 

                                                    instrument=self.alice[trade['user']].get_instrument_by_token(trad['exch'], trad['optiontoken'])
                                                    ret=self.alice[trade['user']].place_order(transaction_type =dire,
                                                                 instrument = instrument,
                                                                 quantity =int(trad['optionlot'])*int(trad['lot']),
                                                                 order_type = OrderType.Market,
                                                                 product_type =ProductType.Delivery,
                                                                 price = 0.0,
                                                                 trigger_price = None,
                                                                 stop_loss = None,
                                                                 square_off = None,
                                                                 trailing_sl = None,
                                                                 is_amo = False,
                                                                 order_tag='order1')
                                                elif z['selectedbroker']=='fyers':
                                                    print('fyers')
                                                    # Determine order type based on trade
                                                    order_type = 2  # Default to Market Order
                                                    exch_map = {'MCX': 'MCX', 'MFO': 'MCX', 'NFO': 'NSE', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSE'}
                                                    Exch = exch_map.get(trad['exch'], 'NSE')  # Defaulting to NSE if not found
                                                    instrument=self.testalice.get_instrument_by_token(trad['exch'], trad['optiontoken']).name
                                                    if Exch =='NSE':
                                                        instrument=self.Fyers_NSE[(self.Fyers_NSE['exchangeName']==Exch)&(self.Fyers_NSE['exToken']==trad['optiontoken'])]['exSymName'].iloc[-1]
                                                    elif Exch =='BSE':
                                                        instrument=self.Fyers_BSE[(self.Fyers_BSE['exchangeName']==Exch)&(self.Fyers_BSE['exToken']==trad['optiontoken'])]['exSymName'].iloc[-1]
                                                    elif Exch =='MCX':
                                                        instrument=self.Fyers_MCX[(self.Fyers_MCX['exchangeName']==Exch)&(self.Fyers_MCX['exToken']==trad['optiontoken'])]['exSymName'].iloc[-1]
                                                    product_type = 'MARGIN'
                                                    
                                                    data = {
                                                        "symbol": f"{Exch}:{instrument}",
                                                        "qty": int(trad['optionlot']) * int(trad['lot']),
                                                        "type": order_type,
                                                        "side": -1 if trad['side'] == 'BUY' else 1,
                                                        "productType": product_type,
                                                        "limitPrice": 0.0,
                                                        "stopPrice": 0.0,
                                                        "validity": "DAY",
                                                        "disclosedQty": 0,
                                                        "offlineOrder": False,
                                                        "orderTag": "tag1",
                                                        "stopLoss": 0.0,
                                                        "takeProfit": 0.0
                                                    }
                                                    ret=self.fyers[trade['user']].place_order(
                                                        data=data  
                                                    )
                                                elif z['selectedbroker']=='angelone':
                                                    instrument=self.angelone_scripts[(self.angelone_scripts['exch_seg']==trad['exch'])&(self.angelone_scripts['token']==str(trad['optiontoken']))].iloc[-1]
                                                    orderparams = {
                                                        "variety": "NORMAL",
                                                        "tradingsymbol": instrument['symbol'],
                                                        "symboltoken": instrument['token'],
                                                        "transactiontype": "SELL" if trad['side'] == 'BUY' else 'BUY',
                                                        "exchange": trad['exch'],
                                                        "ordertype": "MARKET",
                                                        "producttype": "CARRYFORWARD",
                                                        "duration": "DAY",
                                                        "price": "0",
                                                        "squareoff": "0",
                                                        "stoploss": "0",
                                                        "quantity": int(trad['optionlot']) * int(trad['lot'])
                                                        }
                                                    ret = self.angelone[trade['user']].placeOrder(orderparams)
                                                elif z['selectedbroker']=='dhan':
                                                    try:    
                                                        exch=trad['exch']
                                                        if exch=='NFO' or  exch=='NSE':
                                                            exch=self.dhan[trade['user']].NSE
                                                        elif exch=='BFO' or  exch=='BSE':
                                                            exch=self.dhan[trade['user']].BSE
                                                        elif exch=='MFO' or  exch=='MCX':
                                                            exch=self.dhan[trade['user']].MCX
                                                        
                                                        ret=self.dhan[trade['user']].place_order(security_id=str(trad['optiontoken']),            # HDFC Bank
                                                            exchange_segment=trad['exch'],
                                                            transaction_type=  "SELL" if trad['side'] == 'BUY' else 'BUY' , 
                                                            quantity=int(trad['optionlot']) * int(trad['lot']),
                                                            order_type="MARKET",
                                                            product_type="MARGIN",
                                                            price=0, trigger_price=0, disclosed_quantity=0,
                                                            after_market_order=False, validity='DAY', amo_time='OPEN',
                                                            bo_profit_value=None, bo_stop_loss_Value=None, tag=None )
                                                    except Exception as e:
                                                        print(f"[ERROR] Order failed but returning True anyway: {e}")

                                                    ret = True
                                                    print(ret)
                                                elif z['selectedbroker']=='zerodha':
                                                    exch=trad['exch']
                                                    tradingsymbol=self.kiteSymboldf[(self.kiteSymboldf['exchange']==exch)&(self.kiteSymboldf['exchange_token']==trad['optiontoken'])]['tradingsymbol'].iloc[-1]
                                                    ret=self.zerodha[trade['user']].place_order(tradingsymbol=tradingsymbol,
                                                                        exchange=exch,
                                                                        transaction_type="SELL" if trad['side'] == 'BUY' else 'BUY',
                                                                        quantity=int(trad['optionlot']) * int(trad['lot']),
                                                                        variety="regular",
                                                                        order_type="MARKET",
                                                                        product="NRML",
                                                                        validity="DAY")
                                                    print(ret)
                                                elif z['selectedbroker']=='mofs':
                                                    exch=trad['exch']
                                                    exch_map = {'NFO': 'NSEFO', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSEFO', 'MCX': 'MCX'}
                                                    z1 = self.db['apis'].find_one({'broker':z['selectedbroker'],'user':trade['user']})
                                                    
                                                    Orderinfo = {
                                                     "clientcode":z1['client_id'],      
                                                     "exchange":exch_map[exch],
                                                     "symboltoken":trad['optiontoken'],
                                                     "buyorsell":"SELL" if trad['side'] == 'BUY' else 'BUY',
                                                     "ordertype":"MARKET",
                                                     "producttype":"NORMAL",
                                                     "orderduration":"DAY",
                                                     "price":0,
                                                     "triggerprice":0,
                                                     "quantityinlot": int(trad['lot']),
                                                     "disclosedquantity":0,
                                                     "amoorder":"N",
                                                     "algoid":"",
                                                     "tag":" "
                                                    }
                                                    ret=(self.mofs[trade['user']].PlaceOrder(Orderinfo))
                                                elif z['selectedbroker']=='smc':
                                                    exch=trad['exch']
                                                    exch_map = {'NFO': 'NSEFO', 'NSE': 'NSECM', 'BSE': 'BSECM', 'BFO': 'BSEFO', 'MCX': 'MCXFO'}
                                                    ret=self.smc[trade['user']].place_order( exchangeSegment=exch_map[exch],
                                                    exchangeInstrumentID=int(trad['optiontoken']),
                                                    productType='NRML',
                                                    orderType='MARKET',
                                                    orderSide="SELL" if trad['side'] == 'BUY' else 'BUY',
                                                    timeInForce='DAY',
                                                    disclosedQuantity=0,
                                                    orderQuantity=int(trad['optionlot']) * int(trad['lot']),
                                                    limitPrice=0,
                                                    stopPrice=0,
                                                    apiOrderSource="WEBAPI",
                                                    orderUniqueIdentifier="123abc")
                                                elif z['selectedbroker']=='mstock':
                                                    exch=trad['exch']
                                                    exch_map = {'MCX': 'MCX', 'MFO': 'MCX', 'NFO': 'NSE', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSE'}
                                                    Exch = exch_map.get(trad['exch'], 'NSE')  # Defaulting to NSE if not found
                                                    if Exch =='NSE':
                                                        instrument=self.Fyers_NSE[(self.Fyers_NSE['exchangeName']==Exch)&(self.Fyers_NSE['exToken']==trad['optiontoken'])]['exSymName'].iloc[-1]
                                                    elif Exch =='BSE':
                                                        instrument=self.Fyers_BSE[(self.Fyers_BSE['exchangeName']==Exch)&(self.Fyers_BSE['exToken']==trad['optiontoken'])]['exSymName'].iloc[-1]
                                                    elif Exch =='MCX':
                                                        instrument=self.Fyers_MCX[(self.Fyers_MCX['exchangeName']==Exch)&(self.Fyers_MCX['exToken']==trad['optiontoken'])]['exSymName'].iloc[-1]
                                                    apikey=self.mstock[trade['user']]['apikey']
                                                    access_token=self.mstock[trade['user']]['access_token']
                                                    headers = {
                                                        'X-Mirae-Version': '1',
                                                        'Authorization':  f'token {apikey}:{access_token}',
                                                        'Content-Type': 'application/x-www-form-urlencoded',
                                                    }
                                                    data = {
                                                        'tradingsymbol': instrument,
                                                        'exchange': exch,
                                                        'transaction_type': "SELL" if trad['side'] == 'BUY' else 'BUY',
                                                        'order_type': 'MARKET',
                                                        'quantity': int(trad['optionlot']) * int(trad['lot']),
                                                        'product': 'NRML',
                                                        'validity': 'DAY',
                                                        'price': '0',
                                                        'variety':'regular'
                                                    }

                                                    response = requests.post('https://api.mstock.trade/openapi/typea/orders/regular', headers=headers, data=data)
                                                    ret=(response.json())
                                                print(ret)
                                        trade['timetowait']=int(datetime.datetime.now().timestamp())+int((int(self.timeswitch[trade['timeframe']])*60))
                                        print('13')

                                        itrade['exittime']=int(datetime.datetime.now().timestamp())
                                        
                                        
                                        #del itrade['_id']
                                        if 'usetype' in list(trade.keys()) and trade['usetype']==True and trade['status']!='paused':
                                            trade['status']='opened'
                                        else:
                                            trade['status']='paused'
                                        self.strategy_collection.update_one({'botcode': trade['botcode']}, {'$set': trade })

                                    self.opositions_collection.update_one({'_id':itrade['_id']}, {'$set': itrade })
                                        
                                    #print(itrade)
                                    
                                    
 


                        if  trade['position']=='out' and trade['status']=='opened' and (datetime.datetime.now().time()>datetime.datetime.strptime(trade['afterentrytime'], '%H:%M').time()):
                                #print('ifddddddddddddddd')
                                #self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': {'position':'out'} })
                                Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                                positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                                if Intraday or positional or self.testmode:
                                    Signal=False
                                    sig=False
                                    if 'None' not in trade['method']:
                                        if trade['direction_type']=='Up Side':
                                            if df1['buySignal'].iloc[-1]==0:# and df1['buySignal'].iloc[-2]==1 :
                                                if trade['trigger_price']!=0:
                                                    if trade['comparator_type'] == '>=' and trade['direction_type']=='Up Side' and trade['trigger_price']> self.prices[trade['symbol']]:
                                                        sig=True
                                                    elif trade['comparator_type'] == '<=' and trade['direction_type']=='Up Side' and  trade['trigger_price'] < self.prices[trade['symbol']]:
                                                        sig=True
                                                else:
                                                    sig=True
                                                if sig:
                                                    Signal=True
                                        else:
                                            if df1['sellSignal'].iloc[-1]==0:# and df1['sellSignal'].iloc[-2]==1:
                                                if trade['trigger_price']!=0:
                                                    if trade['comparator_type'] == '>=' and trade['direction_type']=='Dn Side' and trade['trigger_price']< self.prices[trade['symbol']]:
                                                        sig=True
                                                    if trade['comparator_type'] == '<=' and trade['direction_type']=='Dn Side' and  trade['trigger_price']> self.prices[trade['symbol']]:
                                                        sig=True
                                                    #print('cond4')
                                                else:
                                                    sig=True
                                                if sig:
                                                    Signal=True
                                    else:
                                        if trade['trigger_price']!=0 and 'None' in trade['method']:
                                            if trade['comparator_type'] == '>=' and trade['direction_type']=='Up Side' and trade['trigger_price']< self.prices[trade['symbol']]:
                                                Signal=True
                                    
                                            if trade['comparator_type'] == '>=' and trade['direction_type']=='Dn Side' and trade['trigger_price']< self.prices[trade['symbol']]:
                                                Signal=True
                                            if trade['comparator_type'] == '<=' and trade['direction_type']=='Up Side' and trade['trigger_price']> self.prices[trade['symbol']]:
                                                Signal=True
                                            if trade['comparator_type'] == '<=' and trade['direction_type']=='Dn Side' and trade['trigger_price']> self.prices[trade['symbol']]:
                                                Signal=True
                                    if Signal:
                                        poss=[]
                                        ztrade=pd.DataFrame(trade['legs'])
                                        ztrade=ztrade.sort_values(by='side')

                                        
                                        exch = 'NFO' if trade['symbol'] not in self.Mcxlist else 'MCX'
                                        if trade['symbol']=='SENSEX':
                                            exch='BFO'

                                        for trad in ztrade.to_dict('records'):
                                            if 'FUT' in trad['option']:
                                                #print("Futures option detected")
                                                option, optionlot, optionexpiry, optiontoken = self.MainFutureSelect(trade['symbol'], trad['expiry'])
                                                print(f"MainFutureSelect returned: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")
                                                rollover1 = datetime.datetime.strptime(f"{optionexpiry} {trade['RolloverTime']}", "%Y-%m-%d %H:%M")
                                                if (datetime.datetime.now() + datetime.timedelta(days=trade['DaysHead'])) >= rollover1:
                                                    trad['expiry'] = 'Next Month' if 'Current Month' in trad['expiry'] else trad['expiry']
                                                    option, optionlot, optionexpiry, optiontoken = self.MainFutureSelect(trade['symbol'], trad['expiry'])
                                                    print(f"MainFutureSelect updated returned: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")

                                                #print(f"Final Futures details: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")
                                            else:
                                                option, optionlot, optionexpiry, optiontoken = self.MainOptionSelect( trade['symbol'], trad['option'], int(trad['strike']), trad['expiry']                              )
                                                print(f"MainOptionSelect returned: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")
                                                rollover1 = datetime.datetime.strptime(f"{optionexpiry} {trade['RolloverTime']}", "%Y-%m-%d %H:%M")
                                                if (datetime.datetime.now() + datetime.timedelta(days=trade['DaysHead'])) >= rollover1:
                                                    trad['expiry'] = 'Next Week' if 'Current Week' in trad['expiry'] else 'Next Month' if 'Current Month' in trad['expiry'] else trad['expiry']
                                                    option, optionlot, optionexpiry, optiontoken = self.MainOptionSelect(  trade['symbol'], trad['option'], int(trad['strike']), trad['expiry'])
                                                
                                        for trad in ztrade.to_dict('records'):
                                            if 'FUT' in trad['option']:
                                                #print("Futures option detected")
                                                option, optionlot, optionexpiry, optiontoken = self.MainFutureSelect(trade['symbol'], trad['expiry'])
                                                print(f"MainFutureSelect returned: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")
                                                rollover1 = datetime.datetime.strptime(f"{optionexpiry} {trade['RolloverTime']}", "%Y-%m-%d %H:%M")
                                                if (datetime.datetime.now() + datetime.timedelta(days=trade['DaysHead'])) >= rollover1:
                                                    trad['expiry'] = 'Next Month' if 'Current Month' in trad['expiry'] else trad['expiry']
                                                    option, optionlot, optionexpiry, optiontoken = self.MainFutureSelect(trade['symbol'], trad['expiry'])
                                                    print(f"MainFutureSelect updated returned: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")

                                                #print(f"Final Futures details: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")
                                            else:
                                                option, optionlot, optionexpiry, optiontoken = self.MainOptionSelect( trade['symbol'], trad['option'], int(trad['strike']), trad['expiry']                              )
                                                print(f"Main OptionSelect returned: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")
                                                rollover1 = datetime.datetime.strptime(f"{optionexpiry} {trade['RolloverTime']}", "%Y-%m-%d %H:%M")
                                                if (datetime.datetime.now() + datetime.timedelta(days=trade['DaysHead'])) >= rollover1:
                                                    trad['expiry'] = 'Next Week' if 'Current Week' in trad['expiry'] else 'Next Month' if 'Current Month' in trad['expiry'] else trad['expiry']
                                                    option, optionlot, optionexpiry, optiontoken = self.MainOptionSelect(  trade['symbol'], trad['option'], int(trad['strike']), trad['expiry'])
                                                    print(option, optionlot, optionexpiry, optiontoken)
                                                
                                            if trade['live']:
                                                lot=optionlot
                                                #place_trade('NFO',trade['EntryOption'], trade['Lot'], 'sell')
                                                z=self.broker_collection.find_one({'user':trade['user']})
                                                if z['selectedbroker']=='shoonya':
                                                    dire='B'
                                                    if 'SELL' in trad['side']:
                                                        dire='S'
                                                    ret = self.shoonya[trade['user']].place_order(buy_or_sell=dire, product_type='M',
                                                        exchange=exch, tradingsymbol=option, 
                                                        quantity=int(optionlot)*int(trad['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                                        retention='DAY', remarks='my_order_001')
                                                elif z['selectedbroker']=='aliceblue':
                                                    dire=TransactionType.Buy 
                                                    if 'SELL' in trad['side']:
                                                        dire=TransactionType.Sell 

                                                    instrument=self.alice[trade['user']].get_instrument_by_token(exch, optiontoken)
                                                    ret=self.alice[trade['user']].place_order(transaction_type =dire,
                                                                 instrument = instrument,
                                                                 quantity = int(optionlot)*int(trad['lot']),
                                                                 order_type = OrderType.Market,
                                                                 product_type =ProductType.Delivery,
                                                                 price = 0.0,
                                                                 trigger_price = None,
                                                                 stop_loss = None,
                                                                 square_off = None,
                                                                 trailing_sl = None,
                                                                 is_amo = False,
                                                                 order_tag='order1')
                                                elif z['selectedbroker']=='fyers':
                                                    print('fyers')
                                                    order_type = 2  # Default to Market Order
                                                    instrument=self.testalice.get_instrument_by_token(exch, optiontoken).name
                                                    product_type = 'MARGIN'
                                                    #exch_map = {'MCX': 'MCX_FO', 'MFO': 'MCX_FO', 'NFO': 'NSE_FO', 'NSE': 'NSE_EQ', 'BSE': 'BSE_EQ', 'BFO': 'BSE_FO'}
                                                    
                                                    exch_map = {'MCX': 'MCX', 'MFO': 'MCX', 'NFO': 'NSE', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSE'}
                                                    Exch = exch_map.get(exch, 'NSE')  # Defaulting to NSE if not found
                                                    # Prepare order data
                                                    if Exch =='NSE':
                                                        instrument=self.Fyers_NSE[(self.Fyers_NSE['exchangeName']==Exch)&(self.Fyers_NSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                                                    elif Exch =='BSE':
                                                        instrument=self.Fyers_BSE[(self.Fyers_BSE['exchangeName']==Exch)&(self.Fyers_BSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                                                    elif Exch =='MCX':
                                                        instrument=self.Fyers_MCX[(self.Fyers_MCX['exchangeName']==Exch)&(self.Fyers_MCX['exToken']==optiontoken)]['exSymName'].iloc[-1]
                                                    data = {
                                                        "symbol": f"{Exch}:{instrument}",
                                                        "qty": int(optionlot) * int(trad['lot']),
                                                        "type": order_type,
                                                        "side": 1 if trad['side'] == 'BUY' else -1,
                                                        "productType": product_type,
                                                        "limitPrice": 0.0,
                                                        "stopPrice": 0.0,
                                                        "validity": "DAY",
                                                        "disclosedQty": 0,
                                                        "offlineOrder": False,
                                                        "orderTag": "tag1",
                                                        "stopLoss": 0.0,
                                                        "takeProfit": 0.0
                                                    }
                                                    ret=self.fyers[trade['user']].place_order(
                                                        data=data  
                                                    ) 
                                                    print(ret)
                                                elif z['selectedbroker']=='angelone':
                                                    print('angle')
                                                    #print(exch)
                                                    instrument=self.angelone_scripts[(self.angelone_scripts['exch_seg']==exch)&(self.angelone_scripts['token']==str(optiontoken))].iloc[-1]
                                                    print(instrument)
                                                    orderparams = {
                                                        "variety": "NORMAL",
                                                        "tradingsymbol": instrument['symbol'],
                                                        "symboltoken": instrument['token'],
                                                        "transactiontype": "BUY" if trad['side'] == 'BUY' else 'SELL',
                                                        "exchange": exch,
                                                        "ordertype": "MARKET",
                                                        "producttype": "CARRYFORWARD",
                                                        "duration": "DAY",
                                                        "price": "0",
                                                        "squareoff": "0",
                                                        "stoploss": "0",
                                                        "quantity": int(optionlot) * int(trad['lot'])
                                                        }
                                                    # Method 1: Place an order and return the order ID
                                                    ret = self.angelone[trade['user']].placeOrder(orderparams)
                                                    print(ret)
                                                elif z['selectedbroker']=='dhan':
                                                    try:
                                                        if exch=='NFO':
                                                            exch1='NSE_FNO'
                                                        elif exch=='NSE':
                                                            exch1='NSE_EQ'
                                                        elif exch=='BFO':
                                                            exch1='BSE_FNO'
                                                        elif   exch=='BSE':
                                                            exch1='BSE_EQ'
                                                        elif exch=='MFO' or  exch=='MCX':
                                                            exch1='MCX_COMM'
                                                        
                                                        ret=self.dhan[trade['user']].place_order(security_id=str(optiontoken),            # HDFC Bank
                                                            exchange_segment=exch1,
                                                            transaction_type='BUY'  if trad['side'] == 'BUY' else 'SELL', 
                                                            quantity=int(optionlot) * int(trad['lot']),
                                                            order_type="MARKET",
                                                            product_type="MARGIN",
                                                            price=0, trigger_price=0, disclosed_quantity=0,
                                                            after_market_order=False, validity='DAY', amo_time='OPEN',
                                                            bo_profit_value=None, bo_stop_loss_Value=None, tag=None )
                                                        print(ret)
                                                    except Exception as e:
                                                        print(f"[ERROR] Order failed but returning True anyway: {e}")

                                                    ret = True
                                                    print(ret)
                                                elif z['selectedbroker']=='zerodha':
                                                    #exch=trad['exch']
                                                    tradingsymbol=self.kiteSymboldf[(self.kiteSymboldf['exchange']==exch)&(self.kiteSymboldf['exchange_token']==optiontoken)]['tradingsymbol'].iloc[-1]
                                                    ret=self.zerodha[trade['user']].place_order(tradingsymbol=tradingsymbol,
                                                                        exchange=exch,
                                                                        transaction_type="BUY" if trad['side'] == 'BUY' else 'SELL',
                                                                        quantity=int(optionlot) * int(trad['lot']),
                                                                        variety="regular",
                                                                        order_type="MARKET",
                                                                        product="NRML",
                                                                        validity="DAY")
                                                    print(ret)
                                                elif z['selectedbroker']=='mofs':
                                                    #exch=trad['exch']
                                                    exch_map = {'NFO': 'NSEFO', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSEFO', 'MCX': 'MCX'}
                                                    z1 = self.db['apis'].find_one({'broker':z['selectedbroker'],'user':trade['user']})
                                                    
                                                    Orderinfo = {
                                                     "clientcode":z1['client_id'],      
                                                     "exchange":exch_map[exch],
                                                     "symboltoken":optiontoken,
                                                     "buyorsell":"BUY" if trad['side'] == 'BUY' else 'SELL',
                                                     "ordertype":"MARKET",
                                                     "producttype":"NORMAL",
                                                     "orderduration":"DAY",
                                                     "price":0,
                                                     "triggerprice":0,
                                                     "quantityinlot": int(trad['lot']),
                                                     "disclosedquantity":0,
                                                     "amoorder":"N",
                                                     "algoid":"",
                                                     "tag":" "
                                                    }
                                                    ret=(self.mofs[trade['user']].PlaceOrder(Orderinfo))
                                                elif z['selectedbroker']=='smc':
                                                    #exch=trad['exch']
                                                    exch_map = {'NFO': 'NSEFO', 'NSE': 'NSECM', 'BSE': 'BSECM', 'BFO': 'BSEFO', 'MCX': 'MCXFO'}
                                                    ret=self.smc[trade['user']].place_order( exchangeSegment=exch_map[exch],
                                                    exchangeInstrumentID=int(optiontoken),
                                                    productType='NRML',
                                                    orderType='MARKET',
                                                    orderSide="BUY" if trad['side'] == 'BUY' else 'BUY',
                                                    timeInForce='DAY',
                                                    disclosedQuantity=0,
                                                    orderQuantity=int(optionlot) * int(trad['lot']),
                                                    limitPrice=0,
                                                    stopPrice=0,
                                                    apiOrderSource="WEBAPI",
                                                    orderUniqueIdentifier="123abc")
                                                elif z['selectedbroker']=='mstock':
                                                    #exch=trad['exch']
                                                    exch_map = {'MCX': 'MCX', 'MFO': 'MCX', 'NFO': 'NSE', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSE'}
                                                    Exch = exch_map.get(exch, 'NSE')  # Defaulting to NSE if not found
                                                    if Exch =='NSE':
                                                        instrument=self.Fyers_NSE[(self.Fyers_NSE['exchangeName']==Exch)&(self.Fyers_NSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                                                    elif Exch =='BSE':
                                                        instrument=self.Fyers_BSE[(self.Fyers_BSE['exchangeName']==Exch)&(self.Fyers_BSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                                                    elif Exch =='MCX':
                                                        instrument=self.Fyers_MCX[(self.Fyers_MCX['exchangeName']==Exch)&(self.Fyers_MCX['exToken']==optiontoken)]['exSymName'].iloc[-1]
                                                    apikey=self.mstock[trade['user']]['apikey']
                                                    access_token=self.mstock[trade['user']]['access_token']
                                                    headers = {
                                                        'X-Mirae-Version': '1',
                                                        'Authorization':  f'token {apikey}:{access_token}',
                                                        'Content-Type': 'application/x-www-form-urlencoded',
                                                    }
                                                    data = {
                                                        'tradingsymbol': instrument,
                                                        'exchange': exch,
                                                        'transaction_type': "SELL" if trad['side'] == 'BUY' else 'BUY',
                                                        'order_type': 'MARKET',
                                                        'quantity': int(optionlot) * int(trad['lot']),
                                                        'product': 'NRML',
                                                        'validity': 'DAY',
                                                        'price': '0',
                                                        'variety':'regular'
                                                    }

                                                    response = requests.post('https://api.mstock.trade/openapi/typea/orders/regular', headers=headers, data=data)
                                                    ret=(response.json())
                                                print('12')
                                                print(ret)
                                                #print(self.prices)
                                                option1=option
                                                print('uuuuuuuuuuuuuuuu')
                                                if trade['symbol'] in self.Mcxlist:
                                                    futureprices=float(self.prices[(str(trade['symbol']))])
                                                else:
                                                    futureprices=float(self.prices[(str(trade['symbol']+'-I'))])
                                                
                                                if 'FUT' in trad['option'] and trade['symbol'] not in self.Mcxlist:
                                                    option=(str(trade['symbol']+'-I'))
                                                elif 'FUT' in trad['option'] and trade['symbol'] in self.Mcxlist:
                                                    option=(str(trade['symbol']))
                                                print('hellll')
                                            pos={'user':str(trade['user']),'botname':trade['botname'],'time':int(datetime.datetime.now().timestamp()),'symbol':trade['symbol'],'entry_price':float(self.prices[trade['symbol']])
                                            ,'side':trad['side'],'status':"open",'pnl':0,'lot':trad['lot'],'type':trad['option'],
                                            'optionentry':float(self.prices[option]),'optionexit':float(self.prices[option]),'optionlot':int(optionlot),'optionexpiry':str(optionexpiry),
                                            'optionname':str(option1), 'pnlhalf':0,"decision":"intrade",'live':trade['live'],
                                            'exch':exch,'current_price':float(self.prices[trade['symbol']]),'botcode':trade['botcode'],'optiontoken':int(optiontoken),'trail_stoploss':0,'futureprice':futureprices}

                                            poss.append(pos)
                                            print(pos)

                                        pos1={'user':str(trade['user']),'botname':trade['botname'],'time':int(datetime.datetime.now().timestamp()),'symbol':trade['symbol'],'status':"open",'live':trade['live'],
                                                'exch':exch,'botcode':trade['botcode'],'pos':poss}

                                        self.opositions_collection.insert_one(pos1)
                                        self.strategy_collection.update_one({'botcode': trade['botcode']}, {'$set': {'position': 'in'}})
            except Exception as e:
                print(f"Error in FRACTALNUBIATIMEHEDGEORDER: {e} ") 



    def FBUY(self,trade,OTYPE,Signal):
        try:
            
            option,optionlot,optionexpiry,optiontoken=self.MainFutureSelect(trade['symbol'],trade['Expiry'])
            #print( option,optionlot,optionexpiry)
            rollover1=datetime.datetime.strptime(str(optionexpiry)+' '+str(trade['RolloverTime']), "%Y-%m-%d %H:%M")
            if (datetime.datetime.now()+datetime.timedelta(days=trade['DaysHead']))>=rollover1:
                
                if 'Current Month' in trade['Expiry']:
                    trade['Expiry']='Next Month'

                #option,optionlot,optionexpiry=self.MainOptionSelect(trade['symbol'],OTYPE, trade['strike'],trade['Expiry']) 
                option,optionlot,optionexpiry,optiontoken=self.MainFutureSelect(trade['symbol'],trade['Expiry'])            
            trade['option']=option
            exch='NFO'
            if trade['symbol']=='CRUDEOIL':
                exch='MCX'
            if trade['symbol']=='SENSEX':
                exch='BFO'
            instrument=self.testalice.get_instrument_by_symbol(exch, trade['option'])
            print(instrument)
            if type(instrument)==dict:
                instrument = Instrument(exchange=exch, token=optiontoken, symbol=trade['symbol'], name=option, expiry='', lot_size=optionlot)
            symbol=self._symboltransformmonthfut(trade['Expiry'],trade['symbol'])
            #self.add_symbol_to_websocket(option)
            #print(self.prices)
            pricesss=0
            if option in list(self.prices.keys()):
                pricesss=float(self.prices[option])
            elif option in list(self.sprices.keys()):
                pricesss=float(self.sprices[option])
            else:
                pricesss=float(self.prices[symbol])
            
            if trade['live']:
                lot=trade['lot']
                if lot>20:
                    totalquant=[trade['slicing']]*int(lot/trade['slicing'])
                    if (lot%trade['slicing'])>0 :
                        totalquant.append(lot%trade['slicing'])
                    for quant in totalquant:
                        #place_trade('NFO',trade['EntryOption'], quant, 'sell')
                        z=self.broker_collection.find_one({'user':trade['user']})
                        if z['selectedbroker']=='shoonya':
                            ret = self.shoonya[trade['user']].place_order(buy_or_sell='B', product_type='M',
                                exchange=exch, tradingsymbol=trade['optionname'], 
                                quantity=int(optionlot)*int(quant), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                retention='DAY', remarks='my_order_001')
                        elif z['selectedbroker']=='aliceblue':
                            instrument=self.alice[trade['user']].get_instrument_by_token(exch, optiontoken)
                            ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Buy ,
                                         instrument = instrument,
                                         quantity = int(optionlot)*int(quant),
                                         order_type = OrderType.Market,
                                         product_type =ProductType.Delivery,
                                         price = 0.0,
                                         trigger_price = None,
                                         stop_loss = None,
                                         square_off = None,
                                         trailing_sl = None,
                                         is_amo = False,
                                         order_tag='order1')
                        elif z['selectedbroker']=='fyers':
                            print('fyers')
                            order_type = 2  # Default to Market Order
                            instrument=self.testalice.get_instrument_by_token(exch, optiontoken).name
                            product_type = 'MARGIN'
                            exch_map = {'MCX': 'MCX', 'MFO': 'MCX', 'NFO': 'NSE', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSE'}
                            Exch = exch_map.get(exch, 'NSE')  # Defaulting to NSE if not found
                            if Exch =='NSE':
                                instrument=self.Fyers_NSE[(self.Fyers_NSE['exchangeName']==Exch)&(self.Fyers_NSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                            elif Exch =='BSE':
                                instrument=self.Fyers_BSE[(self.Fyers_BSE['exchangeName']==Exch)&(self.Fyers_BSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                            elif Exch =='MCX':
                                instrument=self.Fyers_MCX[(self.Fyers_MCX['exchangeName']==Exch)&(self.Fyers_MCX['exToken']==optiontoken)]['exSymName'].iloc[-1]
                            
                            data = {
                                "symbol": f"{Exch}:{instrument}",
                                "qty": int(optionlot) * int(quant),
                                "type": order_type,
                                "side": 1,
                                "productType": product_type,
                                "limitPrice": 0.0,
                                "stopPrice": 0.0,
                                "validity": "DAY",
                                "disclosedQty": 0,
                                "offlineOrder": False,
                                "orderTag": "tag1",
                                "stopLoss": 0.0,
                                "takeProfit": 0.0
                            }
                            ret=self.fyers[trade['user']].place_order(
                                data=data  
                            )
                        elif z['selectedbroker']=='angelone':
                            instrument=self.angelone_scripts[(self.angelone_scripts['exch_seg']==exch)&(self.angelone_scripts['token']==str(optiontoken))].iloc[-1]
                            orderparams = {
                                "variety": "NORMAL",
                                "tradingsymbol": instrument['symbol'],
                                "symboltoken": instrument['token'],
                                "transactiontype":  'BUY',
                                "exchange": exch,
                                "ordertype": "MARKET",
                                "producttype": "CARRYFORWARD",
                                "duration": "DAY",
                                "price": "0",
                                "squareoff": "0",
                                "stoploss": "0",
                                "quantity": int(optionlot) * int(quant)
                                }
                            # Method 1: Place an order and return the order ID
                            ret = self.angelone[trade['user']].placeOrder(orderparams) 
                        elif z['selectedbroker']=='dhan':
                            #exch=trad['exch']
                            try:
                                if exch=='NFO':
                                    exch1='NSE_FNO'
                                elif exch=='NSE':
                                    exch1='NSE_EQ'
                                elif exch=='BFO':
                                    exch1='BSE_FNO'
                                elif   exch=='BSE':
                                    exch1='BSE_EQ'
                                elif exch=='MFO' or  exch=='MCX':
                                    exch1='MCX_COMM'
                                
                                ret=self.dhan[trade['user']].place_order(security_id=str(optiontoken),            # HDFC Bank
                                    exchange_segment=exch1,
                                    transaction_type= 'BUY', 
                                    quantity=int(optionlot) * int(quant),
                                    order_type="MARKET",
                                    product_type="MARGIN",
                                    price=0, trigger_price=0, disclosed_quantity=0,
                        after_market_order=False, validity='DAY', amo_time='OPEN',
                        bo_profit_value=None, bo_stop_loss_Value=None, tag=None )
                                print(ret)
                            except Exception as e:
                                print(f"[ERROR] Order failed but returning True anyway: {e}")

                            ret = True
                            print(ret)
                        elif z['selectedbroker']=='zerodha':
                            tradingsymbol=self.kiteSymboldf[(self.kiteSymboldf['exchange']==exch)&(self.kiteSymboldf['exchange_token']==optiontoken)]['tradingsymbol'].iloc[-1]
                            ret=self.zerodha[trade['user']].place_order(tradingsymbol=tradingsymbol,
                                                exchange=exch,
                                                transaction_type="BUY" ,
                                                quantity=int(trade['optionlot']) * int(quant),
                                                variety="regular",
                                                order_type="MARKET",
                                                product="NRML",
                                                validity="DAY")
                            print(ret)
                        elif z['selectedbroker']=='mofs':
                            #exch=trad['exch']
                            exch_map = {'NFO': 'NSEFO', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSEFO', 'MCX': 'MCX'}
                            z1 = self.db['apis'].find_one({'broker':z['selectedbroker'],'user':trade['user']})
                            
                            Orderinfo = {
                             "clientcode":z1['client_id'],      
                             "exchange":exch_map[exch],
                             "symboltoken":optiontoken,
                             "buyorsell":"BUY" ,
                             "ordertype":"MARKET",
                             "producttype":"NORMAL",
                             "orderduration":"DAY",
                             "price":0,
                             "triggerprice":0,
                             "quantityinlot": int(quant),
                             "disclosedquantity":0,
                             "amoorder":"N",
                             "algoid":"",
                             "tag":" "
                            }
                            ret=(self.mofs[trade['user']].PlaceOrder(Orderinfo))
                        elif z['selectedbroker']=='smc':
                            #exch=trad['exch']
                            exch_map = {'NFO': 'NSEFO', 'NSE': 'NSECM', 'BSE': 'BSECM', 'BFO': 'BSEFO', 'MCX': 'MCXFO'}
                            ret=self.smc[trade['user']].place_order( exchangeSegment=exch_map[exch],
                            exchangeInstrumentID=int(optiontoken),
                            productType='NRML',
                            orderType='MARKET',
                            orderSide='BUY',
                            timeInForce='DAY',
                            disclosedQuantity=0,
                            orderQuantity=int(optionlot) * int(quant),
                            limitPrice=0,
                            stopPrice=0,
                            apiOrderSource="WEBAPI",
                            orderUniqueIdentifier="123abc")
                        elif z['selectedbroker']=='mstock':
                            #exch=trad['exch']
                            exch_map = {'MCX': 'MCX', 'MFO': 'MCX', 'NFO': 'NSE', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSE'}
                            Exch = exch_map.get(exch, 'NSE')  # Defaulting to NSE if not found
                            if Exch =='NSE':
                                instrument=self.Fyers_NSE[(self.Fyers_NSE['exchangeName']==Exch)&(self.Fyers_NSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                            elif Exch =='BSE':
                                instrument=self.Fyers_BSE[(self.Fyers_BSE['exchangeName']==Exch)&(self.Fyers_BSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                            elif Exch =='MCX':
                                instrument=self.Fyers_MCX[(self.Fyers_MCX['exchangeName']==Exch)&(self.Fyers_MCX['exToken']==optiontoken)]['exSymName'].iloc[-1]
                            apikey=self.mstock[trade['user']]['apikey']
                            access_token=self.mstock[trade['user']]['access_token']
                            headers = {
                                'X-Mirae-Version': '1',
                                'Authorization':  f'token {apikey}:{access_token}',
                                'Content-Type': 'application/x-www-form-urlencoded',
                            }
                            data = {
                                'tradingsymbol': instrument,
                                'exchange': exch,
                                'transaction_type': 'BUY',
                                'order_type': 'MARKET',
                                'quantity': int(optionlot) * int(quant),
                                'product': 'NRML',
                                'validity': 'DAY',
                                'price': '0',
                                'variety':'regular'
                            }

                            response = requests.post('https://api.mstock.trade/openapi/typea/orders/regular', headers=headers, data=data)
                            ret=(response.json())
                            
                        

                else:
                    #place_trade('NFO',trade['EntryOption'], trade['Lot'], 'sell')

                    z=self.broker_collection.find_one({'user':trade['user']})
                    if z['selectedbroker']=='shoonya':
                        ret = self.shoonya[trade['user']].place_order(buy_or_sell='B', product_type='M',
                            exchange=exch, tradingsymbol=option, 
                            quantity=int(optionlot)*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                            retention='DAY', remarks='my_order_001')
                    elif z['selectedbroker']=='aliceblue':
                        instrument=self.alice[trade['user']].get_instrument_by_token(exch, optiontoken)
                        ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Buy ,
                                     instrument = instrument,
                                     quantity = int(optionlot)*int(trade['lot']),
                                     order_type = OrderType.Market,
                                     product_type =ProductType.Delivery,
                                     price = 0.0,
                                     trigger_price = None,
                                     stop_loss = None,
                                     square_off = None,
                                     trailing_sl = None,
                                     is_amo = False,
                                     order_tag='order1')

                    elif z['selectedbroker']=='fyers':
                        print('fyers')
                        # Determine order type based on trade
                        order_type = 2  # Default to Market Order
                        
                        instrument=self.testalice.get_instrument_by_token(exch, optiontoken).name
                        # Determine product type based on position type
                        product_type = 'MARGIN'

                        exch_map = {'MCX': 'MCX', 'MFO': 'MCX', 'NFO': 'NSE', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSE'}
                        Exch = exch_map.get(exch, 'NSE')
                        if Exch =='NSE':
                            instrument=self.Fyers_NSE[(self.Fyers_NSE['exchangeName']==Exch)&(self.Fyers_NSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                        elif Exch =='BSE':
                            instrument=self.Fyers_BSE[(self.Fyers_BSE['exchangeName']==Exch)&(self.Fyers_BSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                        elif Exch =='MCX':
                            instrument=self.Fyers_MCX[(self.Fyers_MCX['exchangeName']==Exch)&(self.Fyers_MCX['exToken']==optiontoken)]['exSymName'].iloc[-1]
                        
                        # Prepare order data
                        data = {
                            "symbol": f"{Exch}:{instrument}",
                            "qty": int(optionlot) * int(trade['lot']),
                            "type": order_type,
                            "side": 1 ,
                            "productType": product_type,
                            "limitPrice": 0.0,
                            "stopPrice": 0.0,
                            "validity": "DAY",
                            "disclosedQty": 0,
                            "offlineOrder": False,
                            "orderTag": "tag1",
                            "stopLoss": 0.0,
                            "takeProfit": 0.0
                        }
                        ret=self.fyers[trade['user']].place_order(
                            data=data  
                        ) 
                    elif z['selectedbroker']=='angelone':
                        instrument=self.angelone_scripts[(self.angelone_scripts['exch_seg']==exch)&(self.angelone_scripts['token']==str(optiontoken))].iloc[-1]
                        orderparams = {
                            "variety": "NORMAL",
                            "tradingsymbol": instrument['symbol'],
                            "symboltoken": instrument['token'],
                            "transactiontype": "BUY" ,
                            "exchange": exch,
                            "ordertype": "MARKET",
                            "producttype": "CARRYFORWARD",
                            "duration": "DAY",
                            "price": "0",
                            "squareoff": "0",
                            "stoploss": "0",
                            "quantity": int(optionlot) * int(trade['lot'])
                            }
                        # Method 1: Place an order and return the order ID
                        ret = self.angelone[trade['user']].placeOrder(orderparams) 
                    elif z['selectedbroker']=='dhan':
                        try:
                            #exch=trad['exch']
                            if exch=='NFO':
                                exch1='NSE_FNO'
                            elif exch=='NSE':
                                exch1='NSE_EQ'
                            elif exch=='BFO':
                                exch1='BSE_FNO'
                            elif   exch=='BSE':
                                exch1='BSE_EQ'
                            elif exch=='MFO' or  exch=='MCX':
                                exch1='MCX_COMM'
                            
                            ret=self.dhan[trade['user']].place_order(security_id=str(optiontoken),            # HDFC Bank
                                exchange_segment=exch1,
                                transaction_type=  'BUY', 
                                quantity=int(optionlot) * int(trade['lot']),
                                order_type="MARKET",
                                product_type="MARGIN",
                                price=0, trigger_price=0, disclosed_quantity=0,
                        after_market_order=False, validity='DAY', amo_time='OPEN',
                        bo_profit_value=None, bo_stop_loss_Value=None, tag=None )
                            print(ret)
                        except Exception as e:
                            print(f"[ERROR] Order failed but returning True anyway: {e}")

                        ret = True
                        print(ret)
                    elif z['selectedbroker']=='zerodha':
                        exch=trad['exch']
                        tradingsymbol=self.kiteSymboldf[(self.kiteSymboldf['exchange']==exch)&(self.kiteSymboldf['exchange_token']==optiontoken)]['tradingsymbol'].iloc[-1]
                        ret=self.zerodha[trade['user']].place_order(tradingsymbol=tradingsymbol,
                                            exchange=exch,
                                            transaction_type="BUY" ,
                                            quantity=int(optionlot) * int(trade['lot']),
                                            variety="regular",
                                            order_type="MARKET",
                                            product="NRML",
                                            validity="DAY")
                        print(ret)
                    elif z['selectedbroker']=='mofs':
                            #exch=trad['exch']
                            exch_map = {'NFO': 'NSEFO', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSEFO', 'MCX': 'MCX'}
                            z1 = self.db['apis'].find_one({'broker':z['selectedbroker'],'user':trade['user']})
                            
                            Orderinfo = {
                             "clientcode":z1['client_id'],      
                             "exchange":exch_map[exch],
                             "symboltoken":optiontoken,
                             "buyorsell":"BUY" ,
                             "ordertype":"MARKET",
                             "producttype":"NORMAL",
                             "orderduration":"DAY",
                             "price":0,
                             "triggerprice":0,
                             "quantityinlot":int(trade['lot']),
                             "disclosedquantity":0,
                             "amoorder":"N",
                             "algoid":"",
                             "tag":" "
                            }
                            ret=(self.mofs[trade['user']].PlaceOrder(Orderinfo))
                        #print(self.prices)
                    elif z['selectedbroker']=='smc':
                        #exch=trad['exch']
                        exch_map = {'NFO': 'NSEFO', 'NSE': 'NSECM', 'BSE': 'BSECM', 'BFO': 'BSEFO', 'MCX': 'MCXFO'}
                        ret=self.smc[trade['user']].place_order( exchangeSegment=exch_map[exch],
                        exchangeInstrumentID=int(optiontoken),
                        productType='NRML',
                        orderType='MARKET',
                        orderSide='BUY',
                        timeInForce='DAY',
                        disclosedQuantity=0,
                        orderQuantity=int(optionlot) * int(trade['lot']),
                        limitPrice=0,
                        stopPrice=0,
                        apiOrderSource="WEBAPI",
                        orderUniqueIdentifier="123abc")
                    elif z['selectedbroker']=='mstock':
                        #exch=trad['exch']
                        exch_map = {'MCX': 'MCX', 'MFO': 'MCX', 'NFO': 'NSE', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSE'}
                        Exch = exch_map.get(exch, 'NSE')  # Defaulting to NSE if not found
                        if Exch =='NSE':
                            instrument=self.Fyers_NSE[(self.Fyers_NSE['exchangeName']==Exch)&(self.Fyers_NSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                        elif Exch =='BSE':
                            instrument=self.Fyers_BSE[(self.Fyers_BSE['exchangeName']==Exch)&(self.Fyers_BSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                        elif Exch =='MCX':
                            instrument=self.Fyers_MCX[(self.Fyers_MCX['exchangeName']==Exch)&(self.Fyers_MCX['exToken']==optiontoken)]['exSymName'].iloc[-1]
                        apikey=self.mstock[trade['user']]['apikey']
                        access_token=self.mstock[trade['user']]['access_token']
                        headers = {
                            'X-Mirae-Version': '1',
                            'Authorization':  f'token {apikey}:{access_token}',
                            'Content-Type': 'application/x-www-form-urlencoded',
                        }
                        data = {
                            'tradingsymbol': instrument,
                            'exchange': exch,
                            'transaction_type': 'BUY',
                            'order_type': 'MARKET',
                            'quantity': int(optionlot) * int(trade['lot']),
                            'product': 'NRML',
                            'validity': 'DAY',
                            'price': '0',
                            'variety':'regular'
                        }

                        response = requests.post('https://api.mstock.trade/openapi/typea/orders/regular', headers=headers, data=data)
                        ret=(response.json())
                print(ret)
            #print('i am goee')
            #print('i am goee')
            
            pos={'user':str(trade['user']),'botname':trade['botname'],'time':int(datetime.datetime.now().timestamp()),'symbol':symbol,'entry_price':float(pricesss)
            ,'side':OTYPE,'status':"open",'pnl':0,'lot':trade['lot'],'initial_lot':trade['lot'],
            'optionentry':float(pricesss),'optionexit':float(pricesss),'optionlot':int(optionlot),'optionexpiry':str(optionexpiry),
            'optionname':str(option), 'pnlhalf':0,"decision":"intrade",'BSmode':True,'entrycond':Signal,'exitcond':self.oppocond(Signal),'entry_id':int(datetime.datetime.now().timestamp()),'live':trade['live'],
            'exch':exch,'current_price':float(pricesss),'botcode':trade['botcode'],'optiontoken':int(optiontoken),'trail_stoploss':0}
            #print(pos)
            self.opositions_collection.insert_one(pos)
            self.strategy_collection.update_one({'botcode': trade['botcode']}, {'$set': {'position':'in'} })
        except Exception as e:
            print(f"Error in FBUY: {e}")

        
    def FSELL(self,trade,OTYPE,Signal):
        try:
            
            option,optionlot,optionexpiry,optiontoken=self.MainFutureSelect(trade['symbol'],trade['Expiry'])
            #print( option,optionlot,optionexpiry)
            rollover1=datetime.datetime.strptime(str(optionexpiry)+' '+str(trade['RolloverTime']), "%Y-%m-%d %H:%M")
            if (datetime.datetime.now()+datetime.timedelta(days=trade['DaysHead']))>=rollover1:
                
                if 'Current Month' in trade['Expiry']:
                    trade['Expiry']='Next Month'

                #option,optionlot,optionexpiry=self.MainOptionSelect(trade['symbol'],OTYPE, trade['strike'],trade['Expiry']) 
                option,optionlot,optionexpiry,optiontoken=self.MainFutureSelect(trade['symbol'],trade['Expiry'])            

            symbol=self._symboltransformmonthfut(trade['Expiry'],trade['symbol'])
            #self.add_symbol_to_websocket(option)
            #print(self.prices)
            trade['option']=option
            exch='NFO'
            if trade['symbol']=='CRUDEOIL':
                exch='MCX'
            if trade['symbol']=='SENSEX':
                exch='BFO'
            instrument=self.testalice.get_instrument_by_symbol(exch, trade['option'])
            print(instrument)

            if type(instrument)==dict:
                instrument = Instrument(exchange=exch, token=int(optiontoken), symbol=trade['symbol'], name=option, expiry='', lot_size=optionlot)
            if trade['live']:
                lot=trade['lot']
                if lot>20:
                    totalquant=[trade['slicing']]*int(lot/trade['slicing'])
                    if (lot%trade['slicing'])>0 :
                        totalquant.append(lot%trade['slicing'])
                    for quant in totalquant:
                        #place_trade('NFO',trade['EntryOption'], quant, 'sell')
                        z=self.broker_collection.find_one({'user':trade['user']})
                        if z['selectedbroker']=='shoonya':
                            ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                                exchange=exch, tradingsymbol=option, 
                                quantity=int(optionlot)*int(quant), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                retention='DAY', remarks='my_order_001')
                        elif z['selectedbroker']=='aliceblue':
                            instrument=self.alice[trade['user']].get_instrument_by_token(exch, optiontoken)
                            ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell ,
                                         instrument = instrument,
                                         quantity = int(optionlot)*int(quant),
                                         order_type = OrderType.Market,
                                         product_type =ProductType.Delivery,
                                         price = 0.0,
                                         trigger_price = None,
                                         stop_loss = None,
                                         square_off = None,
                                         trailing_sl = None,
                                         is_amo = False,
                                         order_tag='order1')
                        elif z['selectedbroker']=='fyers':
                            print('fyers')
                            # Determine order type based on trade
                            order_type = 2  # Default to Market Order
                            
                            instrument=self.testalice.get_instrument_by_token(exch, optiontoken).name
                            # Determine product type based on position type
                            product_type = 'MARGIN'

                            exch_map = {'MCX': 'MCX', 'MFO': 'MCX', 'NFO': 'NSE', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSE'}
                            Exch = exch_map.get(exch, 'NSE')
                            if Exch =='NSE':
                                instrument=self.Fyers_NSE[(self.Fyers_NSE['exchangeName']==Exch)&(self.Fyers_NSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                            elif Exch =='BSE':
                                instrument=self.Fyers_BSE[(self.Fyers_BSE['exchangeName']==Exch)&(self.Fyers_BSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                            elif Exch =='MCX':
                                instrument=self.Fyers_MCX[(self.Fyers_MCX['exchangeName']==Exch)&(self.Fyers_MCX['exToken']==optiontoken)]['exSymName'].iloc[-1]
                            
                            # Prepare order data
                            data = {
                                "symbol": f"{Exch}:{instrument}",
                                "qty": int(optionlot) * int(   quant),
                                "type": order_type,
                                "side":  -1,
                                "productType": product_type,
                                "limitPrice": 0.0,
                                "stopPrice": 0.0,
                                "validity": "DAY",
                                "disclosedQty": 0,
                                "offlineOrder": False,
                                "orderTag": "tag1",
                                "stopLoss": 0.0,
                                "takeProfit": 0.0
                            }
                            ret=self.fyers[trade['user']].place_order(
                                data=data  
                            )
                        elif z['selectedbroker']=='angelone':
                            instrument=self.angelone_scripts[(self.angelone_scripts['exch_seg']==exch)&(self.angelone_scripts['token']==str(optiontoken))].iloc[-1]
                            orderparams = {
                                "variety": "NORMAL",
                                "tradingsymbol": instrument['symbol'],
                                "symboltoken": instrument['token'],
                                "transactiontype": "SELL" ,
                                "exchange":exch,
                                "ordertype": "MARKET",
                                "producttype": "CARRYFORWARD",
                                "duration": "DAY",
                                "price": "0",
                                "squareoff": "0",
                                "stoploss": "0",
                                "quantity": int(optionlot) * int(   quant)
                                }
                            # Method 1: Place an order and return the order ID
                            ret = self.angelone[trade['user']].placeOrder(orderparams) 
                        elif z['selectedbroker']=='dhan':
                            try:
                                #exch=trad['exch']
                                if exch=='NFO':
                                    exch1='NSE_FNO'
                                elif exch=='NSE':
                                    exch1='NSE_EQ'
                                elif exch=='BFO':
                                    exch1='BSE_FNO'
                                elif   exch=='BSE':
                                    exch1='BSE_EQ'
                                elif exch=='MFO' or  exch=='MCX':
                                    exch1='MCX_COMM'
                                
                                ret=self.dhan[trade['user']].place_order(security_id=str(optiontoken),            # HDFC Bank
                                    exchange_segment=exch1,
                                    transaction_type= "SELL" , 
                                    quantity=int(optionlot) * int(quant),
                                    order_type="MARKET",
                                    product_type="MARGIN",
                                    price=0, trigger_price=0, disclosed_quantity=0,
                                        after_market_order=False, validity='DAY', amo_time='OPEN',
                                        bo_profit_value=None, bo_stop_loss_Value=None, tag=None )
                                print(ret)
                            except Exception as e:
                                print(f"[ERROR] Order failed but returning True anyway: {e}")

                            ret = True
                            print(ret)
                        elif z['selectedbroker']=='zerodha':
                            tradingsymbol=self.kiteSymboldf[(self.kiteSymboldf['exchange']==exch)&(self.kiteSymboldf['exchange_token']==optiontoken)]['tradingsymbol'].iloc[-1]
                            ret=self.zerodha[trade['user']].place_order(tradingsymbol=tradingsymbol,
                                                exchange=exch,
                                                transaction_type= 'SELL',
                                                quantity=int(optionlot) * int(quant),
                                                variety="regular",
                                                order_type="MARKET",
                                                product="NRML",
                                                validity="DAY")
                            print(ret)

                        elif z['selectedbroker']=='mofs':
                            #exch=trad['exch']
                            exch_map = {'NFO': 'NSEFO', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSEFO', 'MCX': 'MCX'}
                            z1 = self.db['apis'].find_one({'broker':z['selectedbroker'],'user':trade['user']})
                            
                            Orderinfo = {
                             "clientcode":z1['client_id'],      
                             "exchange":exch_map[exch],
                             "symboltoken":optiontoken,
                             "buyorsell":"SELL" ,
                             "ordertype":"MARKET",
                             "producttype":"NORMAL",
                             "orderduration":"DAY",
                             "price":0,
                             "triggerprice":0,
                             "quantityinlot": int(quant),
                             "disclosedquantity":0,
                             "amoorder":"N",
                             "algoid":"",
                             "tag":" "
                            }
                            ret=(self.mofs[trade['user']].PlaceOrder(Orderinfo))
                        elif z['selectedbroker']=='smc':
                            #exch=trad['exch']
                            exch_map = {'NFO': 'NSEFO', 'NSE': 'NSECM', 'BSE': 'BSECM', 'BFO': 'BSEFO', 'MCX': 'MCXFO'}
                            ret=self.smc[trade['user']].place_order( exchangeSegment=exch_map[exch],
                            exchangeInstrumentID=int(optiontoken),
                            productType='NRML',
                            orderType='MARKET',
                            orderSide='SELL',
                            timeInForce='DAY',
                            disclosedQuantity=0,
                            orderQuantity=int(optionlot) * int(quant),
                            limitPrice=0,
                            stopPrice=0,
                            apiOrderSource="WEBAPI",
                            orderUniqueIdentifier="123abc")
                        elif z['selectedbroker']=='mstock':
                            #exch=trad['exch']
                            exch_map = {'MCX': 'MCX', 'MFO': 'MCX', 'NFO': 'NSE', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSE'}
                            Exch = exch_map.get(exch, 'NSE')  # Defaulting to NSE if not found
                            if Exch =='NSE':
                                instrument=self.Fyers_NSE[(self.Fyers_NSE['exchangeName']==Exch)&(self.Fyers_NSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                            elif Exch =='BSE':
                                instrument=self.Fyers_BSE[(self.Fyers_BSE['exchangeName']==Exch)&(self.Fyers_BSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                            elif Exch =='MCX':
                                instrument=self.Fyers_MCX[(self.Fyers_MCX['exchangeName']==Exch)&(self.Fyers_MCX['exToken']==optiontoken)]['exSymName'].iloc[-1]
                            apikey=self.mstock[trade['user']]['apikey']
                            access_token=self.mstock[trade['user']]['access_token']
                            headers = {
                                'X-Mirae-Version': '1',
                                'Authorization':  f'token {apikey}:{access_token}',
                                'Content-Type': 'application/x-www-form-urlencoded',
                            }
                            data = {
                                'tradingsymbol': instrument,
                                'exchange': exch,
                                'transaction_type': 'SELL',
                                'order_type': 'MARKET',
                                'quantity': int(optionlot) * int(quant),
                                'product': 'NRML',
                                'validity': 'DAY',
                                'price': '0',
                                'variety':'regular'
                            }

                            response = requests.post('https://api.mstock.trade/openapi/typea/orders/regular', headers=headers, data=data)
                            ret=(response.json())
                else:
                    #place_trade('NFO',trade['EntryOption'], trade['Lot'], 'sell')

                    z=self.broker_collection.find_one({'user':trade['user']})
                    if z['selectedbroker']=='shoonya':
                        ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                            exchange=exch, tradingsymbol=option, 
                            quantity=int(optionlot)*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                            retention='DAY', remarks='my_order_001')
                    elif z['selectedbroker']=='aliceblue':
                        instrument=self.alice[trade['user']].get_instrument_by_token(exch, optiontoken)
                        ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell ,
                                     instrument = instrument,
                                     quantity = int(optionlot)*int(trade['lot']),
                                     order_type = OrderType.Market,
                                     product_type =ProductType.Delivery,
                                     price = 0.0,
                                     trigger_price = None,
                                     stop_loss = None,
                                     square_off = None,
                                     trailing_sl = None,
                                     is_amo = False,
                                     order_tag='order1')
                    elif z['selectedbroker']=='fyers':
                        print('fyers')
                        # Determine order type based on trade
                        order_type = 2  # Default to Market Order
                        exch_map = {'MCX': 'MCX', 'MFO': 'MCX', 'NFO': 'NSE', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSE'}
                        Exch = exch_map.get(exch, 'NSE')
                        # Determine product type based on position type
                        product_type = 'MARGIN'
   
                        
                        instrument=self.testalice.get_instrument_by_token(exch, optiontoken).name
                        # Prepare order data
                        if Exch =='NSE':
                            instrument=self.Fyers_NSE[(self.Fyers_NSE['exchangeName']==Exch)&(self.Fyers_NSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                        elif Exch =='BSE':
                            instrument=self.Fyers_BSE[(self.Fyers_BSE['exchangeName']==Exch)&(self.Fyers_BSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                        elif Exch =='MCX':
                            instrument=self.Fyers_MCX[(self.Fyers_MCX['exchangeName']==Exch)&(self.Fyers_MCX['exToken']==optiontoken)]['exSymName'].iloc[-1]
                        
                        data = {
                            "symbol": f"{Exch}:{instrument}",
                            "qty": int(optionlot) * int(   trade['lot']),
                            "type": order_type,
                            "side":-1,
                            "productType": product_type,
                            "limitPrice": 0.0,
                            "stopPrice": 0.0,
                            "validity": "DAY",
                            "disclosedQty": 0,
                            "offlineOrder": False,
                            "orderTag": "tag1",
                            "stopLoss": 0.0,
                            "takeProfit": 0.0
                        }
                        ret=self.fyers[trade['user']].place_order(
                            data=data  
                        ) 
                    elif z['selectedbroker']=='angelone':
                        instrument=self.angelone_scripts[(self.angelone_scripts['exch_seg']==exch)&(self.angelone_scripts['token']==str(optiontoken))].iloc[-1]
                        orderparams = {
                            "variety": "NORMAL",
                            "tradingsymbol": instrument['symbol'],
                            "symboltoken": instrument['token'],
                            "transactiontype": "SELL",
                            "exchange": exch,
                            "ordertype": "MARKET",
                            "producttype": "CARRYFORWARD",
                            "duration": "DAY",
                            "price": "0",
                            "squareoff": "0",
                            "stoploss": "0",
                            "quantity": int(trade['optionlot'])*int(trade['lot'])
                            }
                        # Method 1: Place an order and return the order ID
                        ret = self.angelone[trade['user']].placeOrder(orderparams) 
                    elif z['selectedbroker']=='dhan':
                        try:
                            exch=trad['exch']
                            if exch=='NFO':
                                exch1='NSE_FNO'
                            elif exch=='NSE':
                                exch1='NSE_EQ'
                            elif exch=='BFO':
                                exch1='BSE_FNO'
                            elif   exch=='BSE':
                                exch1='BSE_EQ'
                            elif exch=='MFO' or  exch=='MCX':
                                exch1='MCX_COMM'
                            
                            ret=self.dhan[trade['user']].place_order(security_id=str(optiontoken),            # HDFC Bank
                                exchange_segment=exch1,
                                transaction_type= "SELL" , 
                                quantity=int(optionlot) * int(trade['lot']),
                                order_type="MARKET",
                                product_type="MARGIN",
                                price=0, trigger_price=0, disclosed_quantity=0,
                                after_market_order=False, validity='DAY', amo_time='OPEN',
                                bo_profit_value=None, bo_stop_loss_Value=None, tag=None )
                            print(ret)
                        except Exception as e:
                            print(f"[ERROR] Order failed but returning True anyway: {e}")

                        ret = True
                        print(ret)
                    elif z['selectedbroker']=='zerodha':
                        tradingsymbol=self.kiteSymboldf[(self.kiteSymboldf['exchange']==exch)&(self.kiteSymboldf['exchange_token']==optiontoken)]['tradingsymbol'].iloc[-1]
                        ret=self.zerodha[trade['user']].place_order(tradingsymbol=tradingsymbol,
                                            exchange=exch,
                                            transaction_type= 'SELL',
                                            quantity=int(optionlot) * int(trade['lot']),
                                            variety="regular",
                                            order_type="MARKET",
                                            product="NRML",
                                            validity="DAY")
                        print(ret)
                    elif z['selectedbroker']=='mofs':
                            #exch=trad['exch']
                            exch_map = {'NFO': 'NSEFO', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSEFO', 'MCX': 'MCX'}
                            z1 = self.db['apis'].find_one({'broker':z['selectedbroker'],'user':trade['user']})
                            
                            Orderinfo = {
                             "clientcode":z1['client_id'],      
                             "exchange":exch_map[exch],
                             "symboltoken":optiontoken,
                             "buyorsell":"SELL" ,
                             "ordertype":"MARKET",
                             "producttype":"NORMAL",
                             "orderduration":"DAY",
                             "price":0,
                             "triggerprice":0,
                             "quantityinlot": int(trade['lot']),
                             "disclosedquantity":0,
                             "amoorder":"N",
                             "algoid":"",
                             "tag":" "
                            }
                            ret=(self.mofs[trade['user']].PlaceOrder(Orderinfo))
                        #print(self.prices)
                    elif z['selectedbroker']=='smc':
                        #exch=trad['exch']
                        exch_map = {'NFO': 'NSEFO', 'NSE': 'NSECM', 'BSE': 'BSECM', 'BFO': 'BSEFO', 'MCX': 'MCXFO'}
                        ret=self.smc[trade['user']].place_order( exchangeSegment=exch_map[exch],
                        exchangeInstrumentID=int(optiontoken),
                        productType='NRML',
                        orderType='MARKET',
                        orderSide='SELL',
                        timeInForce='DAY',
                        disclosedQuantity=0,
                        orderQuantity=int(optionlot) * int(trade['lot']),
                        limitPrice=0,
                        stopPrice=0,
                        apiOrderSource="WEBAPI",
                        orderUniqueIdentifier="123abc")
                    elif z['selectedbroker']=='mstock':
                        #exch=trad['exch']
                        exch_map = {'MCX': 'MCX', 'MFO': 'MCX', 'NFO': 'NSE', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSE'}
                        Exch = exch_map.get(exch, 'NSE')  # Defaulting to NSE if not found
                        if Exch =='NSE':
                            instrument=self.Fyers_NSE[(self.Fyers_NSE['exchangeName']==Exch)&(self.Fyers_NSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                        elif Exch =='BSE':
                            instrument=self.Fyers_BSE[(self.Fyers_BSE['exchangeName']==Exch)&(self.Fyers_BSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                        elif Exch =='MCX':
                            instrument=self.Fyers_MCX[(self.Fyers_MCX['exchangeName']==Exch)&(self.Fyers_MCX['exToken']==optiontoken)]['exSymName'].iloc[-1]
                        apikey=self.mstock[trade['user']]['apikey']
                        access_token=self.mstock[trade['user']]['access_token']
                        headers = {
                            'X-Mirae-Version': '1',
                            'Authorization':  f'token {apikey}:{access_token}',
                            'Content-Type': 'application/x-www-form-urlencoded',
                        }
                        data = {
                            'tradingsymbol': instrument,
                            'exchange': exch,
                            'transaction_type': 'SELL',
                            'order_type': 'MARKET',
                            'quantity': int(optionlot) * int(trade['lot']),
                            'product': 'NRML',
                            'validity': 'DAY',
                            'price': '0',
                            'variety':'regular'
                        }

                        response = requests.post('https://api.mstock.trade/openapi/typea/orders/regular', headers=headers, data=data)
                        ret=(response.json())
                print(ret)
            pricesss=0
            if option in list(self.prices.keys()):
                pricesss=float(self.prices[option])
            elif option in list(self.sprices.keys()):
                pricesss=float(self.sprices[option])
            else:
                pricesss=float(self.prices[symbol])
            pos={'user':str(trade['user']),'botname':trade['botname'],'time':int(datetime.datetime.now().timestamp()),'symbol':symbol,'entry_price':float(pricesss)
            ,'side':OTYPE,'status':"open",'pnl':0,'lot':trade['lot'],'initial_lot':trade['lot'],
            'optionentry':float(pricesss),'optionexit':float(pricesss),'optionlot':int(optionlot),'optionexpiry':str(optionexpiry),
            'optionname':str(option), 'pnlhalf':0,"decision":"intrade",'BSmode':False,'entrycond':Signal,'exitcond':self.oppocond(Signal),'entry_id':int(datetime.datetime.now().timestamp()),'live':trade['live'],
            'exch':exch,'current_price':float(pricesss),'botcode':trade['botcode'],'optiontoken':int(optiontoken),'trail_stoploss':0}
            #print(pos)
            self.opositions_collection.insert_one(pos)
            self.strategy_collection.update_one({'botcode': trade['botcode']}, {'$set': {'position':'in'} })
        except Exception as e:
            print(f"Error in FSELL: {e}")

        
            




    def EBUY(self,trade,symbol):
        try:

            #MainEquitySelect
            option,optionlot,optiontoken=self.MainEquitySelect(symbol)
            #option,optionlot,optionexpiry,optiontoken=self.MainOptionSelect( trade['symbol'],OTYPE, trade['strike'],trade['Expiry'])
            #print(option,optionlot,optiontoken)

            mainoption=option
            side='BUY'
            if trade['strategy']!='EQSSALGO':
                if symbol in self.topbottombuylist:
                    side='BUY'
                    #option,optionlot,optiontoken=self.MainEquitySelect(symbol)
                if symbol in self.topbottomselllist:
                    side='SELL'
                    #option,optionlot,optiontoken=self.MainEquitySelect(symbol)
            else:
                side='BUY'

            
            self.add_symbol_to_websocket(str(option))
            print(self.prices)
            trade['option']=str(option)

            exch='NSE'
            #if trade['symbol']=='CRUDEOIL':
            #    exch='MCX'
            instrument=self.testalice.get_instrument_by_symbol(exch, trade['option'])
            print(instrument)
            #option=option.replace('-EQ','')
            if type(instrument)==dict:
                
                self.add_symbol_to_websocket(str(option))
                ftok=exch+'|'+str(int(optiontoken))
                self.add_to_websocket(ftok)
                instrument = Instrument(exchange=exch, token=int(optiontoken), symbol=symbol, name=str(option), expiry='', lot_size=int(optionlot))
            print(self.prices)
            if option in list(self.prices.keys()):
                pricesss=float(self.prices[option])
            elif option in list(self.sprices.keys()):
                pricesss=float(self.sprices[option])
            else:
                pricesss=float(self.prices[option])
            
            print('equity price: {}'.format(str(pricesss)))
            print(instrument)
            accountbalance=0
            accountbalance=float(self.alice[trade['user']].get_balance()[0]['net'])
            lot=0
            if not trade['live']:
                accountbalance=100000
            if trade['FixedLot'] == 'Fixed':
                lot= int(int(trade['lot'])/float(pricesss))
            elif trade['FixedLot'] == 'QTY':
                lot=int(trade['lot'])
            else:
                lot=int(((float(trade['lot'])/100)*accountbalance)/float(pricesss))
            if lot==0:
                lot=1
            if trade['strategy']=='EQSSALGO':
                lot=lot*trade['ssteps'][symbol]
            pos={'user':str(trade['user']),'botname':trade['botname'],'time':int(datetime.datetime.now().timestamp()),'symbol':symbol,'entry_price':float(pricesss)
            ,'side':side,'status':"open",'pnl':0,'lot':int(lot),'initial_lot':int(lot),
            'optionentry':float(pricesss),'optionexit':float(pricesss),'optionlot':int(optionlot),'optionexpiry':str('-'),
            'optionname':str(trade['option']), 'pnlhalf':0,"decision":"intrade",'BSmode':True,'entrycond':1,'exitcond':-1,'entry_id':int(datetime.datetime.now().timestamp()),'live':trade['live'],
            'exch':exch,'current_price':float(pricesss),'botcode':trade['botcode'],'optiontoken':int(optiontoken),'trail_stoploss':0,'exittime':int(datetime.datetime.now().timestamp())}
            self.opositions_collection.insert_one(pos)
            self.strategy_collection.update_one({'botcode': trade['botcode']}, {'$set': {'position':'in'} })
            if trade['live']:
                pos=ProductType.Delivery
                pos1='C'
                if trade['positiontype']=='Equity':
                    pos=ProductType.Intraday
                    pos1='I'
                trans=TransactionType.Buy if side == 'BUY' else TransactionType.Sell
                trans1='B' if side == 'BUY' else 'S'
                
                z=self.broker_collection.find_one({'user':trade['user']})
                if z['selectedbroker']=='shoonya':
                    ret = self.shoonya[trade['user']].place_order(buy_or_sell=trans1, product_type=pos1,
                        exchange=exch, tradingsymbol=option, 
                        quantity=int(optionlot)*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                        retention='DAY', remarks='my_order_001')
                elif z['selectedbroker']=='aliceblue':
                    instrument=self.alice[trade['user']].get_instrument_by_token(exch, optiontoken)
                    ret=self.alice[trade['user']].place_order(transaction_type =trans ,
                                 instrument = instrument,
                                 quantity = int(optionlot)*int(trade['lot']),
                                 order_type = OrderType.Market,
                                 product_type =pos,
                                 price = 0.0,
                                 trigger_price = None,
                                 stop_loss = None,
                                 square_off = None,
                                 trailing_sl = None,
                                 is_amo = False,
                                 order_tag='order1')
                elif z['selectedbroker']=='fyers':
                    print('fyers')
                    order_type = 2  # Default to Market Order
                    instrument=self.testalice.get_instrument_by_token(exch, optiontoken).name
                    # Determine product type based on position type
                    if trade['positiontype'] == 'Equity':
                        product_type = 'INTRADAY'
                    elif trade['positiontype'] in ['Future', 'Option']:
                        product_type = 'MARGIN'
                    exch_map = {'MCX': 'MCX', 'MFO': 'MCX', 'NFO': 'NSE', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSE'}
                    Exch = exch_map.get(exch, 'NSE')  # Defaulting to NSE if not found
                    if Exch =='NSE':
                        instrument=self.Fyers_NSE[(self.Fyers_NSE['exchangeName']==Exch)&(self.Fyers_NSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                    elif Exch =='BSE':
                        instrument=self.Fyers_BSE[(self.Fyers_BSE['exchangeName']==Exch)&(self.Fyers_BSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                    elif Exch =='MCX':
                        instrument=self.Fyers_MCX[(self.Fyers_MCX['exchangeName']==Exch)&(self.Fyers_MCX['exToken']==optiontoken)]['exSymName'].iloc[-1]
                    
                    # Prepare order data
                    data = {
                        "symbol": f"{Exch}:{instrument}",
                        "qty": int(optionlot) * int(   trade['lot']),
                        "type": order_type,
                        "side": 1 if side == 'BUY' else -1,
                        "productType": product_type,
                        "limitPrice": 0.0,
                        "stopPrice": 0.0,
                        "validity": "DAY",
                        "disclosedQty": 0,
                        "offlineOrder": False,
                        "orderTag": "tag1",
                        "stopLoss": 0.0,
                        "takeProfit": 0.0
                    }
                    ret=self.fyers[trade['user']].place_order(
                        data=data  
                    )
                elif z['selectedbroker']=='angelone':
                        if trade['positiontype'] == 'Equity':
                            product_type = 'INTRADAY'
                        elif trade['positiontype'] in ['Future', 'Option']:
                            product_type = 'CARRYFORWARD'
                        instrument=self.angelone_scripts[(self.angelone_scripts['exch_seg']==exch)&(self.angelone_scripts['token']==str(optiontoken))].iloc[-1]
                        orderparams = {
                            "variety": "NORMAL",
                            "tradingsymbol": instrument['symbol'],
                            "symboltoken": instrument['token'],
                            "transactiontype": "BUY" if side == 'BUY' else 'SELL',
                            "exchange": exch,
                            "ordertype": "MARKET",
                            "producttype": product_type,
                            "duration": "DAY",
                            "price": "0",
                            "squareoff": "0",
                            "stoploss": "0",
                            "quantity": int(optionlot) * int(   trade['lot'])
                            }
                        ret = self.angelone[trade['user']].placeOrder(orderparams) 
                elif z['selectedbroker']=='dhan':
                    try:
                        exch=exch
                        if exch=='NFO':
                            exch1='NSE_FNO'
                        elif exch=='NSE':
                            exch1='NSE_EQ'
                        elif exch=='BFO':
                            exch1='BSE_FNO'
                        elif   exch=='BSE':
                            exch1='BSE_EQ'
                        elif exch=='MFO' or  exch=='MCX':
                            exch1='MCX_COMM'
                        if trade['positiontype'] == 'Equity':
                            product_type = 'INTRADAY'
                        elif trade['positiontype'] in ['Future', 'Option']:
                            product_type = 'MARGIN'
                        ret=self.dhan[trade['user']].place_order(security_id=str(optiontoken),            # HDFC Bank
                            exchange_segment=exch1,
                            transaction_type= "BUY" if side == 'BUY' else 'SELL', 
                            quantity=int(optionlot) * int(trade['lot']),
                            order_type="MARKET",
                            product_type=product_type,
                            price=0, trigger_price=0, disclosed_quantity=0,
                        after_market_order=False, validity='DAY', amo_time='OPEN',
                        bo_profit_value=None, bo_stop_loss_Value=None, tag=None )
                        print(ret)
                    except Exception as e:
                        print(f"[ERROR] Order failed but returning True anyway: {e}")

                    ret = True
                    print(ret)
                elif z['selectedbroker']=='zerodha':
                    if trade['positiontype'] == 'Equity':
                        product_type = 'MIS'
                    elif trade['positiontype'] in ['Future', 'Option']:
                        product_type = 'NRML'
                    tradingsymbol=self.kiteSymboldf[(self.kiteSymboldf['exchange']==exch)&(self.kiteSymboldf['exchange_token']==optiontoken)]['tradingsymbol'].iloc[-1]
                    ret=self.zerodha[trade['user']].place_order(tradingsymbol=tradingsymbol,
                                        exchange=exch,
                                        transaction_type="BUY" if side == 'BUY' else 'SELL',
                                        quantity=int(optionlot) * int(trade['lot']),
                                        variety="regular",
                                        order_type="MARKET",
                                        product=product_type,
                                        validity="DAY")
                elif z['selectedbroker']=='mofs':
                            #exch=trad['exch']
                            exch_map = {'NFO': 'NSEFO', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSEFO', 'MCX': 'MCX'}
                            z1 = self.db['apis'].find_one({'broker':z['selectedbroker'],'user':trade['user']})
                            
                            Orderinfo = {
                             "clientcode":z1['client_id'],      
                             "exchange":exch_map[exch],
                             "symboltoken":optiontoken,
                             "buyorsell":"BUY" if side == 'BUY' else 'SELL' ,
                             "ordertype":"MARKET",
                             "producttype":"DELIVERY",
                             "orderduration":"DAY",
                             "price":0,
                             "triggerprice":0,
                             "quantityinlot":int(trade['lot']),
                             "disclosedquantity":0,
                             "amoorder":"N",
                             "algoid":"",
                             "tag":" "
                            }
                            ret=(self.mofs[trade['user']].PlaceOrder(Orderinfo))
                        #print(self.prices)
                elif z['selectedbroker']=='smc':
                        #exch=trad['exch']
                        exch_map = {'NFO': 'NSEFO', 'NSE': 'NSECM', 'BSE': 'BSECM', 'BFO': 'BSEFO', 'MCX': 'MCXFO'}
                        ret=self.smc[trade['user']].place_order( exchangeSegment=exch_map[exch],
                        exchangeInstrumentID=int(optiontoken),
                        productType='CNC',
                        orderType='MARKET',
                        orderSide="BUY" if side == 'BUY' else 'SELL',
                        timeInForce='DAY',
                        disclosedQuantity=0,
                        orderQuantity=int(optionlot) * int(trade['lot']),
                        limitPrice=0,
                        stopPrice=0,
                        apiOrderSource="WEBAPI",
                        orderUniqueIdentifier="123abc")
                elif z['selectedbroker']=='mstock':
                        #exch=trad['exch']
                        exch_map = {'MCX': 'MCX', 'MFO': 'MCX', 'NFO': 'NSE', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSE'}
                        Exch = exch_map.get(exch, 'NSE')  # Defaulting to NSE if not found
                        if Exch =='NSE':
                            instrument=self.Fyers_NSE[(self.Fyers_NSE['exchangeName']==Exch)&(self.Fyers_NSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                        elif Exch =='BSE':
                            instrument=self.Fyers_BSE[(self.Fyers_BSE['exchangeName']==Exch)&(self.Fyers_BSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                        elif Exch =='MCX':
                            instrument=self.Fyers_MCX[(self.Fyers_MCX['exchangeName']==Exch)&(self.Fyers_MCX['exToken']==optiontoken)]['exSymName'].iloc[-1]
                        apikey=self.mstock[trade['user']]['apikey']
                        access_token=self.mstock[trade['user']]['access_token']
                        headers = {
                            'X-Mirae-Version': '1',
                            'Authorization':  f'token {apikey}:{access_token}',
                            'Content-Type': 'application/x-www-form-urlencoded',
                        }
                        data = {
                            'tradingsymbol': instrument,
                            'exchange': exch,
                            'transaction_type': "BUY" if side == 'BUY' else 'SELL',
                            'order_type': 'MARKET',
                            'quantity': int(optionlot) * int(trade['lot']),
                            'product': 'CNC',
                            'validity': 'DAY',
                            'price': '0',
                            'variety':'regular'
                        }

                        response = requests.post('https://api.mstock.trade/openapi/typea/orders/regular', headers=headers, data=data)
                        ret=(response.json())
                print(ret)

        except Exception as e:
            print(self.prices)
            print(f"Error in EBUY: {e}")

    def EOBUY(self,trade,symbol):
        try:

            #MainEquitySelect
            option,optionlot,optiontoken=self.MainEquitySelect( symbol)
            #option,optionlot,optionexpiry,optiontoken
            self.add_symbol_to_websocket(str(option))
            mainoption=option
            side='BUY'

            if trade['strategy']!='EQSSALGO':
                if symbol in self.topbottombuylist:
                    side='BUY'
                    option,optionlot,optionexpiry,optiontoken=self.MainEquityOptionSelect(mainoption, 'CE', 0,'Current Week')
                    if datetime.datetime.now().date()>(optionexpiry-datetime.timedelta(days=int(trade['DaysHead']))):
                        option,optionlot,optionexpiry,optiontoken=self.MainEquityOptionSelect(mainoption, 'CE', 0,'Next Week')
                if symbol in self.topbottomselllist:
                    side='SELL'
                    option,optionlot,optionexpiry,optiontoken=self.MainEquityOptionSelect(mainoption, 'PE', 0,'Current Week')
                    if datetime.datetime.now().date()>(optionexpiry-datetime.timedelta(days=int(trade['DaysHead']))):
                        option,optionlot,optionexpiry,optiontoken=self.MainEquityOptionSelect(mainoption, 'PE', 0,'Next Week')
            else:
                side='BUY'
            #option,optionlot,optionexpiry,optiontoken=self.MainOptionSelect( trade['symbol'],OTYPE, trade['strike'],trade['Expiry'])
            
            self.add_symbol_to_websocket(str(option))
            #print(self.prices)
            #print('hellow ')
            trade['option']=str(option)

            exch='NFO'
            #if trade['symbol']=='CRUDEOIL':
            #    exch='MCX'
            #instrument=self.testalice.get_instrument_by_symbol(exch, trade['option'])
            #if type(instrument)==dict:
            #print(self.NfoAB[self.NfoAB['Trading Symbol']==option])
            #print(option,optionlot,optionexpiry,optiontoken)
            instrument=self.alice[trade['user']].get_instrument_by_token(exch,(optiontoken))
            #print(instrument)
            if type(instrument)==dict:
                #instrument=self.testalice.get_instrument_by_symbol(exch, trade['option'])
                instrument = Instrument(exchange=exch, token=int(optiontoken), symbol=symbol, name=str(option), expiry='', lot_size=int(optionlot))
            print(self.alice[trade['user']].get_scrip_info(instrument))

            #print(self.prices)
            if option in list(self.prices.keys()):
                pricesss=float(self.prices[option])
            elif option in list(self.sprices.keys()):
                pricesss=float(self.sprices[option])
            else:
                pricesss=float(self.prices[option])
            if mainoption in list( self.prices.keys()):
                mprice=self.prices[mainoption]
            elif mainoption in list( self.sprices.keys()):
                mprice=self.sprices[mainoption]
            else:
                mprice=float(self.prices[mainoption])

            
            print('equity price: {}'.format(str(pricesss)))
            print(instrument)
            accountbalance=0
            accountbalance=float(self.alice[trade['user']].get_balance()[0]['net'])
            lot=0
            if not trade['live']:
                accountbalance=100000
            if trade['FixedLot'] == 'Fixed':
                lot= int(int(trade['lot'])/float(pricesss))
            elif trade['FixedLot'] == 'QTY':
                lot=int(trade['lot'])
            else:
                lot=int(((float(trade['lot'])/100)*accountbalance)/float(pricesss))
            if lot==0:
                lot=1
            pos={'user':str(trade['user']),'botname':trade['botname'],'time':int(datetime.datetime.now().timestamp()),'symbol':symbol,'entry_price':float(self.prices[mainoption])
            ,'side':side,'status':"open",'pnl':0,'lot':int(lot),'initial_lot':int(lot),
            'optionentry':float(pricesss),'optionexit':float(pricesss),'optionlot':int(optionlot),'optionexpiry':str(optionexpiry),
            'optionname':str(trade['option']), 'pnlhalf':0,"decision":"intrade",'BSmode':True,'entrycond':1,'exitcond':-1,'entry_id':int(datetime.datetime.now().timestamp()),'live':trade['live'],
            'exch':exch,'current_price':float(mprice),'botcode':trade['botcode'],'optiontoken':int(optiontoken),'trail_stoploss':0,'exittime':int(datetime.datetime.now().timestamp())}
            self.opositions_collection.insert_one(pos)
            self.strategy_collection.update_one({'botcode': trade['botcode']}, {'$set': {'position':'in'} })
            print('i am mini ##############################')
            if trade['live']:
                print('i start firing##################')
                trans=TransactionType.Buy if side == 'BUY' else TransactionType.Sell

                z=self.broker_collection.find_one({'user':trade['user']})
                if z['selectedbroker']=='shoonya':
                    ret = self.shoonya[trade['user']].place_order(buy_or_sell='B', product_type='M',
                        exchange=exch, tradingsymbol=option, 
                        quantity=int(optionlot)*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                        retention='DAY', remarks='my_order_001')
                elif z['selectedbroker']=='aliceblue':
                    instrument=self.alice[trade['user']].get_instrument_by_token(exch, optiontoken)
                    ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Buy ,
                                 instrument = instrument,
                                 quantity = int(optionlot)*int(trade['lot']),
                                 order_type = OrderType.Market,
                                 product_type =ProductType.Delivery,
                                 price = 0.0,
                                 trigger_price = None,
                                 stop_loss = None,
                                 square_off = None,
                                 trailing_sl = None,
                                 is_amo = False,
                                 order_tag='order1')
                elif z['selectedbroker']=='fyers':
                    print('fyers')
                    # Determine order type based on trade
                    order_type = 2  # Default to Market Order
                    exch_map = {'MCX': 'MCX', 'MFO': 'MCX', 'NFO': 'NSE', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSE'}
                    Exch = exch_map.get(exch, 'NSE')  # Defaulting to NSE if not found
                    # Determine product type based on position type
                    product_type = 'MARGIN'

                    instrument=self.testalice.get_instrument_by_token(exch, optiontoken).name
                    if Exch =='NSE':
                        instrument=self.Fyers_NSE[(self.Fyers_NSE['exchangeName']==Exch)&(self.Fyers_NSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                    elif Exch =='BSE':
                        instrument=self.Fyers_BSE[(self.Fyers_BSE['exchangeName']==Exch)&(self.Fyers_BSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                    elif Exch =='MCX':
                        instrument=self.Fyers_MCX[(self.Fyers_MCX['exchangeName']==Exch)&(self.Fyers_MCX['exToken']==optiontoken)]['exSymName'].iloc[-1]
                    
                    # Prepare order data
                    data = {
                        "symbol": f"{Exch}:{instrument}",
                        "qty": int(optionlot) * int(   trade['lot']),
                        "type": order_type,
                        "side": 1 ,
                        "productType": product_type,
                        "limitPrice": 0.0,
                        "stopPrice": 0.0,
                        "validity": "DAY",
                        "disclosedQty": 0,
                        "offlineOrder": False,
                        "orderTag": "tag1",
                        "stopLoss": 0.0,
                        "takeProfit": 0.0
                    }
                    ret=self.fyers[trade['user']].place_order(
                        data=data  
                    )


                elif z['selectedbroker']=='angelone':
                    instrument=self.angelone_scripts[(self.angelone_scripts['exch_seg']==exch)&(self.angelone_scripts['token']==str(optiontoken))].iloc[-1]
                    orderparams = {
                        "variety": "NORMAL",
                        "tradingsymbol": instrument['symbol'],
                        "symboltoken": instrument['token'],
                        "transactiontype": "BUY" ,
                        "exchange": exch,
                        "ordertype": "MARKET",
                        "producttype": "CARRYFORWARD",
                        "duration": "DAY",
                        "price": "0",
                        "squareoff": "0",
                        "stoploss": "0",
                        "quantity": int(optionlot) * int(   trade['lot'])
                        }
                    ret = self.angelone[trade['user']].placeOrder(orderparams)
                elif z['selectedbroker']=='dhan':
                    try:
                        #exch=trad['exch']
                        if exch=='NFO':
                            exch1='NSE_FNO'
                        elif exch=='NSE':
                            exch1='NSE_EQ'
                        elif exch=='BFO':
                            exch1='BSE_FNO'
                        elif   exch=='BSE':
                            exch1='BSE_EQ'
                        elif exch=='MFO' or  exch=='MCX':
                            exch1='MCX_COMM'
                        
                        ret=self.dhan[trade['user']].place_order(security_id=str(optiontoken),            # HDFC Bank
                            exchange_segment=exch1,
                            transaction_type= "BUY" , 
                            quantity=int(optionlot) * int(trade['lot']),
                            order_type="MARKET",
                            product_type="MARGIN",
                            price=0, trigger_price=0, disclosed_quantity=0,
                    after_market_order=False, validity='DAY', amo_time='OPEN',
                    bo_profit_value=None, bo_stop_loss_Value=None, tag=None )
                        print(ret)
                    except Exception as e:
                        print(f"[ERROR] Order failed but returning True anyway: {e}")

                    ret = True
                    print(ret)
                elif z['selectedbroker']=='zerodha':
                    tradingsymbol=self.kiteSymboldf[(self.kiteSymboldf['exchange']==exch)&(self.kiteSymboldf['exchange_token']==optiontoken)]['tradingsymbol'].iloc[-1]
                    ret=self.zerodha[trade['user']].place_order(tradingsymbol=tradingsymbol,
                                        exchange=exch,
                                        transaction_type="BUY",
                                        quantity=int(optionlot) * int(trade['lot']),
                                        variety="regular",
                                        order_type="MARKET",
                                        product="NRML",
                                        validity="DAY")
                    print('tried fired ########################')
                elif z['selectedbroker']=='mofs':
                            #exch=trad['exch']
                            exch_map = {'NFO': 'NSEFO', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSEFO', 'MCX': 'MCX'}
                            z1 = self.db['apis'].find_one({'broker':z['selectedbroker'],'user':trade['user']})
                            
                            Orderinfo = {
                             "clientcode":z1['client_id'],      
                             "exchange":exch_map[exch],
                             "symboltoken":optiontoken,
                             "buyorsell":"BUY" ,
                             "ordertype":"MARKET",
                             "producttype":"NORMAL",
                             "orderduration":"DAY",
                             "price":0,
                             "triggerprice":0,
                             "quantityinlot": int(trade['lot']),
                             "disclosedquantity":0,
                             "amoorder":"N",
                             "algoid":"",
                             "tag":" "
                            }
                            ret=(self.mofs[trade['user']].PlaceOrder(Orderinfo))
                elif z['selectedbroker']=='smc':
                        #exch=trad['exch']
                        exch_map = {'NFO': 'NSEFO', 'NSE': 'NSECM', 'BSE': 'BSECM', 'BFO': 'BSEFO', 'MCX': 'MCXFO'}
                        ret=self.smc[trade['user']].place_order( exchangeSegment=exch_map[exch],
                        exchangeInstrumentID=int(optiontoken),
                        productType='NRML',
                        orderType='MARKET',
                        orderSide="BUY" ,
                        timeInForce='DAY',
                        disclosedQuantity=0,
                        orderQuantity=int(optionlot) * int(trade['lot']),
                        limitPrice=0,
                        stopPrice=0,
                        apiOrderSource="WEBAPI",
                        orderUniqueIdentifier="123abc")
                elif z['selectedbroker']=='mstock':
                        #exch=trad['exch']
                        exch_map = {'MCX': 'MCX', 'MFO': 'MCX', 'NFO': 'NSE', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSE'}
                        Exch = exch_map.get(exch, 'NSE')  # Defaulting to NSE if not found
                        if Exch =='NSE':
                            instrument=self.Fyers_NSE[(self.Fyers_NSE['exchangeName']==Exch)&(self.Fyers_NSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                        elif Exch =='BSE':
                            instrument=self.Fyers_BSE[(self.Fyers_BSE['exchangeName']==Exch)&(self.Fyers_BSE['exToken']==optiontoken)]['exSymName'].iloc[-1]
                        elif Exch =='MCX':
                            instrument=self.Fyers_MCX[(self.Fyers_MCX['exchangeName']==Exch)&(self.Fyers_MCX['exToken']==optiontoken)]['exSymName'].iloc[-1]
                        apikey=self.mstock[trade['user']]['apikey']
                        access_token=self.mstock[trade['user']]['access_token']
                        headers = {
                            'X-Mirae-Version': '1',
                            'Authorization':  f'token {apikey}:{access_token}',
                            'Content-Type': 'application/x-www-form-urlencoded',
                        }
                        data = {
                            'tradingsymbol': instrument,
                            'exchange': exch,
                            'transaction_type': 'BUY',
                            'order_type': 'MARKET',
                            'quantity': int(optionlot) * int(trade['lot']),
                            'product': 'NRML',
                            'validity': 'DAY',
                            'price': '0',
                            'variety':'regular'
                        }

                        response = requests.post('https://api.mstock.trade/openapi/typea/orders/regular', headers=headers, data=data)
                        ret=(response.json())
                print(ret)
            
            
        except Exception as e:
            #print(self.prices)
            print(f"Error in EOBUY: {e}")
    def EFBUY(self,trade,symbol):
        try:

            #MainEquitySelect
            option,optionlot,optiontoken=self.MainEquitySelect( symbol)
            #option,optionlot,optionexpiry,optiontoken
            mainoption=option
            self.add_symbol_to_websocket(str(option))
            print(option,optionlot,optiontoken)
            side='BUY'
            if trade['strategy']!='EQSSALGO':
                if symbol in self.topbottombuylist:
                    side='BUY'
                    #option,optionlot,optiontoken=self.MainEquitySelect(symbol)
                if symbol in self.topbottomselllist:
                    side='SELL'
                    #option,optionlot,optiontoken=self.MainEquitySelect(symbol)
            else:
                side='BUY'
            option,optionlot,optionexpiry,optiontoken=self.MainFutureSelect(mainoption,'Current Month')
            if datetime.datetime.now().date()>(optionexpiry-datetime.timedelta(days=int(trade['DaysHead']))):
                option,optionlot,optionexpiry,optiontoken=self.MainFutureSelect(mainoption,'Next Month')
            #option,optionlot,optionexpiry,optiontoken=self.MainOptionSelect( trade['symbol'],OTYPE, trade['strike'],trade['Expiry'])
            print(option,optionlot,optionexpiry,optiontoken)
            self.add_symbol_to_websocket(str(option))
            #print(self.prices)
            trade['option']=str(option)

            exch='NFO'
            #if trade['symbol']=='CRUDEOIL':
            #    exch='MCX'
            #instrument=self.testalice.get_instrument_by_symbol(exch, trade['option'])
            #if type(instrument)==dict:
            #print(self.NfoAB[self.NfoAB['Trading Symbol']==option])
            
            instrument=self.alice[trade['user']].get_instrument_by_token(exch,(optiontoken))
            #print(instrument)
            if type(instrument)==dict:
                #instrument=self.testalice.get_instrument_by_symbol(exch, trade['option'])
                instrument = Instrument(exchange=exch, token=int(optiontoken), symbol=symbol, name=str(option), expiry='', lot_size=int(optionlot))
            print(self.alice[trade['user']].get_scrip_info(instrument))
            #
            #option=option.replace('-EQ','')
            '''if type(instrument)==dict:
                
                self.add_symbol_to_websocket(str(option))
                ftok=exch+'|'+str(int(optiontoken))
                self.add_to_websocket(ftok)
                instrument = Instrument(exchange=exch, token=int(optiontoken), symbol=symbol, name=str(option), expiry='', lot_size=int(optionlot))
            '''
            print(self.prices)
            if option in list(self.prices.keys()):
                pricesss=float(self.prices[option])
            elif option in list(self.sprices.keys()):
                pricesss=float(self.sprices[option])
            else:
                pricesss=float(self.prices[option])
            if mainoption in list( self.prices.keys()):
                mprice=self.prices[mainoption]
            elif mainoption in list( self.sprices.keys()):
                mprice=self.sprices[mainoption]
            else:
                mprice=float(self.prices[mainoption])
            print('equity price: {}'.format(str(pricesss)))
            print(instrument)
            accountbalance=0
            accountbalance=float(self.alice[trade['user']].get_balance()[0]['net'])
            lot=1
            if not trade['live']:
                accountbalance=100000
            if trade['FixedLot'] == 'Fixed':
                lot= int(int(trade['lot'])/float(pricesss))
            elif trade['FixedLot'] == 'QTY':
                lot=int(trade['lot'])
            else:
                lot=int(((float(trade['lot'])/100)*accountbalance)/float(pricesss))
            if lot==0:
                lot=1
            print('i am mini ##############################')
            if trade['live']:
                print('i start firing##################')
                trans=TransactionType.Buy if side == 'BUY' else TransactionType.Sell
                ret=self.alice[trade['user']].place_order(transaction_type =trans ,
                                 instrument = instrument,
                                 quantity = int(lot)*int(optionlot),
                                 order_type = OrderType.Market,
                                 product_type =ProductType.Delivery,
                                 price = 0.0,
                                 trigger_price = None,
                                 stop_loss = None,
                                 square_off = None,
                                 trailing_sl = None,
                                 is_amo = False,
                                 order_tag='order1')


                print('tried fired ########################')
                print(ret)
                

            pos={'user':str(trade['user']),'botname':trade['botname'],'time':int(datetime.datetime.now().timestamp()),'symbol':symbol,'entry_price':float(self.prices[option])
            ,'side':side,'status':"open",'pnl':0,'lot':int(lot),'initial_lot':int(lot),
            'optionentry':float(pricesss),'optionexit':float(pricesss),'optionlot':int(optionlot),'optionexpiry':str(optionexpiry),
            'optionname':str(trade['option']), 'pnlhalf':0,"decision":"intrade",'BSmode':True,'entrycond':1,'exitcond':-1,'entry_id':int(datetime.datetime.now().timestamp()),'live':trade['live'],
            'exch':exch,'current_price':float(mprice),'botcode':trade['botcode'],'optiontoken':int(optiontoken),'trail_stoploss':0,'exittime':int(datetime.datetime.now().timestamp())}
            print(pos)

            self.opositions_collection.insert_one(pos)
            self.strategy_collection.update_one({'botcode': trade['botcode']}, {'$set': {'position':'in'} })
        except Exception as e:
            #print(self.prices)
            print(f"Error in EFBUY: {e}")
    def OBUY(self, trade, OTYPE, Signal):
        try:
            # ---------------- OPTION SELECTION ---------------- #

            option, optionlot, optionexpiry, optiontoken = \
                self.MainOptionSelect(
                    trade['symbol'],
                    OTYPE,
                    trade['strike'],
                    trade['Expiry']
                )

            rollover_time = datetime.datetime.strptime(
                str(optionexpiry) + ' ' + str(trade['RolloverTime']),
                "%Y-%m-%d %H:%M"
            )

            if (datetime.datetime.now() +
                datetime.timedelta(days=trade['DaysHead'])) >= rollover_time:

                if 'Current Week' in trade['Expiry']:
                    trade['Expiry'] = 'Next Week'

                elif 'Current Month' in trade['Expiry']:
                    trade['Expiry'] = 'Next Month'

                option, optionlot, optionexpiry, optiontoken = \
                    self.MainOptionSelect(
                        trade['symbol'],
                        OTYPE,
                        trade['strike'],
                        trade['Expiry']
                    )

            option = str(option)
            trade['option'] = option

            print(option)

            # ---------------- EXCHANGE SELECTION ---------------- #

            exch_map = {
                'CRUDEOIL': 'MCX',
                'SENSEX': 'BFO'
            }

            exch = exch_map.get(trade['symbol'], 'NFO')

            # ---------------- WEBSOCKET MANAGEMENT ---------------- #

            self.add_symbol_to_websocket(option)

            instrument = self.testalice.get_instrument_by_symbol(
                exch,
                option
            )

            if isinstance(instrument, dict):
                ftok = exch + '|' + str(int(optiontoken))
                self.add_to_websocket(ftok)

                instrument = Instrument(
                    exchange=exch,
                    token=int(optiontoken),
                    symbol=trade['symbol'],
                    name=option,
                    expiry='',
                    lot_size=int(optionlot)
                )

            if self.websocketretry > 10:
                self.api.subscribe(self.subscribe_list)
                self.add_symbol_to_websocket(option)

                if option not in self.prices:
                    self.websocketretry = 0

            if option not in self.prices:
                self.websocketretry += 1

            # ---------------- PRICE FETCH ---------------- #

            pricesss = float(
                self.prices.get(
                    option,
                    self.sprices.get(option)
                )
            )

            print(f"option price: {pricesss}")
            print(instrument)

            # ---------------- ORDER EXECUTION ---------------- #

            if trade['live']:

                print("i start firing ##################")

                broker_info = self.broker_collection.find_one(
                    {'user': trade['user']}
                )

                broker = broker_info['selectedbroker']

                qty = int(optionlot) * int(trade['lot'])

                ret = None

                # ---------------- BROKER ROUTER ---------------- #

                if broker == 'shoonya':

                    ret = self.shoonya[trade['user']].place_order(
                        buy_or_sell='B',
                        product_type='M',
                        exchange=exch,
                        tradingsymbol=option,
                        quantity=qty,
                        discloseqty=0,
                        price_type='MKT',
                        price=0,
                        trigger_price=0,
                        retention='DAY',
                        remarks='my_order_001'
                    )

                elif broker == 'aliceblue':

                    instrument = \
                        self.alice[trade['user']] \
                        .get_instrument_by_token(exch, optiontoken)

                    ret = self.alice[trade['user']].place_order(
                        transaction_type=TransactionType.Buy,
                        instrument=instrument,
                        quantity=qty,
                        order_type=OrderType.Market,
                        product_type=ProductType.Delivery,
                        price=0.0
                    )

                elif broker == 'fyers':

                    order_type = 2
                    product_type = 'MARGIN'

                    exch_map2 = {
                        'MCX': 'MCX',
                        'NFO': 'NSE',
                        'BFO': 'BSE'
                    }

                    Exch = exch_map2.get(exch, 'NSE')

                    if Exch == 'NSE':
                        instrument = \
                            self.Fyers_NSE[
                                (self.Fyers_NSE['exchangeName'] == Exch) &
                                (self.Fyers_NSE['exToken'] == optiontoken)
                            ]['exSymName'].iloc[-1]

                    elif Exch == 'BSE':
                        instrument = \
                            self.Fyers_BSE[
                                (self.Fyers_BSE['exchangeName'] == Exch) &
                                (self.Fyers_BSE['exToken'] == optiontoken)
                            ]['exSymName'].iloc[-1]

                    else:
                        instrument = \
                            self.Fyers_MCX[
                                (self.Fyers_MCX['exchangeName'] == Exch) &
                                (self.Fyers_MCX['exToken'] == optiontoken)
                            ]['exSymName'].iloc[-1]

                    data = {
                        "symbol": f"{Exch}:{instrument}",
                        "qty": qty,
                        "type": order_type,
                        "side": 1,
                        "productType": product_type,
                        "limitPrice": 0.0,
                        "stopPrice": 0.0,
                        "validity": "DAY"
                    }

                    ret = self.fyers[trade['user']].place_order(data=data)

                elif broker == 'zerodha':

                    tradingsymbol = \
                        self.kiteSymboldf[
                            (self.kiteSymboldf['exchange'] == exch) &
                            (self.kiteSymboldf['exchange_token'] == optiontoken)
                        ]['tradingsymbol'].iloc[-1]

                    ret = self.zerodha[trade['user']].place_order(
                        tradingsymbol=tradingsymbol,
                        exchange=exch,
                        transaction_type='BUY',
                        quantity=qty,
                        variety="regular",
                        order_type="MARKET",
                        product="NRML",
                        validity="DAY"
                    )

                elif broker == 'dhan':

                    exch_map3 = {
                        'NFO': 'NSE_FNO',
                        'NSE': 'NSE_EQ',
                        'BFO': 'BSE_FNO',
                        'BSE': 'BSE_EQ',
                        'MCX': 'MCX_COMM'
                    }

                    ret = self.dhan[trade['user']].place_order(
                        security_id=str(optiontoken),
                        exchange_segment=exch_map3[exch],
                        transaction_type="BUY",
                        quantity=qty,
                        order_type="MARKET",
                        product_type="MARGIN",
                        price=0
                    )

                print("tried fired ########################")
                print(ret)

            # ---------------- POSITION STORAGE ---------------- #

            pos = {
                'user': str(trade['user']),
                'botname': trade['botname'],
                'time': int(datetime.datetime.now().timestamp()),
                'symbol': trade['symbol'],
                'entry_price': float(self.prices[trade['symbol']]),
                'side': OTYPE,
                'status': "open",
                'pnl': 0,
                'lot': trade['lot'],
                'initial_lot': trade['lot'],
                'optionentry': pricesss,
                'optionexit': pricesss,
                'optionlot': int(optionlot),
                'optionexpiry': str(optionexpiry),
                'optionname': option,
                'pnlhalf': 0,
                "decision": "intrade",
                'entrycond': Signal,
                'exitcond': self.oppocond(Signal),
                'entry_id': int(datetime.datetime.now().timestamp()),
                'live': trade['live'],
                'exch': exch,
                'current_price': float(self.prices[trade['symbol']]),
                'botcode': trade['botcode'],
                'optiontoken': int(optiontoken),
                'trail_stoploss': 0
            }

            self.opositions_collection.insert_one(pos)

            self.strategy_collection.update_one(
                {'botcode': trade['botcode']},
                {'$set': {'position': 'in'}}
            )

            print("i am goee")

        except Exception as e:
            print(f"Error in OBUY: {e}")
        
        

    def oppocond(self,Signal):
        if Signal==1:
            return -1
        else:
            return 1
    def get_last_500_rows(self, symbol,limit):
        # Assuming you have a connection to the SQLite database
        db_file = "historical.db"
        conn = sqlite3.connect(db_file)

        try:
            # Create a cursor object to execute SQL queries
            cursor = conn.cursor()

            # Retrieve the last 500 rows for the specified symbol
            #cursor.execute(f"SELECT * FROM {symbol} WHERE symbol=? ORDER BY time DESC LIMIT 500", (symbol,))
            cursor.execute(f"SELECT * FROM {symbol} WHERE symbol=? ORDER BY date DESC LIMIT {limit}", (symbol,))
            rows = cursor.fetchall()
            # Create a DataFrame from the retrieved rows
            columns = ["time", "open", "high", "low", "close", "volume", "time_column", "symbol","sqlite_timestamp"]
            df_last_500_rows = pd.DataFrame(rows[::-1], columns=columns)

            return df_last_500_rows

        finally:
            # Always close the connection in a 'finally' block to ensure it gets closed even if an exception occurs
            conn.close()



    def _ABcontracts(self):
        Nse=pd.read_csv('https://v2api.aliceblueonline.com/restpy/static/contract_master/NSE.csv')
        Cds=pd.read_csv('https://v2api.aliceblueonline.com/restpy/static/contract_master/CDS.csv')
        Mcx=pd.read_csv('https://v2api.aliceblueonline.com/restpy/static/contract_master/MCX.csv')
        Nfo=pd.read_csv('https://v2api.aliceblueonline.com/restpy/static/contract_master/NFO.csv')

        return Nse,Cds,Mcx,Nfo

    def _get_exchange_map(self, broker):
        """Get exchange mapping for different brokers"""
        exchange_maps = {
            'fyers': {'MCX': 'MCX', 'MFO': 'MCX', 'NFO': 'NSE', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSE'},
            'mofs': {'NFO': 'NSEFO', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSEFO', 'MCX': 'MCX'},
            'smc': {'NFO': 'NSEFO', 'NSE': 'NSECM', 'BSE': 'BSECM', 'BFO': 'BSEFO', 'MCX': 'MCXFO'},
            'mstock': {'MCX': 'MCX', 'MFO': 'MCX', 'NFO': 'NSE', 'NSE': 'NSE', 'BSE': 'BSE', 'BFO': 'BSE'}
        }
        return exchange_maps.get(broker, {})

    def _get_dhan_exchange_segment(self, exch):
        """Get Dhan exchange segment mapping"""
        exchange_segments = {
            'NFO': 'NSE_FNO', 'NSE': 'NSE_EQ', 'BFO': 'BSE_FNO',
            'BSE': 'BSE_EQ', 'MFO': 'MCX_COMM', 'MCX': 'MCX_COMM'
        }
        return exchange_segments.get(exch, 'NSE_FNO')

    def _get_instrument_name(self, broker, exch, optiontoken):
        """Get instrument name for Fyers/Mstock brokers"""
        Exch = self._get_exchange_map(broker).get(exch, 'NSE')
        instrument_dfs = {
            'NSE': self.Fyers_NSE,
            'BSE': self.Fyers_BSE,
            'MCX': self.Fyers_MCX
        }
        df = instrument_dfs.get(Exch)
        if df is not None:
            result = df[(df['exchangeName'] == Exch) & (df['exToken'] == optiontoken)]
            if len(result) > 0:
                return result['exSymName'].iloc[-1], Exch
        return None, Exch

    def _place_broker_order(self, trade, config, broker, transaction_type, product_type, quantity, side_override=None):
        """Centralized order placement logic for all brokers"""
        z = self.broker_collection.find_one({'user': trade['user']})
        selected_broker = z['selectedbroker'] if z else broker
        
        optiontoken = trade['optiontoken']
        exch = trade['exch']
        optionlot = int(trade['optionlot'])
        total_quantity = optionlot * quantity
        
        ret = None
        
        if selected_broker == 'shoonya':
            trans1 = 'S' if transaction_type == 'SELL' else 'B'
            pos1 = 'M' if config.get('positiontype') in ['Future', 'Option'] else 'C'
            ret = self.shoonya[trade['user']].place_order(
                buy_or_sell=trans1, product_type=pos1, exchange=exch,
                tradingsymbol=trade['optionname'], quantity=total_quantity,
                discloseqty=0, price_type='MKT', price=0, trigger_price=0,
                retention='DAY', remarks='my_order_001'
            )
        
        elif selected_broker == 'aliceblue':
            instrument = self.alice[trade['user']].get_instrument_by_token(exch, optiontoken)
            if type(instrument) == dict:
                instrument = Instrument(
                    exchange=exch, token=int(self.tok_symbols[trade['optionname']][4:]),
                    symbol=trade['symbol'], name=trade['optionname'],
                    expiry='', lot_size=trade['optionlot']
                )
            trans = TransactionType.Sell if transaction_type == 'SELL' else TransactionType.Buy
            pos = ProductType.Intraday if config.get('positiontype') == 'Equity' else ProductType.Delivery
            ret = self.alice[trade['user']].place_order(
                transaction_type=trans, instrument=instrument, quantity=total_quantity,
                order_type=OrderType.Market, product_type=pos, price=0.0,
                trigger_price=None, stop_loss=None, square_off=None,
                trailing_sl=None, is_amo=False, order_tag='order1'
            )
        
        elif selected_broker == 'fyers':
            instrument_name, Exch = self._get_instrument_name('fyers', exch, optiontoken)
            product_type_fyers = 'INTRADAY' if config.get('positiontype') == 'Equity' else 'MARGIN'
            side = -1 if (side_override is None and transaction_type == 'SELL') else (1 if transaction_type == 'BUY' else -1)
            if side_override is not None:
                side = side_override
            
            data = {
                "symbol": f"{Exch}:{instrument_name}", "qty": total_quantity, "type": 2,
                "side": side, "productType": product_type_fyers, "limitPrice": 0.0,
                "stopPrice": 0.0, "validity": "DAY", "disclosedQty": 0,
                "offlineOrder": False, "orderTag": "tag1", "stopLoss": 0.0, "takeProfit": 0.0
            }
            ret = self.fyers[trade['user']].place_order(data=data)
        
        elif selected_broker == 'angelone':
            instrument = self.angelone_scripts[
                (self.angelone_scripts['exch_seg'] == exch) & 
                (self.angelone_scripts['token'] == str(optiontoken))
            ].iloc[-1]
            product_type_angel = 'INTRADAY' if config.get('positiontype') == 'Equity' else 'CARRYFORWARD'
            orderparams = {
                "variety": "NORMAL", "tradingsymbol": instrument['symbol'],
                "symboltoken": instrument['token'],
                "transactiontype": transaction_type, "exchange": exch,
                "ordertype": "MARKET", "producttype": product_type_angel,
                "duration": "DAY", "price": "0", "squareoff": "0",
                "stoploss": "0", "quantity": total_quantity
            }
            ret = self.angelone[trade['user']].placeOrder(orderparams)
        
        elif selected_broker == 'dhan':
            try:
                exch1 = self._get_dhan_exchange_segment(exch)
                ret = self.dhan[trade['user']].place_order(
                    security_id=str(optiontoken), exchange_segment=exch1,
                    transaction_type=transaction_type, quantity=total_quantity,
                    order_type="MARKET", product_type="MARGIN", price=0,
                    trigger_price=0, disclosed_quantity=0, after_market_order=False,
                    validity='DAY', amo_time='OPEN', bo_profit_value=None,
                    bo_stop_loss_Value=None, tag=None
                )
                print(ret)
            except Exception as e:
                print(f"[ERROR] Order failed but returning True anyway: {e}")
            ret = True
        
        elif selected_broker == 'zerodha':
            tradingsymbol = self.kiteSymboldf[
                (self.kiteSymboldf['exchange'] == exch) & 
                (self.kiteSymboldf['exchange_token'] == optiontoken)
            ]['tradingsymbol'].iloc[-1]
            ret = self.zerodha[trade['user']].place_order(
                tradingsymbol=tradingsymbol, exchange=exch,
                transaction_type=transaction_type, quantity=total_quantity,
                variety="regular", order_type="MARKET", product="NRML", validity="DAY"
            )
            print(ret)
        
        elif selected_broker == 'mofs':
            exch_map = self._get_exchange_map('mofs')
            z1 = self.db['apis'].find_one({'broker': selected_broker, 'user': trade['user']})
            Orderinfo = {
                "clientcode": z1['client_id'], "exchange": exch_map.get(exch, 'NSE'),
                "symboltoken": optiontoken, "buyorsell": transaction_type,
                "ordertype": "MARKET", "producttype": "NORMAL",
                "orderduration": "DAY", "price": 0, "triggerprice": 0,
                "quantityinlot": quantity, "disclosedquantity": 0,
                "amoorder": "N", "algoid": "", "tag": " "
            }
            ret = self.mofs[trade['user']].PlaceOrder(Orderinfo)
        
        elif selected_broker == 'smc':
            exch_map = self._get_exchange_map('smc')
            ret = self.smc[trade['user']].place_order(
                exchangeSegment=exch_map.get(exch, 'NSEFO'),
                exchangeInstrumentID=int(optiontoken), productType='NRML',
                orderType='MARKET', orderSide=transaction_type,
                timeInForce='DAY', disclosedQuantity=0,
                orderQuantity=total_quantity, limitPrice=0, stopPrice=0,
                apiOrderSource="WEBAPI", orderUniqueIdentifier="123abc"
            )
        
        elif selected_broker == 'mstock':
            instrument_name, Exch = self._get_instrument_name('mstock', exch, optiontoken)
            apikey = self.mstock[trade['user']]['apikey']
            access_token = self.mstock[trade['user']]['access_token']
            headers = {
                'X-Mirae-Version': '1',
                'Authorization': f'token {apikey}:{access_token}',
                'Content-Type': 'application/x-www-form-urlencoded',
            }
            data = {
                'tradingsymbol': instrument_name, 'exchange': exch,
                'transaction_type': transaction_type, 'order_type': 'MARKET',
                'quantity': total_quantity, 'product': 'NRML',
                'validity': 'DAY', 'price': '0', 'variety': 'regular'
            }
            response = requests.post(
                'https://api.mstock.trade/openapi/typea/orders/regular',
                headers=headers, data=data
            )
            ret = response.json()
        
        print(ret)
        return ret

    def _execute_order_with_slicing(self, trade, config, transaction_type, side_override=None):
        """Execute order with optional quantity slicing"""
        lot = int(trade['lot'])
        slicing_qty = config.get('slicing', lot)
        
        if lot > 20 and slicing_qty > 0:
            totalquant = [slicing_qty] * int(lot / slicing_qty)
            if (lot % slicing_qty) > 0:
                totalquant.append(lot % slicing_qty)
            
            for quant in totalquant:
                self._place_broker_order(trade, config, None, transaction_type, 
                                        config.get('positiontype', ''), quant, side_override)
        else:
            self._place_broker_order(trade, config, None, transaction_type, 
                                    config.get('positiontype', ''), lot, side_override)

    # ============== Original Function Names (Required) ==============

    def mainebuyexit(self, trade, config):
        """Exit buy position - determines transaction type based on trade side and position type"""
        optiontoken = trade['optiontoken']
        z = self.broker_collection.find_one({'user': trade['user']})
        
        # AliceBlue instrument setup (if needed)
        if z and z['selectedbroker'] == 'aliceblue':
            instrument = self.testalice.get_instrument_by_token(trade['exch'], trade['optiontoken'])
            if type(instrument) == dict:
                instrument = Instrument(
                    exchange=trade['exch'], token=int(self.tok_symbols[trade['optionname']][4:]),
                    symbol=trade['symbol'], name=trade['optionname'],
                    expiry='', lot_size=trade['optionlot']
                )
        
        # Determine transaction type based on position type
        if config.get('positiontype') in ['Future', 'Equity']:
            transaction_type = 'SELL' if trade['side'] == 'BUY' else 'BUY'
        else:
            transaction_type = 'SELL'
        
        self._execute_order_with_slicing(trade, config, transaction_type)

    def mainsplitbuyexit(self, trade, config):
        """Split exit for buy positions - always SELL"""
        optiontoken = trade['optiontoken']
        z = self.broker_collection.find_one({'user': trade['user']})
        
        # AliceBlue instrument setup (if needed)
        if z and z['selectedbroker'] == 'aliceblue':
            instrument = self.testalice.get_instrument_by_token(trade['exch'], trade['optiontoken'])
            if type(instrument) == dict:
                instrument = Instrument(
                    exchange=trade['exch'], token=int(self.tok_symbols[trade['optionname']][4:]),
                    symbol=trade['symbol'], name=trade['optionname'],
                    expiry='', lot_size=trade['optionlot']
                )
        
        self._execute_order_with_slicing(trade, config, 'SELL')

    def mainsplitsellexit(self, trade, config):
        """Split exit for sell positions - always BUY"""
        optiontoken = trade['optiontoken']
        z = self.broker_collection.find_one({'user': trade['user']})
        
        # AliceBlue instrument setup (if needed)
        if z and z['selectedbroker'] == 'aliceblue':
            instrument = self.testalice.get_instrument_by_token(trade['exch'], trade['optiontoken'])
            if type(instrument) == dict:
                instrument = Instrument(
                    exchange=trade['exch'], token=int(self.tok_symbols[trade['optionname']][4:]),
                    symbol=trade['symbol'], name=trade['optionname'],
                    expiry='', lot_size=trade['optionlot']
                )
        
        self._execute_order_with_slicing(trade, config, 'BUY')

    def mainbuyexit(self, trade, config):
        """Buy exit with slicing - always SELL"""
        optiontoken = trade['optiontoken']
        z = self.broker_collection.find_one({'user': trade['user']})
        
        # AliceBlue instrument setup (if needed)
        if z and z['selectedbroker'] == 'aliceblue':
            instrument = self.testalice.get_instrument_by_token(trade['exch'], trade['optiontoken'])
            if type(instrument) == dict:
                instrument = Instrument(
                    exchange=trade['exch'], token=int(self.tok_symbols[trade['optionname']][4:]),
                    symbol=trade['symbol'], name=trade['optionname'],
                    expiry='', lot_size=trade['optionlot']
                )
        
        self._execute_order_with_slicing(trade, config, 'SELL')

    def mainsellexit(self, trade, config):
        """Sell exit with slicing - always BUY"""
        optiontoken = trade['optiontoken']
        z = self.broker_collection.find_one({'user': trade['user']})
        
        # AliceBlue instrument setup (if needed)
        if z and z['selectedbroker'] == 'aliceblue':
            instrument = self.testalice.get_instrument_by_token(trade['exch'], trade['optiontoken'])
            if type(instrument) == dict:
                instrument = Instrument(
                    exchange=trade['exch'], token=int(self.tok_symbols[trade['optionname']][4:]),
                    symbol=trade['symbol'], name=trade['optionname'],
                    expiry='', lot_size=trade['optionlot']
                )
        
        self._execute_order_with_slicing(trade, config, 'BUY')

    def _isholiday(self):
        if datetime.date.today().strftime('%A') not in ['Saturday', 'Sunday']:
            return True
        return False

    def _add_log(self, msg: str):
        logger.info("%s", msg)
        self.logs.append({"log": msg, "displayed": False})

    def optionchain(self, exch, option, strike, count=10):
        ret = self.api.get_option_chain(exchange=exch, tradingsymbol=option,
                                        strikeprice=strike, count=count)
        # print(ret)
        return ret

    def inmkttime(self, symbol):
        if symbol in self.Nselist:
            return self.Markettime['NSE']['start'], self.Markettime['NSE']['end']
        elif symbol in self.Nfolist:
            return self.Markettime['NFO']['start'], self.Markettime['NFO']['end']
        elif symbol in self.Cdslist:
            return self.Markettime['CDS']['start'], self.Markettime['CDS']['end']
        elif symbol in self.Mcxlist:
            return self.Markettime['MCX']['start'], self.Markettime['MCX']['end']

    def add_to_websocket(self, token):
        """Subscribe a Upstox UToken (e.g. 'NSE_INDEX|Nifty Bank') to the streamer."""
        if isinstance(token, str):
            if token not in self.subscribe_list:
                self.subscribe_list.append(token)
            self.api.subscribe([token])
        elif isinstance(token, list):
            new = [t for t in token if t not in self.subscribe_list]
            self.subscribe_list.extend(new)
            if new:
                self.api.subscribe(new)
        else:
            pass

    def add_to_swebsocket(self, token):
        """Queue an instrument for secondary watchlist (Upstox has a unified streamer)."""
        if isinstance(token, str):
            if token not in self.subscribe_slist:
                self.subscribe_slist.append(token)
            self.updatelist = True
            # Also subscribe via the main streamer so prices are received
            self.api.subscribe([token])
        elif isinstance(token, list):
            new = [t for t in token if t not in self.subscribe_slist]
            self.subscribe_slist.extend(new)
            self.updatelist = True
            if new:
                self.api.subscribe(new)
        else:
            pass

    def hist(self, symbol, tf="1", initial=True):
        """Load/update 1-min OHLCV into self.dataframes[symbol].

        initial=True  — cold start: fetch last 10 calendar days (≥7 trading
                         days) + today's intraday, replace the stored DataFrame.
        initial=False — live update: fetch yesterday + today and merge
                         (deduplicate) into the existing DataFrame.

        The stored DataFrame is always:
          • Sorted oldest → newest
          • Deduplicated on 'time'
          • Trimmed to ≤ 10 calendar days to bound memory
          • Columns: date, open, high, low, close, volume, time,
                     sqlite_timestamp, symbol  (9 columns)
        """
        # ── throttle: don't re-fetch within 2 minutes ──────────────────────
        if symbol not in self.lastupdates:
            self.lastupdates[symbol] = (
                datetime.datetime.now() - datetime.timedelta(minutes=5)
            ).strftime('%d-%m-%Y %H:%M:%S')

        last_dt = pd.to_datetime(self.lastupdates[symbol], format='%d-%m-%Y %H:%M:%S')
        if pd.to_datetime(datetime.datetime.now()) <= last_dt + pd.to_timedelta(2, unit='minute'):
            return  # too soon — skip

        # ── compute fetch window ────────────────────────────────────────────
        today = datetime.datetime.today()
        if initial:
            # 10 calendar days back → guarantees ≥ 7 trading days
            start_dt = (today - datetime.timedelta(days=10)).replace(
                hour=9, minute=15, second=0, microsecond=0)
        else:
            # incremental: yesterday morning → picks up overnight + today
            start_dt = (today - datetime.timedelta(days=2)).replace(
                hour=9, minute=15, second=0, microsecond=0)

        # end = tomorrow midnight so to_date includes today
        end_dt = (today + datetime.timedelta(days=1)).replace(
            hour=23, minute=59, second=59, microsecond=0)

        # ── resolve Upstox UToken ───────────────────────────────────────────
        utok = self.upstoxtok_symbols.get(symbol, '')
        if not utok:
            utok = self.tok_symbols.get(symbol, '')
        parts = utok.split('|', 1)
        u_exchange = parts[0] if len(parts) == 2 else ''
        u_token    = parts[1] if len(parts) == 2 else utok

        if not u_exchange or not u_token:
            return   # no token mapping — skip silently

        # ── fetch (historical + intraday combined inside the wrapper) ───────
        try:
            ret = self.api.get_time_price_series(
                exchange=u_exchange,
                token=u_token,
                starttime=start_dt.timestamp(),
                endtime=end_dt.timestamp(),
                interval=tf
            )
        except Exception as e:
            print(f'[hist] fetch error for {symbol}: {e}')
            return

        if not ret:
            return

        # ── build DataFrame ─────────────────────────────────────────────────
        # ret is sorted newest-first; reverse to oldest-first for storage
        df = pd.DataFrame(ret[::-1])   # oldest → newest

        df['open']   = df['into'].astype(float)
        df['high']   = df['inth'].astype(float)
        df['low']    = df['intl'].astype(float)
        df['close']  = df['intc'].astype(float)
        df['volume'] = df['intv'].astype(int)
        df['date']   = pd.to_datetime(df['time'], format='%d-%m-%Y %H:%M:%S')
        df['sqlite_timestamp'] = df['date'].dt.strftime('%Y-%m-%d %H:%M:%S')
        df['symbol'] = symbol

        df1m = df[['date', 'open', 'high', 'low', 'close', 'volume',
                   'time', 'sqlite_timestamp', 'symbol']].copy()

        # ── merge / replace ─────────────────────────────────────────────────
        if initial or symbol not in self.dataframes or not isinstance(self.dataframes.get(symbol), pd.DataFrame) or self.dataframes[symbol].empty:
            combined = df1m
        else:
            combined = (
                pd.concat([self.dataframes[symbol], df1m])
                .drop_duplicates(subset='time')
                .sort_values(by='date', ascending=True)
            )

        # ── trim to last 10 calendar days ───────────────────────────────────
        cutoff = pd.Timestamp(today.date() - datetime.timedelta(days=10))
        combined = combined[combined['date'] >= cutoff]

        combined = combined.reset_index(drop=True)
        self.dataframes[symbol] = combined

        # update last-fetch timestamp
        if not combined.empty:
            self.lastupdates[symbol] = combined['time'].iloc[-1]

        return self.lastupdates

    def equityhist(self, symbol, tf="1", initial=True):
        # Calculate time frame
        try:
            if self.topbottomlist:
                if str(self.lastupdate) == '0' or initial:
                    lastBusDay = datetime.datetime.today() - datetime.timedelta(days=45)
                    lastBusDay = lastBusDay.replace(hour=9, minute=15, second=0, microsecond=0)
                    nextday = lastBusDay.replace(hour=15, minute=30, second=0, microsecond=0) + datetime.timedelta(days=50)
                else:
                    lastBusDay = datetime.datetime.now() - datetime.timedelta(hours=1)
                    lastBusDay = lastBusDay.replace(hour=9, minute=15, second=0, microsecond=0)
                    nextday = lastBusDay.replace(hour=15, minute=30, second=0, microsecond=0) + datetime.timedelta(hours=5)

                # Fetch historical data from the API
                utok = self.upstoxtok_symbols.get(symbol, '')
                if not utok:
                    ftok = self.tok_symbols.get(symbol, '')
                    utok = ftok
                parts = utok.split('|', 1)
                u_exchange = parts[0] if len(parts) == 2 else ''
                u_token    = parts[1] if len(parts) == 2 else utok
                ret = self.api.get_time_price_series(
                    exchange=u_exchange,
                    token=u_token,
                    starttime=lastBusDay.timestamp(),
                    endtime=nextday.timestamp(),
                    interval=tf
                )
                # Process data into DataFrame
                df = pd.DataFrame(ret)
                if not df.empty:
                    #df = df.iloc[::-1].reset_index()
                    df['date'] = df['time']#pd.to_datetime(df['time'])
                    df['open'] = df['into'].astype(float)
                    df['high'] = df['inth'].astype(float)
                    df['close'] = df['intc'].astype(float)
                    df['low'] = df['intl'].astype(float)
                    df['volume'] = df['intv'].astype(int)
                    df1m = df[['date', 'open', 'high', 'low', 'close', 'volume', 'time']]
                    
                    
                    # Database handling
                    df1m['date']=pd.to_datetime(df1m['time'],format='%d-%m-%Y %H:%M:%S')
                    df1m['sqlite_timestamp'] = df1m['date'].apply(lambda x: x.strftime('%Y-%m-%d %H:%M:%S'))
                    df1m= df1m.iloc[::-1]
                    #print(df1m['time'].iloc[-1])
                    self.lastupdate = df1m['time'].iloc[-1]
                    df1m['symbol'] = symbol
                    

                    #print(df1m.tail(5))
                    if initial:
                        df1m=df1m.reset_index(drop=True)
                        self.dataframes[symbol]=df1m
                    else:
                        tdf=self.dataframes[symbol].copy()
                        self.dataframes[symbol] = pd.concat([df1m, tdf]).drop_duplicates(subset='time').sort_values(by='date', ascending=True).reset_index(drop=True)


                    return self.lastupdate
            else:
                time.sleep(1)
                return 0
            
        except:
            return 0
            pass



    def hist1(self, symbol, tf="1", initial=True):
        if str(self.lastupdate) == '0' or initial:
            lastBusDay = datetime.datetime.today() - datetime.timedelta(days=45)
            lastBusDay = lastBusDay.replace(hour=9, minute=15, second=0, microsecond=0)
            nextday = lastBusDay.replace(hour=15, minute=30, second=0, microsecond=0) + datetime.timedelta(days=50)
        else:
            lastBusDay = datetime.datetime.now() - datetime.timedelta(hours=1)
            lastBusDay = lastBusDay.replace(hour=9, minute=15, second=0, microsecond=0)
            nextday = lastBusDay.replace(hour=15, minute=30, second=0, microsecond=0) + datetime.timedelta(hours=5)

        utok = self.upstoxtok_symbols.get(symbol, '')
        if not utok:
            ftok = self.tok_symbols.get(symbol, '')
            utok = ftok
        parts = utok.split('|', 1)
        u_exchange = parts[0] if len(parts) == 2 else ''
        u_token    = parts[1] if len(parts) == 2 else utok
        ret = self.api.get_time_price_series(
            exchange=u_exchange,
            token=u_token,
            starttime=lastBusDay.timestamp(),
            endtime=nextday.timestamp(),
            interval=tf
        )

        df = pd.DataFrame(ret)
        #print(df)
        df = df.iloc[::-1]
        df=df.reset_index()
        df['date']=pd.to_datetime(df['time'])#+ pd.to_timedelta(1, unit='minute')
        df['open'] = df['into'].apply(float)
        df['high'] = df['inth'].apply(float)
        df['close'] = df['intc'].apply(float)
        df['low'] = df['intl'].apply(float)
        df['volume'] = df['intv'].apply(int)
        df1m=df[['date','open','high','low','close','volume','time']]
        df1m['symbol']=symbol
        df=df1m

        # Use ThreadPoolExecutor for parallel updates
        updated_data = df1m.to_dict('records')
        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as executor:
            executor.map(self.update_row, updated_data)

        self.lastupdate = df1m['date'].iloc[-1]
        return self.lastupdate
    def update_row(self,data):
        query = {"date": data["date"], "symbol": data["symbol"]}
        update = {"$set": data}
        #print(data)
        self.history_collection.update_many(query, update, upsert=True)
    

    def add_symbol_to_websocket(self, symbol):
        destory=False
        if symbol not in self.loadedwatchsymbols:
            token = ''
            stoken=''
            if symbol in list(self.Mcx['TradingSymbol']):
                row=self.Mcx[self.Mcx['TradingSymbol'] == str(symbol)].iloc[-1]
                token = row['FToken']
                stoken = row['SToken']
            elif symbol in list(self.Nse['TradingSymbol']):
                row = self.Nse[self.Nse['TradingSymbol'] == str(symbol)].iloc[-1]
                token = row['FToken']
                stoken = row['SToken']
            elif symbol in list(self.Bse['TradingSymbol']):
                row = self.Bse[self.Bse['TradingSymbol'] == str(symbol)].iloc[-1]
                token = row['FToken']
                stoken = row['SToken']
            elif symbol in list(self.Nfo['TradingSymbol']):
                row = self.Nfo[self.Nfo['TradingSymbol'] == str(symbol)].iloc[-1]
                token = row['FToken']
                stoken = row['SToken']
            elif symbol in list(self.Bfo['TradingSymbol']):
                row = self.Bfo[self.Bfo['TradingSymbol'] == str(symbol)].iloc[-1]
                token = row['FToken']
                stoken = row['SToken']
            elif symbol in list(self.Cds['TradingSymbol']):
                row = self.Cds[self.Cds['TradingSymbol']== str(symbol)].iloc[-1]
                token = row['FToken']
                stoken = row['SToken']
            else:
                destory=True

            if token != '':
                self.tok_symbols[symbol] = token
                self.loadedwatchsymbols.append(symbol)
                self.subscribe_list.append(token)
                self.symbols_tok[token] = symbol
                if stoken in self.samlist:
                    self.subscribe_slist.append(stoken)
                    self.stok_symbols[symbol] = stoken
                    self.symbols_stok[stoken] = symbol
                    self.add_to_swebsocket(stoken)

                self.add_to_websocket(token)
        return destory
    def symbol_to_token(self, symbol):
        destory=False
        token = 0
        stoken=''
        #if symbol not in self.loadedwatchsymbols:
            
        if symbol in list(self.Mcx['TradingSymbol']):
            row=self.Mcx[self.Mcx['TradingSymbol'] == str(symbol)].iloc[-1]
            token = row['Token']
            stoken = row['SToken']
        elif symbol in list(self.Nse['TradingSymbol']):
            row = self.Nse[self.Nse['TradingSymbol'] == str(symbol)].iloc[-1]
            token = row['Token']
            stoken = row['SToken']
        elif symbol in list(self.Bse['TradingSymbol']):
            row = self.Bse[self.Bse['TradingSymbol'] == str(symbol)].iloc[-1]
            token = row['FToken']
            stoken = row['SToken']
        elif symbol in list(self.Nfo['TradingSymbol']):
            row = self.Nfo[self.Nfo['TradingSymbol'] == str(symbol)].iloc[-1]
            token = row['Token']
            stoken = row['SToken']
        elif symbol in list(self.Bfo['TradingSymbol']):
            row = self.Bfo[self.Bfo['TradingSymbol'] == str(symbol)].iloc[-1]
            token = row['Token']
            stoken = row['SToken']
        elif symbol in list(self.Cds['TradingSymbol']):
            row = self.Cds[self.Cds['TradingSymbol']== str(symbol)].iloc[-1]
            token = row['Token']
            stoken = row['SToken']
        else:
            destory=True

            
        return int(token)

    def event_handler_order_update(self, message):
        print("order event: " + str(message))

    def event_handler_feed_update(self, inmessage):
        """Handle Upstox live feed messages.

        UpstoxApiWrapper translates the raw Upstox protobuf/JSON message into a
        Shoonya-compatible dict with keys 'e' (exchange), 'tk' (token), 'lp' (ltp).
        We then look up the instrument key in both upstoxsymbols_tok (UToken map)
        and the legacy symbols_tok (FToken map) so prices dict stays populated.
        """
        if 'lp' not in inmessage:
            return
        try:
            lp_val = float(inmessage['lp'])
            # Build the full instrument key: 'EXCHANGE|TOKEN'
            key = inmessage['e'] + '|' + inmessage['tk']  # e.g. 'NSE_INDEX|Nifty Bank'

            self.SYMBOLDICT[key] = inmessage['lp']

            # Resolve symbol name — try Upstox UToken map first, then legacy FToken map
            symbol = (
                self.upstoxsymbols_tok.get(key)
                or self.symbols_tok.get(key)
            )
            if symbol:
                self.prices[symbol] = lp_val
        except Exception as e:
            logger.error(f"event_handler_feed_update error: {e}")

    def open_callback(self):
        self.feed_opened = True
        # Re-subscribe all queued instruments after reconnect
        self.api.subscribe(self.subscribe_list)

    def close_callback(self):
        self.feed_opened = False
        print('[Upstox WS] Disconnected — will reconnect automatically.')
    
    def atmfinder(self,k_values, a):
        # Find the nearest value in the list
        nearest_value = min(k_values, key=lambda x: abs(x - a))

        # Find the index of the nearest value
        nearest_index = k_values.index(nearest_value)

        # Calculate the average distance between the current and next element
        if nearest_index < len(k_values) - 1:
            next_value = k_values[nearest_index + 1]
            avg_distance = (next_value - nearest_value) / 2
        else:
            avg_distance = None  # No next element, cannot calculate average distance


        next_value = k_values[nearest_index + 1]

        return nearest_value, abs(next_value-nearest_value)
    def MainFutureSelect(self, Symbol,duration):
        # self._add_log(self.prices)
        # if Symbol=='BANKNIFTY':

        CurrentPrice = self.prices[Symbol]
        indexltp = float(CurrentPrice)
        #print(Symbol)
        #print(duration)
        Symbol=Symbol.replace('-EQ','')
        if Symbol in list(self.Nfo['Symbol']):
            k = self.Nfo[self.Nfo['Symbol'] == Symbol]
        elif Symbol in list(self.Bfo['Symbol']):
            k = self.Bfo[self.Bfo['Symbol'] == Symbol]
        elif Symbol in list(self.Mcx['Symbol']):
            k = self.Mcx[self.Mcx['Symbol'] == Symbol]
        elif Symbol in list(self.Cds['Symbol']):
            k = self.Cds[self.Cds['Symbol'] == Symbol]
        
        #self.Nfo[(self.Nfo['Symbol'] == 'MIDCPNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[2]['FToken']

        k=k[(k['Symbol'] == Symbol) & (k['Expiry_'].dt.date >= datetime.date.today()) & (k['OptionType'] == 'XX')]#.iloc[2]['FToken']
        k=k.sort_values(by='Expiry_')

        k['Expiry_'] = k['Expiry_'].dt.date
        print(k)
        if 'Current Month' in duration:
            k=k.iloc[0]
            print(k)
            self.add_symbol_to_websocket( k['TradingSymbol'])
            return k['TradingSymbol'], k['LotSize'],k['Expiry_'],k['Token']
        elif 'Next Month' in duration:
            k=k.iloc[1]
            self.add_symbol_to_websocket( k['TradingSymbol'])
            return k['TradingSymbol'], k['LotSize'],k['Expiry_'],int(k['Token'])



    def MainEquityOptionSelect(self, Symbol, ordertype, strike, duration):
        try:
            CurrentPrice = self.prices[Symbol]
            indexltp = float(CurrentPrice)

            Symbol = Symbol.replace('-EQ', '')
            k = None  # Initialize k to None
            #print(Symbol)
            if Symbol in list(self.Nfo['Symbol']):
                k = self.Nfo[self.Nfo['Symbol'] == Symbol]
            elif Symbol in list(self.Bfo['Symbol']):
                k = self.Bfo[self.Bfo['Symbol'] == Symbol]
            elif Symbol in list(self.Mcx['Symbol']):
                k = self.Mcx[self.Mcx['Symbol'] == Symbol]
            elif Symbol in list(self.Cds['Symbol']):
                k = self.Cds[self.Cds['Symbol'] == Symbol]
            #print(k)
            if k is not None:  # Check if k is assigned a value
                k['Expiry_'] = k['Expiry_'].dt.date
                stre = list(k['Expiry_'].unique())
                stre.sort(reverse=False)
                currentweek, nextweek, currentmonth, nextmonth = self.get_week_and_month_dates(datetime.date.today(), stre)
                exx = None
                if 'Current Week' in duration:
                    exx = currentweek
                elif 'Next Week' in duration:
                    exx = nextweek
                elif 'Current Month' in duration:
                    exx = currentmonth
                elif 'Next Month' in duration:
                    exx = nextmonth
                else:
                    exx = currentweek

                gt = list(k['StrikePrice'].unique())
                gt.sort(reverse=False)
                k = k[k['Expiry_'] == exx]

                atmstrike, distance = self.atmfinder(gt, indexltp)
                index_of_find = gt.index(atmstrike)
                value_two_ahead = gt[index_of_find - (strike)]

                batmstrike = abs(gt[index_of_find - (strike)])
                bk = k[k['StrikePrice'] == batmstrike]
                satmstrike = abs(gt[index_of_find + (strike)])
                sk = k[k['StrikePrice'] == satmstrike]

                if ordertype == 'CE':
                    k = bk[bk['OptionType'] == 'CE']
                    self.add_symbol_to_websocket(k.iloc[-1]['TradingSymbol'])
                    return k.iloc[-1]['TradingSymbol'], k.iloc[-1]['LotSize'], k.iloc[-1]['Expiry_'], int(k.iloc[-1]['Token'])
                else:
                    k = sk[sk['OptionType'] == 'PE']
                    self.add_symbol_to_websocket(k.iloc[-1]['TradingSymbol'])
                    return k.iloc[-1]['TradingSymbol'], k.iloc[-1]['LotSize'], k.iloc[-1]['Expiry_'], int(k.iloc[-1]['Token'])
            else:
                print("Symbol not found in any list.")
                return None, None, None, None  # Return default values or handle the case appropriately
        except Exception as e:
            print(f"Error in MainEquityOptionSelect: {e}")

    def MainOptionSelect(self, Symbol, ordertype, strike,duration):
        # self._add_log(self.prices)
        # if Symbol=='BANKNIFTY':

        CurrentPrice = self.prices[Symbol]
        indexltp = float(CurrentPrice)
        #print(Symbol)
        print(duration)
        if Symbol in list(self.Nfo['Symbol']):
            k = self.Nfo[self.Nfo['Symbol'] == Symbol]
        elif Symbol in list(self.Bfo['Symbol']):
            k = self.Bfo[self.Bfo['Symbol'] == Symbol]
        elif Symbol in list(self.Mcx['Symbol']):
            k = self.Mcx[self.Mcx['Symbol'] == Symbol]
        elif Symbol in list(self.Cds['Symbol']):
            k = self.Cds[self.Cds['Symbol'] == Symbol]
        
        k['Expiry_'] = k['Expiry_'].dt.date
        stre = list(k['Expiry_'].unique())
        stre.sort(reverse=False)
        currentweek, nextweek, currentmonth, nextmonth = self.get_week_and_month_dates(datetime.date.today(), stre)
        exx=None
        if 'Current Week' in duration:
            exx=currentweek
        elif 'Next Week' in duration:
            exx=nextweek
        elif 'Current Month' in duration:
            exx=currentmonth
        elif 'Next Month' in duration:
            exx=nextmonth
        else:
            exx=currentweek
        #print(exx)
        gt=list(k['StrikePrice'].unique())
        gt.sort(reverse=False)
        k=k[k['Expiry_']==exx]
        atmstrike,distance=self.atmfinder(gt, indexltp)
        #print(atmstrike)
        #print(distance)

        batmstrike = abs(atmstrike-(strike*distance))
        bk = k[k['StrikePrice'] == batmstrike]
        satmstrike = abs(atmstrike+(strike*distance))
        sk = k[k['StrikePrice'] == satmstrike]

        if ordertype == 'CE':
            k = bk[bk['OptionType'] == 'CE']
            self.add_symbol_to_websocket( k.iloc[-1]['TradingSymbol'])
            return k.iloc[-1]['TradingSymbol'], k.iloc[-1]['LotSize'],k.iloc[-1]['Expiry_'],int(k.iloc[-1]['Token'])
        else:
            k = sk[sk['OptionType'] == 'PE']
            self.add_symbol_to_websocket( k.iloc[-1]['TradingSymbol'])
            return k.iloc[-1]['TradingSymbol'], k.iloc[-1]['LotSize'],k.iloc[-1]['Expiry_'],int(k.iloc[-1]['Token'])

    def MainEquitySelect(self, Symbol):
        if Symbol in list(self.Nse['Symbol']):
            k = self.Nse[self.Nse['Symbol'] == Symbol]
            k = k[k['Instrument'] == 'EQ']

            if not k.empty:
                self.add_symbol_to_websocket(k.iloc[-1]['TradingSymbol'])
                return k.iloc[-1]['TradingSymbol'], k.iloc[-1]['LotSize'], int(k.iloc[-1]['Token'])
            else:
                # Handle the case when the DataFrame is empty
                print(f"No data found for symbol: {Symbol}")
                return None, None, None
        else:
            # Handle the case when the symbol is not found in the DataFrame
            print(f"Symbol not found: {Symbol}")
            return None, None, None
    def RowMainEquitySelect(self, Symbol):
        if Symbol in list(self.Nse['Symbol']):
            k = self.Nse[self.Nse['Symbol'] == Symbol]
            #k = k[k['Instrument'] == 'EQ']

            if not k.empty:
                self.add_symbol_to_websocket(k.iloc[-1]['TradingSymbol'])
                self.nsestocksunfil.append(k.iloc[-1])
                return k.iloc[-1]  #k.iloc[-1]['TradingSymbol'], k.iloc[-1]['LotSize'], int(k.iloc[-1]['Token'])
            else:
                # Handle the case when the DataFrame is empty
                print(f"No data found for symbol: {Symbol}")
                return None#, None, None
        else:
            # Handle the case when the symbol is not found in the DataFrame
            print(f"Symbol not found: {Symbol}")
            return None#, None, None
    def contracts(self):
        # Wait for background master data load to complete
        print('[init] contracts() waiting for background master data...')
        self._masters_ready.wait()
        
        df = self.upstoxsymbolmaster
        if df.empty:
            print("[init] ERROR: Upstox master data is empty!")
            return pd.DataFrame(), pd.DataFrame(), pd.DataFrame(), pd.DataFrame(), pd.DataFrame(), pd.DataFrame()

        # Map Upstox columns to internal format
        # Upstox columns: ['instrument_key', 'exchange_token', 'tradingsymbol', 'name', 'last_price', 'expiry', 'strike', 'tick_size', 'lot_size', 'instrument_type', 'option_type', 'exchange']
        
        def _map_df(source_df):
            res = pd.DataFrame()
            res['Exchange']      = source_df['exchange']
            res['Token']         = source_df['exchange_token'].astype(str)
            res['LotSize']       = source_df['lot_size']
            res['Symbol']        = source_df['name']
            res['TS_Old']        = source_df['tradingsymbol']
            res['Expiry']        = source_df['expiry']
            res['Instrument']    = source_df['instrument_type']
            res['OptionType']    = source_df['option_type']
            res['StrikePrice']   = source_df['strike']
            res['TickSize']      = source_df['tick_size']
            res['UToken']        = source_df['instrument_key']
            res['FToken']        = source_df['instrument_key'] # Use instrument_key as FToken for consistency
            res['Ticker']        = ""
            
            # Construct internal TradingSymbol format
            # Format: 'EXCHANGE SYMBOL EXPIRY STRIKE OPTIONTYPE'
            # Note: Upstox 'expiry' is 'YYYY-MM-DD', we want 'YYYYMMDD'
            expiry_str = source_df['expiry'].astype(str).str.replace('-', '', regex=False)
            res['TradingSymbol'] = (res['Exchange'].astype(str) + ' ' + 
                                    res['Symbol'].astype(str) + ' ' + 
                                    expiry_str + ' ' + 
                                    res['StrikePrice'].astype(str) + ' ' + 
                                    res['OptionType'].astype(str))
            
            res['Expiry_'] = pd.to_datetime(res['Expiry'])
            return res

        # Filter by exchange segments
        Nse = _map_df(df[df['exchange'] == 'NSE_EQ'].copy())
        Nse['SToken'] = Nse['Token'] + '_NSE'
        
        Bse = _map_df(df[df['exchange'] == 'BSE_EQ'].copy())
        Bse['SToken'] = Bse['Token'] + '_BSE'
        
        Nfo = _map_df(df[df['exchange'] == 'NSE_FO'].copy())
        Nfo['SToken'] = Nfo['Token'] + '_NFO'
        
        Bfo = _map_df(df[df['exchange'] == 'BSE_FO'].copy())
        Bfo['SToken'] = Bfo['Token'] + '_BFO'
        Bfo['Symbol'] = Bfo['Symbol'].replace({'BSXFUT': 'SENSEX', 'BSXOPT': 'SENSEX'})
        
        Mcx = _map_df(df[df['exchange'] == 'MCX_FO'].copy())
        Mcx['SToken'] = Mcx['Token'] + '_MFO'
        
        Cds = _map_df(df[df['exchange'] == 'NSE_CD'].copy()) # Assuming NSE_CD for CDS
        if Cds.empty:
            Cds = _map_df(df[df['exchange'] == 'BCD_FO'].copy()) # Fallback for BSE CDS
        Cds['SToken'] = Cds['Token'] + '_CDS'
        Cds = Cds[Cds['Symbol'] == 'USDINR'].copy()

        # Sort by expiry
        Nfo = Nfo.sort_values(by='Expiry_')
        Bfo = Bfo.sort_values(by='Expiry_')
        Mcx = Mcx.sort_values(by='Expiry_')
        Cds = Cds.sort_values(by='Expiry_')

        return Nse, Cds, Mcx, Nfo, Bse, Bfo
    

    def get_week_and_month_dates(self, currentdate, date_list):
        date_list.sort(reverse=False)
        currentweek = None
        nextweek = None
        currentmonth = None
        nextmonth = None

        # Get dates for the current week
        currentweek = date_list[0]
        nextweek = date_list[1]

        duplicatecurrentmonth = [i for i in date_list if i.month == currentweek.month and i.year == currentweek.year]

        if duplicatecurrentmonth:
            currentmonth = duplicatecurrentmonth[-1]
            next_month_date = currentmonth + relativedelta(months=1)
            next_month_dates = [i for i in date_list if next_month_date.year == i.year and next_month_date.month == i.month]

            if next_month_dates:
                nextmonth = next_month_dates[-1]

        print(currentweek, nextweek, currentmonth, nextmonth)
        return currentweek, nextweek, currentmonth, nextmonth
