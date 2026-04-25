from connectors.connector import Exchange
import logging
import yaml
import pymongo
import threading

try:
    client = pymongo.MongoClient('mongodb://localhost:27017', maxPoolSize=100)
    db = client["demo"]
    logging.info("MongoDB connection established")
except Exception as e:
    logging.error(f"MongoDB connection failed: {e}")
    db = None

# Load credentials from YAML file (kept for other broker creds if needed)
try:
    with open('main_cred.yml') as f:
        cred = yaml.load(f, Loader=yaml.FullLoader)
except Exception as e:
    logging.error(f"Error loading credentials: {e}")
    cred = {}

# ─────────────────────────────────────────────────────────────────────────────
# Upstox analytic/access token — set directly (no OAuth flow required)
# ─────────────────────────────────────────────────────────────────────────────
UPSTOX_ACCESS_TOKEN = (
    "eyJ0eXAiOiJKV1QiLCJrZXlfaWQiOiJza192MS4wIiwiYWxnIjoiSFMyNTYifQ"
    ".eyJzdWIiOiIzV0E3UTMiLCJqdGkiOiI2OWM3ZTYxYTlhYWRhMTJiMDdmZjVkMGYi"
    "LCJpc011bHRpQ2xpZW50IjpmYWxzZSwiaXNQbHVzUGxhbiI6dHJ1ZSwiaXNFeHRlbmRlZ"
    "CI6dHJ1ZSwiaWF0IjoxNzc0NzA4MjUwLCJpc3MiOiJ1ZGFwaS1nYXRld2F5LXNlcnZpY2"
    "UiLCJleHAiOjE4MDYyNzEyMDB9.BMfptdw5uSDn3kpRVts70ytzL78WVuW-9e6dsZTEzRc"
)

import upstox_client

configuration = upstox_client.Configuration()
configuration.access_token = UPSTOX_ACCESS_TOKEN

# api / api1 are now the Upstox ApiClient configuration object.
# The Exchange class uses these via UpstoxApiWrapper (see connector.py).
api = upstox_client.ApiClient(configuration)
api1 = api  # kept for backward-compatibility with Exchange(api, db, cred, api1, ...)

sessionusertoken = None


class DeferredTrader:
    def __init__(self):
        self._ready = threading.Event()
        self._trader = None
        self._error = None

    def initialize(self, factory):
        def _runner():
            try:
                trader = factory()
                trader.real = True
                self._trader = trader
            except Exception as exc:
                self._error = exc
                logging.exception("Trader initialization failed")
            finally:
                self._ready.set()

        threading.Thread(target=_runner, daemon=True).start()

    def wait_ready(self, timeout=None):
        return self._ready.wait(timeout)

    def __getattr__(self, name):
        self._ready.wait()
        if self._error is not None:
            raise RuntimeError("Trader initialization failed") from self._error
        return getattr(self._trader, name)


trader = DeferredTrader()
trader.initialize(lambda: Exchange(api, db, cred, api1, sessionusertoken))
