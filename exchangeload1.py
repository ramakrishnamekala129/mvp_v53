from connectors.connector import Exchange
import logging
import yaml
import pymongo
import pyotp
import sys
import asyncio
import threading

if sys.platform.startswith("win"):
    # Playwright launches a browser subprocess during import, which requires
    # the Proactor event loop policy on Windows.
    asyncio.set_event_loop_policy(
        asyncio.WindowsProactorEventLoopPolicy()
    )

from playwright.sync_api import sync_playwright
try:
    client = pymongo.MongoClient('mongodb://localhost:27017', maxPoolSize=100)
    db = client["demo"]
    logging.info("MongoDB connection established")
except Exception as e:
    logging.error(f"MongoDB connection failed: {e}")
    db = None
# Load credentials from YAML file
try:
    with open('main_cred.yml') as f:
        cred = yaml.load(f, Loader=yaml.FullLoader)
except Exception as e:
    logging.error(f"Error loading credentials: {e}")
    cred = {}

from NorenRestApiPy.NorenApi import NorenApi



# STEP 1 : Get secret key and whitelist your IP from the below URL
# https://trade.shoonya.com/


# STEP 2 : Install the NorenRestApiOAuth package using pip
# pip install NorenRestApiOAuth


# STEP 3 : Get the auth code by visiting the below URL in browser and login with your credentials
# https://trade.shoonya.com/OAuthlogin/investor-entry-level/login?api_key=FA26666_U&route_to=FA26666


#credentials
import re
from playwright.sync_api import Playwright, sync_playwright, expect
import pyotp
from urllib.parse import urlparse, parse_qs
def run(playwright: Playwright) -> None:
    browser = playwright.chromium.launch(headless=True)
    context = browser.new_context()
    page = context.new_page()
    page.goto("https://trade.shoonya.com/OAuthlogin/investor-entry-level/login?api_key=FA26666_U&route_to=FA26666")
    page.locator("#lgnusrid").click()
    page.locator("#lgnusrid").click()
    page.locator("#lgnusrid").fill("FA26666")
    page.locator("#lgnpwd").click()
    page.locator("#lgnpwd").click()
    page.locator("#lgnpwd").fill("King@4963")
    page.locator("#lgnotp").click()
    page.locator("#lgnotp").fill(pyotp.TOTP('53TPYO5Z5T434436I5NA55RXT762MB62').now())
    page.get_by_role("button", name="LOGIN").click()
    # Wait for redirect URL that contains ?code=
    page.wait_for_url("**?code=*")

    # Get full redirected URL
    current_url = page.url

    print("Redirect URL:", current_url)

    # Extract query parameter
    parsed = urlparse(current_url)
    query_params = parse_qs(parsed.query)

    code = query_params.get("code", [None])[0]

    print("OAuth Code:", code)
    #page.goto("https://ssalgo.com/?code=5a509aeb-df00-42d2-9f6f-51ec6090eb1b")

    # ---------------------
    context.close()
    browser.close()
    return code


def get_oauth_code():
    with sync_playwright() as playwright:
        return run(playwright)

code = get_oauth_code()


auth_code =code# "" # replace with the auth code you in  redirect url
user_id =  'FA26666'   # replace with your user id, which is same as client id without _U at the end


cred = {
    'client_id': f'{user_id}_U',
    'Secret_Code': 'EB9kRiPKkjrdqAdPjAH9RCKXNXiBz9ooGZEQ0m15AXrmQr2iH1rqdoNlCPDjkBBi', # replace with the secret key you get from shoonya api dashboard
    'UID': user_id,
    'oauth_url': f'https://api.shoonya.com/NorenWClientAPI/authenticate/{user_id}_U'
}



class NorenApiPy(NorenApi):
    def __init__(self):
        super().__init__(host='https://api.shoonya.com/NorenWClientAPI/', websocket='wss://api.shoonya.com/NorenWS/')

api = NorenApiPy()


# apikey_url = api.getOAuthURL(cred['oauth_url'],cred['client_id'])
# print(apikey_url)
result = api.getAccessToken(auth_code, cred['Secret_Code'], cred['client_id'], cred['UID'])
if result is not None:
    acc_tok, usrid, ref_tok, actid = result
    print(f"""\nAccess token is : {acc_tok} \nRefresh token is : {ref_tok} \nUser ID token is : {usrid} \nAccount ID is : {actid} \n""")
    # Update values
    cred['Access_token'] = acc_tok
    cred['Account_ID'] = actid
else:
    print("Failed to retrieve access token.")

print(cred)

# update headers with the access token
injected_headers = api.injectOAuthHeader(cred['Access_token'],cred['UID'],cred['Account_ID'])

api1=api
sessionusertoken = None

'''
api1 = ShoonyaApiPy()
api = ShoonyaApiPy()

try:
    ret = api.login(userid=cred['user'], password=cred['pwd'], twoFA=pyotp.TOTP(
        cred['factor2']).now(), vendor_code=cred['vc'], api_secret=cred['apikey'], imei=cred['imei'])
    sessionusertoken = ret['susertoken']
    logging.info("API login successful")
except Exception as e:
    logging.error(f"API login failed: {e}")
    sessionusertoken = None'''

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



