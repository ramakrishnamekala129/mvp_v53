"MCX_FO|471726"

import upstox_client
import pandas as pd
configuration = upstox_client.Configuration()
configuration.access_token  = "eyJ0eXAiOiJKV1QiLCJrZXlfaWQiOiJza192MS4wIiwiYWxnIjoiSFMyNTYifQ.eyJzdWIiOiIzV0E3UTMiLCJqdGkiOiI2OWM3ZTYxYTlhYWRhMTJiMDdmZjVkMGYiLCJpc011bHRpQ2xpZW50IjpmYWxzZSwiaXNQbHVzUGxhbiI6dHJ1ZSwiaXNFeHRlbmRlZCI6dHJ1ZSwiaWF0IjoxNzc0NzA4MjUwLCJpc3MiOiJ1ZGFwaS1nYXRld2F5LXNlcnZpY2UiLCJleHAiOjE4MDYyNzEyMDB9.BMfptdw5uSDn3kpRVts70ytzL78WVuW-9e6dsZTEzRc"
    
apiInstance = upstox_client.HistoryV3Api(upstox_client.ApiClient(configuration))
try:
    response = apiInstance.get_historical_candle_data1("NSE_EQ|INE848E01016", "minutes", "1", "2025-01-02", "2025-01-01")
    #print(response)
except Exception as e:
    print("Exception when calling HistoryV3Api->get_historical_candle_data1: %s\n" % e)

print(response['data']['candles'])