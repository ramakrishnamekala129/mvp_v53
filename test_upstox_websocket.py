"MCX_FO|471726"


import upstox_client

def on_message(message):
    print(message)


def main():
    configuration = upstox_client.Configuration()
    access_token = "eyJ0eXAiOiJKV1QiLCJrZXlfaWQiOiJza192MS4wIiwiYWxnIjoiSFMyNTYifQ.eyJzdWIiOiIzV0E3UTMiLCJqdGkiOiI2OWM3ZTYxYTlhYWRhMTJiMDdmZjVkMGYiLCJpc011bHRpQ2xpZW50IjpmYWxzZSwiaXNQbHVzUGxhbiI6dHJ1ZSwiaXNFeHRlbmRlZCI6dHJ1ZSwiaWF0IjoxNzc0NzA4MjUwLCJpc3MiOiJ1ZGFwaS1nYXRld2F5LXNlcnZpY2UiLCJleHAiOjE4MDYyNzEyMDB9.BMfptdw5uSDn3kpRVts70ytzL78WVuW-9e6dsZTEzRc"
    configuration.access_token = access_token

    streamer = upstox_client.MarketDataStreamerV3(
        upstox_client.ApiClient(configuration), ["MCX_FO|471726"], "ltpc")

    streamer.on("message", on_message)

    streamer.connect()


if __name__ == "__main__":
    main()
