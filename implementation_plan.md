# Migrate to Native Upstox Master Tokens

Currently, the project downloads the legacy Shoonya master files (e.g., `NFO_symbols.txt`) and synthesizes Upstox tokens by appending prefixes to the Shoonya token IDs (e.g., `NSE_FO|67530`). While this mostly works because exchanges share token IDs, it causes edge cases and mapping issues because it's not the authentic Upstox master file.

The goal is to eliminate this workaround and load the authentic **Upstox Master CSV** (`complete.csv.gz`) directly, using Upstox's native `instrument_key` across the entire project by default.

## User Review Required
> [!WARNING]
> This is a core architectural change. It will switch the entire application's data source from Shoonya to Upstox for contract mapping. Any existing database rows or saved strategies that hardcoded legacy Shoonya tokens might need to be recreated or updated if they relied strictly on the `FToken` format instead of `TradingSymbol`.

## Open Questions
> [!NOTE]
> Do you want to **completely remove** the downloading of Shoonya ZIP files (saving bandwidth and startup time), or should we keep them in the background just for legacy fallback? (The proposed plan removes them to optimize startup speed).

## Proposed Changes

### `connectors/connector.py`

#### [MODIFY] `connector.py`
1. **Update `_bg_load_masters` method**:
   - Remove the code that downloads and unzips `_shoonya_zips`.
   - Ensure the Upstox complete file is downloaded (`https://assets.upstox.com/market-quote/instruments/exchange/complete.csv.gz`).
2. **Data Mapping Logic**:
   - Parse the Upstox CSV and split it into the `Nfo`, `Nse`, `Bse`, `Mcx`, `Bfo`, and `Cds` DataFrames.
   - Rename the Upstox columns to match what the rest of the application expects:
     - `instrument_key` ➔ `UToken`
     - `exchange_token` ➔ `Token`
     - `tradingsymbol` ➔ `TradingSymbol`
     - `name` ➔ `Symbol`
     - `strike` ➔ `StrikePrice`
     - `expiry` ➔ `Expiry`
     - `lot_size` ➔ `LotSize`
     - `option_type` ➔ `OptionType`
     - `instrument_type` ➔ `Instrument`
   - Set `FToken` = `UToken` so that any old code expecting `FToken` transparently uses the Upstox `instrument_key`.
3. **Remove Redundant Code**:
   - Delete the manual string concatenations used previously to hack together `UToken` (e.g., `Nfo['UToken'] = 'NSE_FO|' + Nfo['Token'].astype(str)`).

## Verification Plan

### Automated Tests
- Restart the backend to trigger `_bg_load_masters`.
- Verify the `payoff_debug.txt` and terminal logs to ensure the application successfully boots and downloads the Upstox master file in less time.
- Verify `api_option_chain_payoff` successfully retrieves the authentic `instrument_key` and no longer encounters `ltp = 0.00` mismatches.

### Manual Verification
- Go to the UI and create an Advanced Options Strategy.
- Verify that live prices load successfully and correctly populate the payoff chart.
