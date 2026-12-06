# Dukascopy Downloader

Download free historical market data from [Dukascopy](https://www.dukascopy.com/) — forex,
metals, commodities, indices, bonds, stocks, ETFs and crypto (~1,500 instruments) — and save
it as clean Parquet files ready for backtesting.

- **Timeframes:** ticks, 1-minute, 1-hour and daily candles (BID and/or ASK)
- **Resumable:** stop any time with Ctrl+C; the next run continues where it left off
- **Safe for the server:** rate limited, slows down automatically when throttled, retries failed requests
- **Organised:** files are sorted into folders by timeframe and category (`m1/Forex/Majors/EUR-USD/...`)
- **Easy to use:** one command to download, one to update, one to export to CSV/Parquet

## Installation

You need **Python 3.10 or newer**. Then:

```bash
pip install dukascopy-downloader
```

This gives you the `duka` command. Check that it works:

```bash
duka --version
```

To update to the latest version later:

```bash
pip install --upgrade dukascopy-downloader
```

> **Tip:** if you only want the command-line tool, [pipx](https://pipx.pypa.io/) or
> [uv](https://docs.astral.sh/uv/) installs it into its own isolated environment:
> `pipx install dukascopy-downloader` or `uv tool install dukascopy-downloader`.
>
> The latest development version can be installed straight from GitHub:
> `pip install git+https://github.com/tomas-charvat/Dukascopy_downloader.git`

## Quick start

```bash
# 1. Find the instrument you want
duka instruments --search gold

# 2. Download 1-minute candles since 2020 (saved into ./data)
duka download EURUSD XAUUSD BTCUSD --from 2020

# 3. Later: fetch only what's new
duka update

# 4. Export to a single CSV file (here resampled to 15-minute candles)
duka export EURUSD --from 2020 --resample 15min -o eurusd_15m.csv
```

Symbols can be written as `EURUSD`, `eurusd`, `EUR/USD` or `EUR-USD`.

## Examples: from simple to advanced

### 1. Daily gold prices in a spreadsheet *(beginner)*

Download the whole daily history of gold and save it as a CSV you can open in Excel:

```bash
duka download XAUUSD --tf d1
duka export XAUUSD --tf d1 -o gold_daily.csv
```

### 2. Keep a small dataset up to date *(beginner)*

Download 1-minute data for three symbols once, then refresh it whenever you like:

```bash
duka download EURUSD XAUUSD BTCUSD --from 2022    # first time: takes a few minutes
duka status                                       # what you have
duka update                                       # later: fetches only the new days
```

### 3. A whole category, your own folder, ready for analysis *(intermediate)*

Download all major forex pairs with BID and ASK into a folder of your choice, then export
EUR/USD as 15-minute MID candles (with a `spread` column) in Prague time:

```bash
duka download --group FX_MAJORS --from 2020 --side both --data-dir market-data
duka export EURUSD --data-dir market-data --side mid --resample 15min --tz Europe/Prague --drop-flat -o exports/eurusd_15m.csv
```

`--data-dir` can be any path (e.g. `D:\market-data`) and must be the same in every command,
or set the `DUKA_DATA_DIR` environment variable once. Folders in `-o` are created for you.

### 4. Quick backtest in Python *(advanced)*

Load stored data straight into pandas and test a moving-average crossover:

```python
from dukascopy_downloader import load

# hourly candles built from the stored 1-minute data
df = load("data", "EUR-USD", "m1", start="2022", resample="1h", drop_flat=True)

df["fast"] = df["close"].rolling(20).mean()
df["slow"] = df["close"].rolling(100).mean()
df["position"] = (df["fast"] > df["slow"]).astype(int).shift(1)   # long when fast > slow
df["return"] = df["close"].pct_change() * df["position"]

print(f"{len(df)} hourly candles, strategy return: {df['return'].sum():.2%}")
```

### 5. Automated pipeline: download a group and export every symbol *(advanced)*

A script you can run on a schedule (Task Scheduler, cron): it downloads or updates every
forex major and writes one Parquet file per symbol with 4-hour MID candles in New York time:

```python
from pathlib import Path
from dukascopy_downloader import Downloader
from dukascopy_downloader.export import export

dl = Downloader("market-data")                     # the folder where data is stored

codes = dl.resolve_symbols(groups=["FX_MAJORS"])   # ['EUR-USD', 'GBP-USD', ...]
dl.download(codes, tf="m1", start="2020", sides="both")   # only missing days are fetched

for code in codes:
    n = export(dl.store.root, code, "m1", Path("exports") / f"{code}_4h.parquet",
               side="MID", resample="4h", tz="America/New_York")
    print(f"{code}: {n} rows")
```

## Commands

| Command | What it does |
|---|---|
| `duka groups` | List instrument categories (`FX_MAJORS`, `CMD_ENERGY`, `VCCY`, ...) |
| `duka instruments` | List or search instruments (`--search gold`, `--group FX_MAJORS`) |
| `duka info EURUSD` | Instrument details and how far back its history goes |
| `duka download ...` | Download data (see options below) |
| `duka update` | Bring everything you've already downloaded up to date |
| `duka update --full` | Same, and also download the older history back to the start (ticks are only updated) |
| `duka status` | Show what's downloaded: rows, date range, size |
| `duka export ...` | Write one symbol to a single CSV / CSV.GZ / Parquet file |
| `duka selftest` | Live check: downloads a little data for 2 symbols from every category |

Run `duka <command> --help` for all options.

### Downloading

```bash
duka download EURUSD                                # full 1-minute history (BID)
duka download EURUSD GBPUSD --from 2015 --side both # BID and ASK since 2015
duka download --group FX_MAJORS --from 2018         # a whole category
duka download --group FX --from 2015                # all of Forex (majors, crosses, metals)
duka download --all --tf h1 --from 2020             # every instrument (the whole universe)
duka download --all --from 2020 -x STCK_CFD -x ETF_CFD   # everything except stocks and ETFs
duka download EURUSD --tf h1                        # hourly candles
duka download EURUSD --tf d1                        # daily candles
duka download BTCUSD --tf tick --from 2024-03-01 --to 2024-03-31
```

| Option | Meaning | Default |
|---|---|---|
| `--tf` | `tick`, `m1`, `h1` or `d1` | `m1` |
| `--from` / `--to` | `2020`, `2020-05` or `2020-05-01` (`--to` is inclusive) | whole history / now |
| `--side` | `BID`, `ASK` or `BOTH` | `BID` |
| `--group` | download every instrument in a category (repeatable) | |
| `--all` | download every instrument Dukascopy lists (~1,500) | |
| `--exclude`, `-x` | skip a group or symbol, e.g. `-x STCK_CFD -x FX_CROSSES` (repeatable) | |
| `--data-dir` | where to store the data (or set `DUKA_DATA_DIR`) | `./data` |
| `--rate` | max requests per second | `8` |
| `--force` | download again even if already stored | |

> **How long does it take?** One request = one day of 1-minute data, so ~5 years of
> `m1` for one symbol is ~1,800 requests ≈ 4–8 minutes. Tick data is one request per
> hour and is much slower — download it for short periods only.
>
> `--all` in 1-minute data is millions of requests (weeks), so combine it with `--from`
> and `--exclude`, or start with `--tf d1` (one request per year, roughly an hour for
> the whole universe) or `--tf h1` (one request per month, a few hours since 2020).
> Instruments without published history are skipped, and a failing instrument doesn't
> stop the rest — rerun the command to retry.

### Exporting

```bash
duka export EURUSD --from 2020 --to 2024 -o eurusd_m1.csv
duka export EURUSD --resample 1h --tz Europe/London -o eurusd_h1.parquet
duka export XAUUSD --side mid --resample 4h -o xauusd_h4.csv
```

`--resample` accepts any pandas rule (`5min`, `15min`, `1h`, `4h`, `1D`, ...),
`--side` can also be `MID` (average of bid and ask) or `BOTH`, and `--drop-flat` removes
zero-volume candles.

## Where the data goes

Everything is stored under `./data` (change with `--data-dir`), sorted by timeframe,
then category, then symbol:

```
data/
├── m1/
│   ├── Forex/Majors/EUR-USD/BID/2024-01.parquet    one file per month
│   ├── Commodities/Energy/LIGHT.CMD-USD/BID/...
│   └── Crypto/BTC-USD/BID/...
├── h1/Indices/America/USA500.IDX-USD/BID/2024.parquet    one file per year
├── d1/Stocks/US/NVDA.US-USD/BID/all.parquet              one file
├── tick/Forex/Metals/XAU-USD/2024-01-02.parquet          one file per day
├── _meta/    instrument list cache
└── _logs/    duka.log
```

The categories are listed in [Instrument groups](#instrument-groups) below.

All times are **UTC**. The `_manifest.json` files record what's been downloaded — don't
delete them unless you want to download everything again.

## Instrument groups

Every instrument belongs to one category and (mostly) one subgroup. Use the code in
`--group` to list or download a whole group; the folder column shows where its data is saved.
Counts are from October 2026 — run `duka groups` for the current list.

| Category | `--group` | Subgroup | `--group` | Folder | Instruments |
|---|---|---|---|---|---:|
| **Forex** | `FX` | Majors | `FX_MAJORS` | `Forex/Majors/` | 7 |
| | | Crosses | `FX_CROSSES` | `Forex/Crosses/` | 290 |
| | | Metals (gold, silver, ...) | `FX_METALS` | `Forex/Metals/` | 51 |
| **Commodities** | `CMD` | Energy | `CMD_ENERGY` | `Commodities/Energy/` | 4 |
| | | Metals | `CMD_METALS` | `Commodities/Metals/` | 3 |
| | | Agricultural | `CMD_AGRICULTURAL` | `Commodities/Agricultural/` | 6 |
| **Indices** | `IDX` | America | `IDX_AMERICA` | `Indices/America/` | 6 |
| | | Europe | `IDX_EUROPE` | `Indices/Europe/` | 9 |
| | | Asia / Pacific | `IDX_ASIA` | `Indices/Asia_Pacific/` | 5 |
| | | Africa | `IDX_AFRICA` | `Indices/Africa/` | 1 |
| **Bonds** | `BND_CFD` | — | | `Bonds/` | 3 |
| **Stocks** | `STCK_CFD` | one subgroup per country (see below) | country name | `Stocks/<Country>/` | 987 |
| **ETF** | `ETF_CFD` | US | `ETF_CFD_US` | `ETF/US/` | 60 |
| | | Hong Kong | `ETF_CFD_HK` | `ETF/Hong_Kong/` | 4 |
| | | France | `ETF_CFD_FR` | `ETF/France/` | 3 |
| | | Germany | `ETF_CFD_DE` | `ETF/Germany/` | 1 |
| | | no country | | `ETF/` | 17 |
| **Crypto** | `VCCY` | — | | `Crypto/` | 30 |
| **Others** | `OTHERS` | Funds (money market) | `OTHERS_FUNDS` | `Others/Funds/` | 9 |
| | | ETF (London-listed) | `OTHERS_ETF` | `Others/ETF/` | 5 |
| | | Crypto (stablecoins) | `OTHERS_CRYPTO` | `Others/Crypto/` | 3 |
| | | anything else | `OTHERS_MISC` | `Others/Misc/` | 0 |
| | | | | **Total** | **1,504** |

**Stocks by country** (`--group US`, `--group Germany`, `--group "Hong Kong"`, ...):
US 546 · UK 102 · Japan 53 · Germany 43 · France 38 · Italy 38 · Mexico 28 ·
Hong Kong 26 · Switzerland 25 · Spain 19 · Sweden 18 · Netherlands 15 · Denmark 8 ·
Belgium 7 · Finland 7 · Norway 5 · Ireland 4 · Austria 3 · Portugal 2

`Others` is not a Dukascopy category: it collects the few instruments the API lists
without any group, sorted by their instrument type.

## Using it from Python

```python
from dukascopy_downloader import Downloader, load

# download
dl = Downloader("data")      # the data folder; same as --data-dir, "data" is the default
dl.download(["EURUSD", "XAUUSD"], tf="m1", start="2020-01-01", sides="both")

# load stored data as a pandas DataFrame (works offline)
df = load("data", "EUR-USD", "m1", start="2020", end="2024")
h1 = load("data", "EUR-USD", "m1", side="MID", resample="1h", tz="Europe/London")
```

**Why is the folder given to `Downloader(...)` and not to `download()`?** A `Downloader` is
tied to one data folder: it keeps the instrument cache, the download records
(`_manifest.json`) and the files there, and `download()`, `update()` and `load()` all work
with that same folder. `Downloader()` with no argument uses `./data`. For a second folder,
create a second object: `crypto = Downloader("D:/crypto-data")`.

`load()` takes the Dukascopy code with a dash (`EUR-USD`, `XAU-USD`, `BTC-USD`); use
`dl.load("EURUSD", ...)` if you want symbol names resolved for you.

You can also read the files with plain pandas: `pd.read_parquet("data/m1/Forex/Majors/EUR-USD/BID")`.

**Columns**

- candles: `time, open, high, low, close, volume`
- ticks: `time, bid, ask, bid_volume, ask_volume`

`time` is a timezone-aware UTC timestamp. For older periods Dukascopy fills inactive
minutes with flat zero-volume candles; drop them with `drop_flat=True` / `--drop-flat`.

## Good to know

- **Latest data:** Dukascopy publishes only finished periods. The current month (`h1`)
  and year (`d1`) are built from smaller timeframes and replaced with official data once
  the period closes. Run `duka update` whenever you want fresh data.
- **Rate limits:** the server starts refusing requests at around 10 per second. The default
  of 8/s is safe; if you see `Server is throttling` messages, lower it with `--rate 5`.
- **Logs:** details of every run are written to `data/_logs/duka.log`.

## Development

```bash
git clone https://github.com/tomas-charvat/Dukascopy_downloader.git
cd Dukascopy_downloader
pip install -e .
python -m unittest discover -s tests -v   # offline tests, no network needed
duka selftest                             # live test against the Dukascopy API
```

**Releasing a new version:** bump `__version__` in `dukascopy_downloader/__init__.py`
(the only place the version is written), push, then create a GitHub release with the tag
`v<version>` (e.g. `v1.2.0`). The `publish` workflow builds the package and uploads it to PyPI.

<details>
<summary>API notes (for maintainers)</summary>

Data comes from `https://jetta.dukascopy.com`:

| timeframe | endpoint | one request = |
|---|---|---|
| tick | `/v1/ticks/{CODE}/{Y}/{M}/{D}/{H}` | 1 hour |
| m1 | `/v1/candles/minute/{CODE}/{BID\|ASK}/{Y}/{M}/{D}` | 1 day |
| h1 | `/v1/candles/hour/{CODE}/{BID\|ASK}/{Y}/{M}` | 1 month |
| d1 | `/v1/candles/day/{CODE}/{BID\|ASK}/{Y}` | 1 year |

Instrument list: `/v1/instruments`, details: `/v1/instruments/{CODE}`. Values are
delta-encoded: `time = timestamp + cumsum(times) * shift`,
`open = (round(open / multiplier) + cumsum(opens)) * multiplier` (same for high/low/close
and tick bid/ask); volumes are plain. A period that hasn't closed yet returns
`400 From time is too late`.
</details>

## License

[MIT](LICENSE) — free to use, modify and share.

This project is not affiliated with Dukascopy Bank SA. Data is provided by Dukascopy
under their terms of use; please use it responsibly.
