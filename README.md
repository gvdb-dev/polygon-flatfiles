# polygon-flatfiles

[![PyPI](https://img.shields.io/pypi/v/polygon-flatfiles)](https://pypi.org/project/polygon-flatfiles/)

Turn [Polygon.io](https://polygon.io) (now Massive) flat files into clean, crash-safe Parquet you can query straight away with DuckDB, Polars or pandas.

- **Stock trades and quotes** are converted with DuckDB, one Parquet file per day.
- **OPRA options trades** become one sorted Parquet "tape" per session, with the contract ticker already split into root, expiry, strike and call/put, and each print tagged by session (pre-open, regular hours, curb, after).
- **Downloads and writes are safe**: a crash or Ctrl-C never leaves half a file that looks complete.

```bash
pip install "polygon-flatfiles[s3]"
export POLYGON_S3_ACCESS_KEY=... POLYGON_S3_SECRET_KEY=...

polygon-flatfiles stock-trades   --date 2026-12-10 --out ./data
polygon-flatfiles options-trades --start 2026-12-01 --end 2026-12-10 --out ./data
```

```sql
-- duckdb
SELECT symbol, count(*) AS trades, sum(size) AS shares
FROM read_parquet('data/stocks/trades/date=*/part-0.parquet', hive_partitioning = true)
WHERE date = '2026-12-10'
GROUP BY symbol ORDER BY shares DESC LIMIT 10;

SELECT root, cp, sum(notional) AS premium
FROM 'data/options/trades/date=2026-12-10/part.parquet'
WHERE session = 'rth' AND correction = 0
GROUP BY ALL ORDER BY premium DESC LIMIT 10;
```

## Status

Beta. The conversion rules have run daily against real files for months; the package around them is new.

## Why not just `read_csv`?

The obvious one-liner works until it doesn't. Each of these broke on a real file:

| Problem | What happens | What this package does |
| --- | --- | --- |
| DuckDB guesses the CSV quote character from the start of the file | A quotes file whose first ~100k rows had no quoted field was read as "no quotes", then failed further down | The dialect is fixed in code, never guessed |
| `read_csv(columns=...)` maps columns **by position** | A reordered header loads silently into the wrong columns | The header is checked against the expected names first |
| A truncated or empty download | You get an empty Parquet file and a "success" | Zero rows is an error, and nothing is written |
| A crash mid-write | A file that looks present but isn't whole | Write to a temp name, fsync, rename, then write a manifest last |
| Two processes share DuckDB's temp folder | `Cannot open file duckdb_temp_block` | Every connection gets its own spill folder |
| `head_object` on the flat-file bucket | 403 | Existence and size come from `list_objects_v2` |
| Minute-aggregate `window_start` units | One older options file is in milliseconds, not nanoseconds | `window_start_to_ns` reads the unit from each value |
| Options condition codes like `"209,219"` | Split across columns by a naive parser | Kept as the raw string; quoted fields are read correctly |

## Output

```
data/
  stocks/trades/date=2026-12-10/part-0.parquet   _manifest.json
  stocks/quotes/date=2026-12-10/part-0.parquet   _manifest.json
  options/trades/date=2026-12-10/part.parquet    _manifest.json
```

A day counts as complete only when its `_manifest.json` exists and its row count matches the Parquet footer. Use `stocks.is_complete(...)` or `options.is_complete(...)` before reading if another process might still be writing.

**Stock trades:** `symbol, trade_ts, participant_ts, sip_ts, sip_ns, sequence_number, price, size, exchange_id, conditions (INTEGER[]), trf_id, tape, correction`. Rows with a zero price or size are dropped.

**Stock quotes:** `symbol, quote_ts, participant_ts, sip_ts, sip_ns, sequence_number, bid_price, bid_size, bid_exchange_id, ask_price, ask_size, ask_exchange_id, conditions (INTEGER[]), tape`.

Timestamps are naive UTC with microsecond precision; `sip_ns` keeps the exact nanoseconds.

**Options tape:** `contract, root, expiry, strike, cp, conditions, correction, exchange, price, size, notional, sip_ns, session`. Every row of the source file is kept, including corrections, cancels and adjusted series such as `MOD1`, so nothing is decided for you at load time. Rows are sorted by root, contract and time, so each contract's trades sit together and same-nanosecond trades keep their file order.

## Use it from Python

```python
from datetime import date
from polygon_flatfiles import s3, stocks, options

client = s3.make_client()
d = date(2026, 12, 10)
key = s3.flat_file_key(s3.OPTIONS_TRADES, d)
local = s3.download(client, key, f'raw/{d}.csv.gz')
options.convert_trades(local, d, 'data', source_key=key)

for batch in options.iter_batches('data', d, columns=['root', 'notional', 'session']):
    ...
```

Other pieces you can use on their own:

- `options.parse_contract('O:NVDA270319P00185000')` gives root, expiry, call/put and strike.
- `options.session_codes(sip_ns, d)` tags timestamps as pre-open, regular hours, curb or after.
- `calendar` covers NYSE trading days, holidays and 13:00 early closes, with no dependencies.
- `atomic.write_parquet(...)` and `atomic.write_manifest(...)` are the crash-safe writes.

## Good to know

- Works with DuckDB 1.3 and 2.x; both are tested. DuckDB 2.0 dropped the old `x -> ...` lambda syntax, which breaks many older conversion scripts; this package uses the new `lambda x: ...` form.
- You need a Polygon/Massive plan that includes flat files. This project is not affiliated with Polygon.io or Massive.
- A full day of US stock quotes is very large. The CLI checks there's room for the download plus the output (and leaves `--reserve-gb` free) before it starts.
- `polygon-flatfiles prune --out ./data --keep 60` keeps the newest 60 days of stock trades and quotes and clears leftovers from killed runs. The options tape is never pruned.
- The NYSE calendar is computed from the standing rules and checked from 2006. Unscheduled closures are listed by hand in `calendar.SPECIAL_CLOSURES`.

## Development

```bash
pip install -e ".[test]"
pytest
```

The tests use small generated files and a fake S3 client, so they need no credentials or network.

## Related

- [gexkit](https://github.com/gvdb-dev/gexkit): gamma exposure, gamma walls, the gamma flip and options flow side, from data like this
- [releaselag](https://github.com/gvdb-dev/releaselag): when US macro numbers were really public
- [MarketBell](https://gvdb.dev/apps/marketbell/): a free Mac menu bar app that counts down to each market's open and close

More open source from gvdb: [gvdb.dev/open-source](https://gvdb.dev/open-source/).

## License

Apache 2.0. If you redistribute this or build on it, keep the [NOTICE](NOTICE) file with it.
