import gzip
import os
import time

import duckdb
import pytest

from polygon_flatfiles import atomic, stocks
from conftest import DAY, QUOTES_HEADER, TRADES_HEADER, ns, write_gz


def test_trades_convert(stock_trades, tmp_path):
    root = tmp_path / 'data'
    assert stocks.convert_trades(stock_trades, DAY, root) == 3
    path = stocks.parquet_path(root, 'trades', DAY)
    rows = duckdb.sql(f"SELECT symbol, conditions, sip_ns, trade_ts, price FROM read_parquet('{path}') "
                      "ORDER BY sequence_number").fetchall()
    assert [r[0] for r in rows] == ['AAPL', 'AAPL', 'MSFT']
    assert rows[0][1] == [12, 37]
    assert rows[1][1] is None
    assert rows[2][1] == [14]                       # '-3' and ' 37' are not whole digit strings: dropped
    assert rows[0][2] == ns(DAY, '09:30', 123_456_789)
    assert str(rows[0][3]) == '2026-12-10 14:30:00.123456'   # naive UTC, microseconds
    assert stocks.is_complete(root, 'trades', DAY)
    assert atomic.read_manifest(path.parent)['rows'] == 3


def test_quotes_fixed_dialect(stock_quotes, tmp_path):
    root = tmp_path / 'data'
    assert stocks.convert_quotes(stock_quotes, DAY, root) == 51
    path = stocks.parquet_path(root, 'quotes', DAY)
    last = duckdb.sql(f"SELECT conditions FROM read_parquet('{path}') WHERE sequence_number = 99").fetchall()[0]
    assert last[0] == [1, 82]


def test_reordered_header_is_refused(tmp_path):
    cols = TRADES_HEADER.split(',')
    cols[6], cols[9] = cols[9], cols[6]                # swap price and size
    src = write_gz(tmp_path / 'bad.csv.gz', [','.join(cols), f'AAPL,,0,4,1,1,100,1,{ns(DAY, "10:00")},190,3,,'])
    with pytest.raises(stocks.UnexpectedHeader):
        stocks.convert_trades(src, DAY, tmp_path / 'data')
    assert not stocks.partition_dir(tmp_path / 'data', 'trades', DAY).exists()


def test_zero_rows_is_an_error(tmp_path):
    src = write_gz(tmp_path / 'empty.csv.gz', [QUOTES_HEADER])
    with pytest.raises(stocks.EmptyConversion):
        stocks.convert_quotes(src, DAY, tmp_path / 'data')
    part = stocks.partition_dir(tmp_path / 'data', 'quotes', DAY)
    assert not part.exists()


def test_path_with_quote(stock_trades, tmp_path):
    root = tmp_path / "it's here"
    assert stocks.convert_trades(stock_trades, DAY, root) == 3


def test_prune_keeps_newest_and_in_flight(stock_trades, tmp_path):
    root = tmp_path / 'data'
    from datetime import date
    days = [date(2026, 12, d) for d in (7, 8, 9, 10)]
    for d in days:
        stocks.convert_trades(stock_trades, d, root)
    in_flight = stocks.partition_dir(root, 'trades', date(2026, 12, 11))
    in_flight.mkdir(parents=True)
    (in_flight / 'part-0.parquet.tmp').write_bytes(b'x')
    stale = stocks.partition_dir(root, 'trades', date(2026, 12, 1))
    stale.mkdir(parents=True)
    old = stale / 'part-0.parquet.tmp'
    old.write_bytes(b'x')
    t = time.time() - 2 * 86400
    os.utime(old, (t, t))
    stocks.prune(root, keep_sessions=2)
    left = sorted(p.name for p in (root / 'stocks' / 'trades').iterdir())
    assert left == ['date=2026-12-09', 'date=2026-12-10', 'date=2026-12-11']
