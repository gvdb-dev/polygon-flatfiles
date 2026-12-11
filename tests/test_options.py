from datetime import date

import pyarrow as pa
import pytest

from polygon_flatfiles import atomic, options
from conftest import DAY, OPTIONS_HEADER, ns, write_gz


def test_parse_contract():
    c = options.parse_contract('O:NVDA270319P00185000')
    assert (c.root, c.expiry, c.cp, c.strike) == ('NVDA', date(2027, 3, 19), 'P', 185.0)
    assert options.parse_contract('O:MOD1261016C00030000').root == 'MOD1'
    assert options.parse_contract('O:AAPL261332C00100000') is None      # month 13
    assert options.parse_contract('AAPL') is None
    assert options.parse_contract(None) is None


def test_session_codes_half_day():
    half = date(2026, 11, 27)                     # day after Thanksgiving: 13:00 close
    codes = options.session_codes([ns(half, '09:29'), ns(half, '12:59'), ns(half, '13:00'), ns(half, '13:15')], half)
    assert [options.SESSIONS[c] for c in codes] == ['gth', 'rth', 'curb', 'after']


def test_convert_sorted_and_tagged(options_trades, tmp_path):
    root = tmp_path / 'data'
    assert options.convert_trades(options_trades, DAY, root) == 6
    assert options.is_complete(root, DAY)
    t = pa.Table.from_batches(list(options.iter_batches(root, DAY))).to_pylist()
    assert [r['root'] for r in t] == ['AAPL', 'AAPL', 'AAPL', 'MOD1', 'NVDA', None]
    aapl = t[:3]
    assert [r['session'] for r in aapl] == ['gth', 'rth', 'curb']
    assert aapl[0]['conditions'] == '209,219' and aapl[0]['correction'] == 0
    assert aapl[1]['notional'] == pytest.approx(1.25 * 10 * 100)
    assert t[3]['session'] == 'after'
    assert t[5]['contract'] == 'GARBAGE' and t[5]['strike'] is None


def test_same_timestamp_keeps_file_order(tmp_path):
    ts = ns(DAY, '10:00')
    src = write_gz(tmp_path / 'o.csv.gz', [OPTIONS_HEADER] + [
        f'O:SPY261218C00600000,,0,300,{i},,{1 + i / 100},{ts},1' for i in range(5)])
    options.convert_trades(src, DAY, tmp_path / 'data')
    rows = pa.Table.from_batches(list(options.iter_batches(tmp_path / 'data', DAY, columns=['price']))).to_pylist()
    assert [r['price'] for r in rows] == [1.0, 1.01, 1.02, 1.03, 1.04]


def test_wrong_date_is_refused(options_trades, tmp_path):
    with pytest.raises(options.TapeCheckFailed):
        options.convert_trades(options_trades, date(2026, 12, 3), tmp_path / 'data')
    assert not options.is_complete(tmp_path / 'data', date(2026, 12, 3))


def test_manifest_mismatch_reads_as_incomplete(options_trades, tmp_path):
    root = tmp_path / 'data'
    options.convert_trades(options_trades, DAY, root)
    d = options.partition_dir(root, DAY)
    man = atomic.read_manifest(d)
    man['rows'] += 1
    atomic.write_json(d / atomic.MANIFEST_NAME, man)
    assert not options.is_complete(root, DAY)
    with pytest.raises(FileNotFoundError):
        next(options.iter_batches(root, DAY))
