"""US options (OPRA) trades flat file -> one sorted Parquet file per session, with PyArrow.

Layout under ``root``::

    options/trades/date=YYYY-MM-DD/part.parquet  + _manifest.json

Every row of the source file is kept, including corrections, cancels and contracts with odd roots, so nothing is
decided for you at load time. The file is sorted by (root, contract, sip_ns), stable, so trades with the same
timestamp keep their file order and one contract's trades are contiguous.

Columns (``TAPE_SCHEMA``)::

    contract    'O:NVDA270319P00185000'                 dictionary string
    root        'NVDA'  (OCC root; 'MOD1' for an adjusted series, null when the ticker is malformed)
    expiry      date32
    strike      float64  (185.0)
    cp          'C' | 'P'
    conditions  the file's raw string: '209', '209,219' or ''
    correction  int8 (null -> 0)
    exchange    int16
    price       float64
    size        int64
    notional    price x size x 100
    sip_ns      int64 epoch nanoseconds
    session     'gth' before 09:30 ET, 'rth' to the close, 'curb' for 15 minutes after it, 'after' later

The close is 16:00 ET, or 13:00 ET on an NYSE early close (see ``calendar``).
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Iterable, Iterator, Optional, Tuple

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from . import atomic
from .calendar import ET, effective_close

SCHEMA_VERSION = 1
PART_NAME = 'part.parquet'

_DICT = pa.dictionary(pa.int32(), pa.string())
TAPE_SCHEMA = pa.schema([
    ('contract', _DICT),
    ('root', _DICT),
    ('expiry', pa.date32()),
    ('strike', pa.float64()),
    ('cp', _DICT),
    ('conditions', _DICT),
    ('correction', pa.int8()),
    ('exchange', pa.int16()),
    ('price', pa.float64()),
    ('size', pa.int64()),
    ('notional', pa.float64()),
    ('sip_ns', pa.int64()),
    ('session', _DICT),
])
SOURCE_COLUMNS = ('ticker', 'conditions', 'correction', 'exchange', 'price', 'sip_timestamp', 'size')
_CSV_TYPES = {'ticker': pa.string(), 'conditions': pa.string(), 'correction': pa.int8(), 'exchange': pa.int16(),
              'price': pa.float64(), 'sip_timestamp': pa.int64(), 'size': pa.int64()}

SESSIONS = ('gth', 'rth', 'curb', 'after')
RTH_OPEN_ET = time(9, 30)
CURB_MINUTES = 15


# ------------------------------------------------------------------------------------------- contract tickers

_CONTRACT_RE = re.compile(r'^O:([A-Z0-9]+)(\d{2})(\d{2})(\d{2})([CP])(\d{8})$')


@dataclass(frozen=True)
class Contract:
    ticker: str
    root: str
    expiry: date
    cp: str          # 'C' or 'P'
    strike: float


def parse_contract(ticker: Optional[str]) -> Optional[Contract]:
    """'O:NVDA270319P00185000' -> Contract(root='NVDA', expiry=2027-03-19, cp='P', strike=185.0).

    None when the ticker is not an OCC option symbol or its date is impossible.
    """
    m = _CONTRACT_RE.match((ticker or '').upper())
    if not m:
        return None
    root, yy, mm, dd, cp, k = m.groups()
    try:
        expiry = date(2000 + int(yy), int(mm), int(dd))
    except ValueError:
        return None
    return Contract(ticker, root, expiry, cp, int(k) / 1000.0)


# ----------------------------------------------------------------------------------------------- sessions

def _epoch_ns(dt: datetime) -> int:
    delta = dt - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return (delta.days * 86_400 + delta.seconds) * 10**9 + delta.microseconds * 1000


def session_boundaries_ns(d: date, close_et: Optional[datetime] = None) -> Tuple[int, int, int]:
    """(09:30 ET open, close, close + 15 min) for session ``d`` as epoch nanoseconds."""
    close_et = close_et or effective_close(d)
    if close_et.tzinfo is None:
        raise ValueError('close_et must be timezone-aware')
    o = _epoch_ns(datetime.combine(d, RTH_OPEN_ET, ET))
    c = _epoch_ns(close_et)
    return o, c, c + CURB_MINUTES * 60 * 10**9


def session_codes(sip_ns, d: date, close_et: Optional[datetime] = None) -> np.ndarray:
    """int8 index into ``SESSIONS`` for each timestamp of session ``d``: 0 gth, 1 rth, 2 curb, 3 after.

    Anything before 09:30 ET on ``d`` is 'gth', including index-option prints from the evening before.
    """
    o, c, curb = session_boundaries_ns(d, close_et)
    v = np.asarray(sip_ns, dtype='int64')
    return ((v >= o).astype('int8') + (v >= c).astype('int8') + (v >= curb).astype('int8')).astype('int8')


# ------------------------------------------------------------------------------------------- building tables

def _dict_encode(arr) -> pa.DictionaryArray:
    # Combine chunks first and encode once: encoding per chunk and unifying the dictionaries afterwards gives the
    # same result but is about three times slower on a full day.
    if isinstance(arr, pa.ChunkedArray):
        arr = arr.combine_chunks() if arr.num_chunks else pa.array([], pa.string())
    return pc.dictionary_encode(arr).cast(_DICT)


def _per_row(values, idx: pa.Array) -> pa.DictionaryArray:
    uniq = sorted({v for v in values if v is not None})
    pos = {v: i for i, v in enumerate(uniq)}
    per_contract = pa.array([pos.get(v) if v is not None else None for v in values], pa.int32())
    return pa.DictionaryArray.from_arrays(per_contract.take(idx), pa.array(uniq, pa.string()))


def _contract_columns(contract: pa.DictionaryArray):
    """root, expiry, strike and cp for every row, parsing each distinct contract once."""
    parsed = [parse_contract(c) if c is not None else None for c in contract.dictionary.to_pylist()]
    idx = contract.indices
    return (
        _per_row([p.root if p else None for p in parsed], idx),
        pa.array([p.expiry if p else None for p in parsed], pa.date32()).take(idx),
        pa.array([p.strike if p else None for p in parsed], pa.float64()).take(idx),
        _per_row([p.cp if p else None for p in parsed], idx),
    )


def _rank(arr: pa.DictionaryArray) -> np.ndarray:
    """Each row's rank by string value, nulls last. Arrow cannot sort dictionary columns directly."""
    order = pc.array_sort_indices(arr.dictionary, null_placement='at_end').to_numpy()
    rank_of_code = np.empty(len(order), dtype='int64')
    rank_of_code[order] = np.arange(len(order), dtype='int64')
    codes = pc.fill_null(arr.indices, 0).to_numpy(zero_copy_only=False)
    ranks = rank_of_code[codes] if len(order) else np.zeros(len(arr), dtype='int64')
    if arr.null_count:
        ranks = np.where(arr.is_null().to_numpy(zero_copy_only=False), len(order), ranks)
    return ranks


def read_trades_csv(path, d: date, close_et: Optional[datetime] = None) -> pa.Table:
    """One session's OPRA trades file (CSV or CSV.gz) -> a ``TAPE_SCHEMA`` table, every row kept, sorted."""
    raw = pacsv.read_csv(
        str(path),
        convert_options=pacsv.ConvertOptions(column_types=_CSV_TYPES, include_columns=list(SOURCE_COLUMNS),
                                             strings_can_be_null=True),
    )
    contract = _dict_encode(raw['ticker'])
    root, expiry, strike, cp = _contract_columns(contract)
    price = raw['price'].combine_chunks()
    size = raw['size'].combine_chunks()
    sip_ns = raw['sip_timestamp'].combine_chunks()
    codes = session_codes(sip_ns.to_numpy(zero_copy_only=False), d, close_et)
    cols = {
        'contract': contract, 'root': root, 'expiry': expiry, 'strike': strike, 'cp': cp,
        'conditions': _dict_encode(pc.fill_null(raw['conditions'], '')),
        'correction': pc.fill_null(raw['correction'], pa.scalar(0, pa.int8())).combine_chunks(),
        'exchange': raw['exchange'].combine_chunks(),
        'price': price, 'size': size,
        'notional': pc.multiply(pc.multiply(price, pc.cast(size, pa.float64())), 100.0),
        'sip_ns': sip_ns,
        'session': pa.DictionaryArray.from_arrays(pa.array(codes.astype('int32')), pa.array(SESSIONS, pa.string())),
    }
    t = pa.table({name: cols[name] for name in TAPE_SCHEMA.names}).cast(TAPE_SCHEMA)
    if t.num_rows:
        keys = pa.table({'r': _rank(cols['root']), 'c': _rank(contract), 's': t['sip_ns']})
        t = t.take(pc.sort_indices(keys, sort_keys=[('r', 'ascending'), ('c', 'ascending'), ('s', 'ascending')]))
    return t


# ------------------------------------------------------------------------------------------------ checks

class TapeCheckFailed(ValueError):
    """The table breaks a rule every session's tape must meet, so it is not written."""


def check_tape(table: pa.Table, d: date) -> None:
    """Raise TapeCheckFailed unless the table has rows, no null price / size / sip_ns, and every timestamp falls
    between 20:00 ET the day before and 04:00 ET the day after."""
    if table.num_rows == 0:
        raise TapeCheckFailed(f'{d}: no rows')
    for col in ('price', 'size', 'sip_ns'):
        if table[col].null_count:
            raise TapeCheckFailed(f'{d}: {table[col].null_count} null {col} value(s)')
    lo = _epoch_ns(datetime.combine(d - timedelta(days=1), time(20, 0), ET))
    hi = _epoch_ns(datetime.combine(d + timedelta(days=1), time(4, 0), ET))
    mm = pc.min_max(table['sip_ns'])
    first, last = mm['min'].as_py(), mm['max'].as_py()
    if first < lo or last >= hi:
        raise TapeCheckFailed(f'{d}: timestamps {first}..{last} fall outside [{lo}, {hi}) -- wrong file for this date?')


# ------------------------------------------------------------------------------------------------ partitions

def partition_dir(root, d: date) -> Path:
    return Path(root) / 'options' / 'trades' / f'date={d.isoformat()}'


def convert_trades(src, d: date, root, *, source_key: Optional[str] = None, source_etag: Optional[str] = None,
                   close_et: Optional[datetime] = None) -> int:
    """Read, check and write one session's tape. Returns the rows written.

    Any old manifest is removed before the new file replaces the old one, and the new manifest is written last, so
    a reader never sees a manifest that describes a different file.
    """
    src = Path(src)
    table = read_trades_csv(src, d, close_et)
    check_tape(table, d)
    out = partition_dir(root, d)
    (out / atomic.MANIFEST_NAME).unlink(missing_ok=True)
    atomic.write_parquet(table, out / PART_NAME)
    atomic.write_manifest(out, PART_NAME, schema_version=SCHEMA_VERSION, source_key=source_key,
                          source_bytes=src.stat().st_size, source_etag=source_etag,
                          extra={'kind': 'options_trades', 'date': d.isoformat()})
    return table.num_rows


def is_complete(root, d: date) -> bool:
    return atomic.is_complete(partition_dir(root, d), schema_version=SCHEMA_VERSION)


def open_tape(root, d: date) -> Optional[pq.ParquetFile]:
    """An open ParquetFile for a complete session, else None."""
    if not is_complete(root, d):
        return None
    return pq.ParquetFile(str(partition_dir(root, d) / PART_NAME))


def iter_batches(root, d: date, *, columns: Optional[Iterable[str]] = None,
                 batch_rows: int = 500_000) -> Iterator[pa.RecordBatch]:
    """Read a complete session in bounded memory. Raises FileNotFoundError when the session is missing or
    incomplete."""
    pf = open_tape(root, d)
    if pf is None:
        raise FileNotFoundError(f'no complete options tape for {d} under {root}')
    with pf:
        yield from pf.iter_batches(batch_size=batch_rows, columns=list(columns) if columns else None)
