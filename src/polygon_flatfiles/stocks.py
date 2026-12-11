"""US stock trades and quotes flat files -> Parquet, with DuckDB.

Layout under ``root``::

    stocks/trades/date=YYYY-MM-DD/part-0.parquet  + _manifest.json
    stocks/quotes/date=YYYY-MM-DD/part-0.parquet  + _manifest.json

Timestamps are naive UTC ``TIMESTAMP`` columns (microsecond precision). The exact SIP nanoseconds are kept as
``sip_ns``. ``conditions`` becomes an ``INTEGER[]`` list, NULL when the field is empty.

Things this module guards against, each found on a real file:

* The CSV dialect is fixed, never sniffed. DuckDB guesses the quote character from the head of the file; a quotes
  file whose first ~100k rows had no quoted field made it pick "no quote", and the load failed further down.
* DuckDB maps an explicit ``columns=`` list by position, not by name, so a reordered header would load silently into
  the wrong columns. The header is compared with the expected names before anything is read.
* A conversion that produces zero rows is an error (a broken or empty download), never an empty "success".
* Each connection gets its own spill directory, so two processes never fight over DuckDB's temp files.
"""
from __future__ import annotations

import gzip
import os
import re
import shutil
import time
import uuid
from datetime import date
from pathlib import Path
from typing import Optional, Sequence, Tuple

import duckdb

from . import atomic

KINDS = ('trades', 'quotes')
PART_NAME = 'part-0.parquet'
SCHEMA_VERSION = 1

TRADES_COLUMNS: Tuple[Tuple[str, str], ...] = (
    ('ticker', 'VARCHAR'), ('conditions', 'VARCHAR'), ('correction', 'INTEGER'), ('exchange', 'INTEGER'),
    ('id', 'VARCHAR'), ('participant_timestamp', 'BIGINT'), ('price', 'DOUBLE'), ('sequence_number', 'BIGINT'),
    ('sip_timestamp', 'BIGINT'), ('size', 'DOUBLE'), ('tape', 'VARCHAR'), ('trf_id', 'INTEGER'),
    ('trf_timestamp', 'BIGINT'),
)
QUOTES_COLUMNS: Tuple[Tuple[str, str], ...] = (
    ('ticker', 'VARCHAR'), ('ask_exchange', 'INTEGER'), ('ask_price', 'DOUBLE'), ('ask_size', 'DOUBLE'),
    ('bid_exchange', 'INTEGER'), ('bid_price', 'DOUBLE'), ('bid_size', 'DOUBLE'), ('conditions', 'VARCHAR'),
    ('indicators', 'VARCHAR'), ('participant_timestamp', 'BIGINT'), ('sequence_number', 'BIGINT'),
    ('sip_timestamp', 'BIGINT'), ('tape', 'VARCHAR'), ('trf_timestamp', 'BIGINT'),
)

_CSV_DIALECT = "header=true, delim=',', quote='\"', escape='\"'"

# "12,37" -> [12, 37]. Only elements made entirely of digits are kept, so ' 37', '-3' or '+5' are dropped rather
# than cast. Empty or NULL -> NULL.
_CONDITIONS = ("CASE WHEN conditions IS NULL OR conditions = '' THEN NULL ELSE "
               "list_transform(list_filter(string_split(conditions, ','), lambda x: regexp_full_match(x, '\\d+')), "
               "lambda x: TRY_CAST(x AS INTEGER)) END")
_TS = 'make_timestamp({col} // 1000)'


def _struct(cols: Sequence[Tuple[str, str]]) -> str:
    return '{' + ','.join(f"'{name}':'{dtype}'" for name, dtype in cols) + '}'


TRADES_SELECT = f"""
    SELECT ticker AS symbol,
           {_TS.format(col='coalesce(participant_timestamp, sip_timestamp)')} AS trade_ts,
           {_TS.format(col='participant_timestamp')} AS participant_ts,
           {_TS.format(col='sip_timestamp')} AS sip_ts,
           sip_timestamp AS sip_ns,
           sequence_number, price, size, exchange AS exchange_id,
           {_CONDITIONS} AS conditions, trf_id, tape, correction
    FROM read_csv({{src}}, {_CSV_DIALECT}, columns={_struct(TRADES_COLUMNS)})
    WHERE ticker IS NOT NULL AND price > 0 AND size > 0
"""

QUOTES_SELECT = f"""
    SELECT ticker AS symbol,
           {_TS.format(col='coalesce(participant_timestamp, sip_timestamp)')} AS quote_ts,
           {_TS.format(col='participant_timestamp')} AS participant_ts,
           {_TS.format(col='sip_timestamp')} AS sip_ts,
           sip_timestamp AS sip_ns,
           sequence_number, bid_price, bid_size, bid_exchange AS bid_exchange_id,
           ask_price, ask_size, ask_exchange AS ask_exchange_id, {_CONDITIONS} AS conditions, tape
    FROM read_csv({{src}}, {_CSV_DIALECT}, columns={_struct(QUOTES_COLUMNS)})
    WHERE ticker IS NOT NULL
"""

_SPEC = {'trades': (TRADES_SELECT, TRADES_COLUMNS), 'quotes': (QUOTES_SELECT, QUOTES_COLUMNS)}


class EmptyConversion(ValueError):
    """The source file produced no rows."""


class UnexpectedHeader(ValueError):
    """The source file's columns are not the ones (or not in the order) this module expects."""


def sql_literal(value) -> str:
    """A single-quoted SQL string literal with embedded quotes doubled. Use it for every path put into a query."""
    return "'" + str(value).replace("'", "''") + "'"


def partition_dir(root, kind: str, d: date) -> Path:
    if kind not in KINDS:
        raise ValueError(f'kind must be one of {KINDS}, got {kind!r}')
    return Path(root) / 'stocks' / kind / f'date={d.isoformat()}'


def parquet_path(root, kind: str, d: date) -> Path:
    return partition_dir(root, kind, d) / PART_NAME


def connect(root, *, threads: int = 4, memory_limit: str = '4GB') -> duckdb.DuckDBPyConnection:
    """A DuckDB connection with a memory cap, UTC session time zone and its own spill directory under ``root``."""
    spill = Path(root) / '_spill' / f'{os.getpid()}-{uuid.uuid4().hex[:8]}'
    spill.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    try:
        con.execute(f'SET threads={int(threads)}')
        con.execute(f'SET memory_limit={sql_literal(memory_limit)}')
        con.execute(f'SET temp_directory={sql_literal(spill)}')
        con.execute("SET TimeZone='UTC'")
        con.execute('SET preserve_insertion_order=false')
    except Exception:
        con.close()
        raise
    return con


def _read_header(src: Path) -> list:
    opener = gzip.open if src.suffix == '.gz' else open
    with opener(src, 'rt') as f:
        return f.readline().rstrip('\r\n').split(',')


def check_header(src, cols: Sequence[Tuple[str, str]]) -> None:
    expected = [name for name, _ in cols]
    got = _read_header(Path(src))
    if got != expected:
        raise UnexpectedHeader(f'unexpected header in {src}: got {got!r}, expected {expected!r}')


def convert(src, kind: str, d: date, root, *, con: Optional[duckdb.DuckDBPyConnection] = None,
            source_key: Optional[str] = None, source_etag: Optional[str] = None) -> int:
    """Convert one day's trades or quotes CSV (``.csv`` or ``.csv.gz``) to Parquet. Returns the rows written.

    The Parquet file is written to a temporary name and renamed into place; the manifest is written last. A failed
    conversion leaves no file behind and an empty partition folder is removed.
    """
    src = Path(src)
    select_sql, cols = _SPEC[kind]
    check_header(src, cols)
    part_dir = partition_dir(root, kind, d)
    final = part_dir / PART_NAME
    tmp = final.with_name(final.name + '.tmp')
    part_dir.mkdir(parents=True, exist_ok=True)
    own = con is None
    con = con or connect(root)
    try:
        # .replace, not .format: the SELECT holds struct literals ({'ticker':'VARCHAR',...}) that str.format would
        # read as fields.
        query = select_sql.replace('{src}', sql_literal(src))
        con.execute(f'COPY ({query}) TO {sql_literal(tmp)} (FORMAT parquet, COMPRESSION zstd)')
        n = con.execute(f'SELECT count(*) FROM read_parquet({sql_literal(tmp)})').fetchone()[0]
        if n == 0:
            raise EmptyConversion(f'{kind} for {d} produced 0 rows from {src} (broken or empty download?)')
        atomic.replace_durably(tmp, final)
        atomic.write_manifest(part_dir, PART_NAME, schema_version=SCHEMA_VERSION, source_key=source_key,
                              source_bytes=src.stat().st_size, source_etag=source_etag,
                              extra={'kind': kind, 'date': d.isoformat()})
        return int(n)
    except BaseException:
        tmp.unlink(missing_ok=True)
        if part_dir.exists() and not any(part_dir.iterdir()):
            part_dir.rmdir()
        raise
    finally:
        if own:
            con.close()


def convert_trades(src, d: date, root, **kw) -> int:
    return convert(src, 'trades', d, root, **kw)


def convert_quotes(src, d: date, root, **kw) -> int:
    return convert(src, 'quotes', d, root, **kw)


def is_complete(root, kind: str, d: date) -> bool:
    return atomic.is_complete(partition_dir(root, kind, d), schema_version=SCHEMA_VERSION)


_DATE_DIR = re.compile(r'^date=\d{4}-\d{2}-\d{2}$')
STALE_SECONDS = 86400


def prune(root, keep_sessions: int) -> int:
    """Keep the newest ``keep_sessions`` complete days of each kind and delete older ones.

    Also removes temporary files and spill folders older than a day, left by a process that was killed. A day
    that is still being written (only a ``.tmp`` file, less than a day old) is never touched. Returns the number of
    folders and files removed.
    """
    if keep_sessions <= 0:
        raise ValueError('keep_sessions must be positive')
    root = Path(root)
    removed = 0
    cutoff = time.time() - STALE_SECONDS
    for kind in KINDS:
        base = root / 'stocks' / kind
        if not base.is_dir():
            continue
        days = [p for p in base.iterdir() if p.is_dir() and _DATE_DIR.match(p.name)]
        for p in days:
            tmp = p / (PART_NAME + '.tmp')
            try:
                stale = tmp.stat().st_mtime < cutoff
            except FileNotFoundError:
                stale = False
            if stale:
                tmp.unlink(missing_ok=True)
                removed += 1
                if not any(p.iterdir()):
                    p.rmdir()
        complete = sorted(p for p in days if p.exists() and (p / PART_NAME).exists())
        for old in complete[:-keep_sessions]:
            shutil.rmtree(old)
            removed += 1
    spill = root / '_spill'
    if spill.is_dir():
        for p in spill.iterdir():
            if p.is_dir() and p.stat().st_mtime < cutoff:
                shutil.rmtree(p)
                removed += 1
    return removed
