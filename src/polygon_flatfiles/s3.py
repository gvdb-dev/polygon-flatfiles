"""Flat-file keys, the S3 client, and a download that never leaves a partial file behind.

    key = flat_file_key(STOCKS_TRADES, date(2026, 12, 10))   # us_stocks_sip/trades_v1/2026/12/2026-12-10.csv.gz
    s3 = make_client()                                        # credentials from POLYGON_S3_ACCESS_KEY / _SECRET_KEY
    if object_exists(s3, key):
        download(s3, key, Path('raw/2026-12-10.csv.gz'))

boto3 is imported only when make_client builds a real client, so anything with ``list_objects_v2`` and
``get_object`` can stand in for it (the tests use a small fake).
"""
from __future__ import annotations

import os
import time
from datetime import date
from pathlib import Path
from typing import Callable, Optional

S3_ENDPOINT = 'https://files.polygon.io'
S3_BUCKET = 'flatfiles'

STOCKS_TRADES = 'us_stocks_sip/trades_v1'
STOCKS_QUOTES = 'us_stocks_sip/quotes_v1'
STOCKS_MINUTE = 'us_stocks_sip/minute_aggs_v1'
STOCKS_DAY = 'us_stocks_sip/day_aggs_v1'
OPTIONS_TRADES = 'us_options_opra/trades_v1'
OPTIONS_QUOTES = 'us_options_opra/quotes_v1'
OPTIONS_MINUTE = 'us_options_opra/minute_aggs_v1'
OPTIONS_DAY = 'us_options_opra/day_aggs_v1'

DOWNLOAD_TRIES = 3
RETRY_WAIT_S = 30.0
CHUNK_BYTES = 8 * 1024 * 1024


def flat_file_key(prefix: str, session_date: date) -> str:
    """'<prefix>/YYYY/MM/YYYY-MM-DD.csv.gz', the layout every daily flat file uses."""
    return f'{prefix}/{session_date.year}/{session_date.month:02d}/{session_date.isoformat()}.csv.gz'


def make_client(access_key: Optional[str] = None, secret_key: Optional[str] = None,
                factory: Optional[Callable] = None):
    """An S3 client pointed at the flat-file endpoint.

    Keys default to the POLYGON_S3_ACCESS_KEY and POLYGON_S3_SECRET_KEY environment variables. ``factory`` defaults
    to ``boto3.client``.
    """
    if factory is None:
        import boto3
        factory = boto3.client
    kw = dict(
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=access_key if access_key is not None else os.getenv('POLYGON_S3_ACCESS_KEY'),
        aws_secret_access_key=secret_key if secret_key is not None else os.getenv('POLYGON_S3_SECRET_KEY'),
    )
    try:
        from botocore.config import Config
        kw['config'] = Config(signature_version='s3v4', retries={'max_attempts': 3, 'mode': 'standard'})
    except ImportError:
        pass
    return factory('s3', **kw)


def object_exists(client, key: str, bucket: str = S3_BUCKET) -> bool:
    """True when the file has been published.

    Uses list_objects_v2 because head_object is refused (403) on this endpoint.
    """
    resp = client.list_objects_v2(Bucket=bucket, Prefix=key, MaxKeys=1)
    return any(o.get('Key') == key for o in resp.get('Contents', [])) or (
        'Contents' not in resp and resp.get('KeyCount', 0) > 0)


def object_info(client, key: str, bucket: str = S3_BUCKET) -> Optional[dict]:
    """{'size': bytes, 'etag': str} for a published file, else None."""
    resp = client.list_objects_v2(Bucket=bucket, Prefix=key, MaxKeys=1)
    for o in resp.get('Contents', []):
        if o.get('Key') == key:
            return {'size': int(o.get('Size', 0)), 'etag': str(o.get('ETag', '')).strip('"') or None}
    return None


def download(client, key: str, dest, *, bucket: str = S3_BUCKET, tries: int = DOWNLOAD_TRIES,
             wait_s: float = RETRY_WAIT_S, sleep: Callable[[float], None] = time.sleep,
             log: Optional[Callable[[str], None]] = None, reuse_existing: bool = True) -> Path:
    """Stream ``key`` to ``dest`` through ``dest.part`` and a rename, so ``dest`` only ever exists complete.

    Retries ``tries`` times, ``wait_s`` apart, and re-raises the last error. An interrupt (Ctrl-C) removes the
    ``.part`` file and is not retried. With ``reuse_existing`` a non-empty ``dest`` is returned without downloading.
    """
    dest = Path(dest)
    if reuse_existing and dest.exists() and dest.stat().st_size > 0:
        return dest
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(dest.name + '.part')
    for attempt in range(1, tries + 1):
        try:
            body = client.get_object(Bucket=bucket, Key=key)['Body']
            with open(tmp, 'wb') as f:
                for chunk in body.iter_chunks(chunk_size=CHUNK_BYTES):
                    f.write(chunk)
            os.replace(tmp, dest)
            return dest
        except BaseException as e:
            tmp.unlink(missing_ok=True)
            if not isinstance(e, Exception) or attempt == tries:
                raise
            if log is not None:
                log(f'download of {key} failed (attempt {attempt} of {tries}): {type(e).__name__}: {e}')
            sleep(wait_s)
    raise AssertionError('unreachable')


def window_start_to_ns(values):
    """Minute-aggregate ``window_start`` values as epoch nanoseconds, whatever unit the file used.

    The files are documented as nanoseconds, but at least one older options file is in milliseconds. The unit is
    read from each value's size: below 1e11 seconds, below 1e14 milliseconds, below 1e17 microseconds, otherwise
    nanoseconds.
    """
    import numpy as np

    v = np.asarray(values, dtype='int64')
    return np.where(v < 10**11, v * 10**9,
           np.where(v < 10**14, v * 10**6,
           np.where(v < 10**17, v * 10**3, v)))
