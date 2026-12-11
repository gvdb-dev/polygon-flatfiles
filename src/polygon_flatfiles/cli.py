"""Command line: download one or more sessions and convert them.

    polygon-flatfiles stock-trades   --date 2026-12-10 --out ./data
    polygon-flatfiles stock-quotes   --start 2026-12-01 --end 2026-12-10 --out ./data
    polygon-flatfiles options-trades --date 2026-12-10 --out ./data
    polygon-flatfiles convert stock-trades ./2026-12-10.csv.gz --date 2026-12-10 --out ./data
    polygon-flatfiles prune --out ./data --keep 60

Credentials come from POLYGON_S3_ACCESS_KEY and POLYGON_S3_SECRET_KEY. Days that are already complete are skipped
unless --rewrite is given. Days whose file is not published yet are skipped with a message.
"""
from __future__ import annotations

import argparse
import sys
from datetime import date
from pathlib import Path

from . import atomic, calendar, options, s3, stocks

DATASETS = {
    'stock-trades': (s3.STOCKS_TRADES, lambda src, d, root, **kw: stocks.convert(src, 'trades', d, root, **kw),
                     lambda root, d: stocks.is_complete(root, 'trades', d)),
    'stock-quotes': (s3.STOCKS_QUOTES, lambda src, d, root, **kw: stocks.convert(src, 'quotes', d, root, **kw),
                     lambda root, d: stocks.is_complete(root, 'quotes', d)),
    'options-trades': (s3.OPTIONS_TRADES, options.convert_trades, options.is_complete),
}


def _days(args) -> list:
    if args.date:
        return [date.fromisoformat(args.date)]
    if not (args.start and args.end):
        sys.exit('give --date, or --start and --end')
    return list(calendar.trading_days(date.fromisoformat(args.start), date.fromisoformat(args.end)))


def _fetch(args) -> int:
    prefix, convert, complete = DATASETS[args.dataset]
    root = Path(args.out)
    incoming = root / '_incoming'
    client = s3.make_client()
    failed = 0
    for d in _days(args):
        if not args.rewrite and complete(root, d):
            print(f'{d}: already complete, skipped')
            continue
        key = s3.flat_file_key(prefix, d)
        info = s3.object_info(client, key)
        if info is None:
            print(f'{d}: {key} not published yet, skipped')
            continue
        # Room for the download and roughly the same again for the Parquet output.
        atomic.ensure_room(root, 2 * info['size'], reserve_bytes=args.reserve_gb * 10**9)
        local = incoming / Path(key).name
        try:
            s3.download(client, key, local, log=print)
            n = convert(local, d, root, source_key=key, source_etag=info['etag'])
            print(f'{d}: {n:,} rows')
        except Exception as e:  # keep going with the other days, report at the end
            failed += 1
            print(f'{d}: FAILED: {type(e).__name__}: {e}', file=sys.stderr)
        finally:
            if not args.keep_download:
                local.unlink(missing_ok=True)
    return 1 if failed else 0


def _convert(args) -> int:
    _, convert, _ = DATASETS[args.dataset]
    n = convert(Path(args.file), date.fromisoformat(args.date), Path(args.out))
    print(f'{n:,} rows')
    return 0


def _prune(args) -> int:
    print(f'removed {stocks.prune(args.out, args.keep)}')
    return 0


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog='polygon-flatfiles', description=__doc__.split('\n\n')[0])
    sub = p.add_subparsers(dest='cmd', required=True)
    for name in DATASETS:
        f = sub.add_parser(name, help=f'download and convert {name}')
        f.add_argument('--date')
        f.add_argument('--start')
        f.add_argument('--end')
        f.add_argument('--out', required=True)
        f.add_argument('--rewrite', action='store_true')
        f.add_argument('--keep-download', action='store_true')
        f.add_argument('--reserve-gb', type=float, default=1.0, help='free space to leave untouched (default 1)')
        f.set_defaults(func=_fetch, dataset=name)
    c = sub.add_parser('convert', help='convert a file you already have')
    c.add_argument('dataset', choices=sorted(DATASETS))
    c.add_argument('file')
    c.add_argument('--date', required=True)
    c.add_argument('--out', required=True)
    c.set_defaults(func=_convert)
    r = sub.add_parser('prune', help='keep only the newest N days of stock trades and quotes')
    r.add_argument('--out', required=True)
    r.add_argument('--keep', type=int, required=True)
    r.set_defaults(func=_prune)
    args = p.parse_args(argv)
    return args.func(args)


if __name__ == '__main__':
    sys.exit(main())
