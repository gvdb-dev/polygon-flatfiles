import gzip
from datetime import date, datetime, time, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

ET = ZoneInfo('America/New_York')
DAY = date(2026, 12, 10)


def ns(d: date, hhmm: str, extra_ns: int = 0) -> int:
    h, m = map(int, hhmm.split(':'))
    t = datetime.combine(d, time(h, m), ET).astimezone(timezone.utc)
    return int(t.timestamp()) * 10**9 + extra_ns


def write_gz(path: Path, lines) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, 'wt', newline='') as f:
        f.write('\n'.join(lines) + '\n')
    return path


TRADES_HEADER = ('ticker,conditions,correction,exchange,id,participant_timestamp,price,sequence_number,'
                 'sip_timestamp,size,tape,trf_id,trf_timestamp')
QUOTES_HEADER = ('ticker,ask_exchange,ask_price,ask_size,bid_exchange,bid_price,bid_size,conditions,indicators,'
                 'participant_timestamp,sequence_number,sip_timestamp,tape,trf_timestamp')
OPTIONS_HEADER = 'ticker,conditions,correction,exchange,id,participant_timestamp,price,sip_timestamp,size'


@pytest.fixture
def stock_trades(tmp_path):
    t1, t2 = ns(DAY, '09:30', 123_456_789), ns(DAY, '10:00')
    return write_gz(tmp_path / 'in' / 'trades.csv.gz', [
        TRADES_HEADER,
        f'AAPL,"12,37",0,4,1,{t1},190.5,10,{t1},100,3,,',
        f'AAPL,,0,11,2,,190.6,11,{t2},50,3,,',
        f'MSFT,"14,-3, 37",0,4,3,{t2},410.0,12,{t2},10,3,201,{t2}',
        f'ZERO,,0,4,4,{t2},0,13,{t2},10,3,,',          # price 0: dropped
    ])


@pytest.fixture
def stock_quotes(tmp_path):
    t1 = ns(DAY, '09:31')
    # The first rows have no quoted field at all, so a sniffer would pick "no quote" and fail on the last row.
    rows = [QUOTES_HEADER] + [f'AAPL,11,190.6,2,12,190.5,3,1,,{t1},{i},{t1},3,' for i in range(50)]
    rows.append(f'AAPL,11,190.6,2,12,190.5,3,"1,82",,{t1},99,{t1},3,')
    return write_gz(tmp_path / 'in' / 'quotes.csv.gz', rows)


@pytest.fixture
def options_trades(tmp_path):
    return write_gz(tmp_path / 'in' / 'opra.csv.gz', [
        OPTIONS_HEADER,
        f'O:NVDA270319P00185000,209,0,302,1,,2.5,{ns(DAY, "10:00")},3',
        f'O:AAPL261218C00200000,,0,303,2,,1.25,{ns(DAY, "15:59")},10',
        f'O:AAPL261218C00200000,"209,219",,303,3,,1.30,{ns(DAY, "09:00")},5',
        f'O:AAPL261218C00200000,,0,303,4,,1.35,{ns(DAY, "16:05")},1',
        f'O:MOD1261218C00030000,,0,300,5,,0.40,{ns(DAY, "16:30")},2',
        f'GARBAGE,,0,300,6,,0.10,{ns(DAY, "11:00")},1',
    ])
