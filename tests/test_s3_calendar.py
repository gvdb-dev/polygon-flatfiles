from datetime import date

import pytest

from polygon_flatfiles import calendar, s3


class Body:
    def __init__(self, data: bytes, fail_after: int = -1):
        self.data, self.fail_after = data, fail_after

    def iter_chunks(self, chunk_size):
        for i in range(0, len(self.data), 4):
            if i == self.fail_after:
                raise ConnectionError('reset')
            yield self.data[i:i + 4]


class FakeS3:
    def __init__(self, objects, failures=0):
        self.objects, self.failures, self.calls = objects, failures, 0

    def list_objects_v2(self, Bucket, Prefix, MaxKeys):
        hits = [{'Key': k, 'Size': len(v), 'ETag': '"abc"'} for k, v in self.objects.items() if k.startswith(Prefix)]
        return {'KeyCount': len(hits), **({'Contents': hits} if hits else {})}

    def get_object(self, Bucket, Key):
        self.calls += 1
        fail = 4 if self.calls <= self.failures else -1
        return {'Body': Body(self.objects[Key], fail)}


def test_key_layout():
    assert s3.flat_file_key(s3.OPTIONS_TRADES, date(2026, 3, 5)) == \
        'us_options_opra/trades_v1/2026/03/2026-03-05.csv.gz'


def test_object_info():
    fake = FakeS3({'a/2026-12-10.csv.gz': b'1234'})
    assert s3.object_exists(fake, 'a/2026-12-10.csv.gz')
    assert s3.object_info(fake, 'a/2026-12-10.csv.gz') == {'size': 4, 'etag': 'abc'}
    assert s3.object_info(fake, 'a/2026-12-11.csv.gz') is None


def test_download_retries_and_leaves_no_part(tmp_path):
    fake = FakeS3({'k': b'0123456789'}, failures=2)
    dest = s3.download(fake, 'k', tmp_path / 'f.csv.gz', sleep=lambda s: None)
    assert dest.read_bytes() == b'0123456789'
    assert fake.calls == 3
    assert not (tmp_path / 'f.csv.gz.part').exists()


def test_download_gives_up(tmp_path):
    fake = FakeS3({'k': b'0123456789'}, failures=5)
    with pytest.raises(ConnectionError):
        s3.download(fake, 'k', tmp_path / 'f.csv.gz', tries=2, sleep=lambda s: None)
    assert list(tmp_path.iterdir()) == []


def test_window_start_units():
    out = s3.window_start_to_ns([1_700_000_000, 1_700_000_000_000, 1_700_000_000_000_000, 1_700_000_000_000_000_000])
    assert set(out.tolist()) == {1_700_000_000_000_000_000}


@pytest.mark.parametrize('d,trading,early', [
    (date(2026, 11, 26), False, False),   # Thanksgiving
    (date(2026, 11, 27), True, True),
    (date(2026, 12, 24), True, True),     # Thursday
    (date(2026, 12, 25), False, False),
    (date(2026, 7, 3), False, False),     # Friday: observed Independence Day
    (date(2026, 4, 3), False, False),     # Good Friday
    (date(2026, 6, 19), False, False),    # Juneteenth
    (date(2025, 1, 9), False, False),     # day of mourning
    (date(2022, 12, 30), True, False),    # New Year's Day 2023 is a Sunday: observed Jan 2, not Dec 30
])
def test_calendar(d, trading, early):
    assert calendar.is_trading_day(d) is trading
    assert calendar.is_early_close(d) is early


def test_effective_close():
    assert calendar.effective_close(date(2026, 11, 27)).hour == 13
    assert calendar.effective_close(date(2026, 12, 10)).hour == 16
    assert calendar.previous_trading_day(date(2026, 11, 27)) == date(2026, 11, 25)
