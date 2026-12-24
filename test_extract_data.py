import gzip
from datetime import datetime
from pathlib import Path

import httpx
import polars as pl
import pytest

from extract_data import retrieve_data


def test_retrieve_data_parses_gzipped_ndjson(monkeypatch):
    fake_ndjson = (
        b'{"id": "101", "type": "PushEvent", "public": true, "created_at": "2026-01-01T00:15:00Z"}\n'
        b'{"id": "102", "type": "WatchEvent", "public": true, "created_at": "2026-01-01T00:45:00Z"}\n'
    )
    compressed_payload = gzip.compress(fake_ndjson)

    class MockStreamResponse:
        def raise_for_status(self):
            return None

        def iter_raw(self, chunk_size=1024):
            yield compressed_payload

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    monkeypatch.setattr(httpx.Client, "stream", lambda *args, **kwargs: MockStreamResponse())

    parquet_path = retrieve_data(datetime(2026, 1, 1, 0), datetime(2026, 1, 1, 1))

    assert isinstance(parquet_path, Path)
    try:
        df = pl.read_parquet(parquet_path)
        assert df.shape[0] == 2
        assert df["id"].to_list() == ["101", "102"]
        assert df["type"].to_list() == ["PushEvent", "WatchEvent"]
    finally:
        parquet_path.unlink(missing_ok=True)


def test_retrieve_data_separates_hourly_archives_without_trailing_newlines(monkeypatch):
    payloads = iter(
        [
            gzip.compress(
                b'{"id": "101", "type": "PushEvent", "public": true, "created_at": "2026-01-01T00:15:00Z"}'
            ),
            gzip.compress(
                b'{"id": "102", "type": "WatchEvent", "public": true, "created_at": "2026-01-01T01:15:00Z"}'
            ),
        ]
    )

    class MockStreamResponse:
        def __init__(self, compressed_payload):
            self.compressed_payload = compressed_payload

        def raise_for_status(self):
            return None

        def iter_raw(self, chunk_size=1024):
            yield self.compressed_payload

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    monkeypatch.setattr(
        httpx.Client,
        "stream",
        lambda *args, **kwargs: MockStreamResponse(next(payloads)),
    )

    parquet_path = retrieve_data(datetime(2026, 1, 1, 0), datetime(2026, 1, 1, 2))

    assert isinstance(parquet_path, Path)
    try:
        df = pl.read_parquet(parquet_path)
        assert df["id"].to_list() == ["101", "102"]
    finally:
        parquet_path.unlink(missing_ok=True)


def test_retrieve_data_returns_none_on_missing_hours(monkeypatch):
    class Mock404Response:
        def raise_for_status(self):
            request = httpx.Request("GET", "https://gharchive.org")
            response = httpx.Response(404, request=request)
            raise httpx.HTTPStatusError("Not Found", request=request, response=response)

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    monkeypatch.setattr(httpx.Client, "stream", lambda *args, **kwargs: Mock404Response())

    result = retrieve_data(datetime(2026, 1, 1, 0), datetime(2026, 1, 1, 1))
    assert result is None


def test_retrieve_data_propagates_server_errors(monkeypatch):
    class Mock500Response:
        def raise_for_status(self):
            request = httpx.Request("GET", "https://data.gharchive.org/2026-01-01-0.json.gz")
            response = httpx.Response(500, request=request)
            raise httpx.HTTPStatusError("Server error", request=request, response=response)

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    monkeypatch.setattr(httpx.Client, "stream", lambda *args, **kwargs: Mock500Response())

    with pytest.raises(httpx.HTTPStatusError):
        retrieve_data(datetime(2026, 1, 1, 0), datetime(2026, 1, 1, 1))
