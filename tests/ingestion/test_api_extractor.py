import os
import sys
from types import SimpleNamespace

import pytest
import requests


PROJECT_ROOT = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..", "..")
)
sys.path.insert(0, os.path.join(PROJECT_ROOT, "src", "api_extractor"))
os.environ.setdefault("SOURCE_API_URL", "https://source.invalid")
os.environ.setdefault("RAW_BUCKET", "test-bucket")

import extract as api_extractor


class FakeResponse:
    def __init__(self, status_code, payload, headers=None):
        self.status_code = status_code
        self._payload = payload
        self.headers = headers or {}
        self.content = b'{"data": []}'

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(
                f"HTTP {self.status_code}", response=self
            )


class FakeSession:
    def __init__(self, responses):
        self.responses = iter(responses)
        self.calls = []

    def get(self, url, params, headers, timeout):
        self.calls.append((url, params, headers, timeout))
        return next(self.responses)


def test_retry_delay_honors_retry_after_seconds():
    response = FakeResponse(429, {}, {"Retry-After": "7"})
    assert api_extractor.retry_delay(response, 0) == 7


def test_retry_delay_falls_back_to_bounded_backoff(monkeypatch):
    monkeypatch.setattr(api_extractor.random, "uniform", lambda low, high: high)
    assert api_extractor.retry_delay(None, 3) == 8
    assert api_extractor.retry_delay(None, 10) == 60


def test_fetch_page_retries_503_and_returns_success(monkeypatch):
    session = FakeSession([
        FakeResponse(503, {}, {"Retry-After": "0"}),
        FakeResponse(200, {"data": [{"order_id": "O1"}]})
    ])
    sleeps = []
    monkeypatch.setattr(api_extractor.time, "sleep", sleeps.append)
    auth = SimpleNamespace(get_token=lambda force=False: "test-token")
    limiter = SimpleNamespace(wait=lambda: None)

    response, retries = api_extractor.fetch_page(
        session, auth, limiter, "orders", 0, "start", "end"
    )

    assert response.status_code == 200
    assert retries == 1
    assert len(session.calls) == 2
    assert sleeps == [0]


def test_fetch_page_stops_after_bounded_retries(monkeypatch):
    session = FakeSession([
        FakeResponse(503, {}, {"Retry-After": "0"}),
        FakeResponse(503, {}, {"Retry-After": "0"}),
    ])
    monkeypatch.setattr(api_extractor, "MAX_RETRIES", 1)
    monkeypatch.setattr(api_extractor.time, "sleep", lambda _: None)
    auth = SimpleNamespace(get_token=lambda force=False: "test-token")
    limiter = SimpleNamespace(wait=lambda: None)

    with pytest.raises(requests.HTTPError):
        api_extractor.fetch_page(
            session, auth, limiter, "orders", 0, "start", "end"
        )

    assert len(session.calls) == 2


def test_get_records_accepts_supported_envelopes():
    assert api_extractor.get_records({"data": [{"id": 1}]}) == [{"id": 1}]
    assert api_extractor.get_records({"results": {"records": [{"id": 2}]}}) == [{"id": 2}]


def test_get_records_rejects_unknown_shape():
    with pytest.raises(ValueError, match="Unsupported response structure"):
        api_extractor.get_records({"items": []})
