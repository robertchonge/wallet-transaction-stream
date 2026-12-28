import pytest

from walletstream.dlq import build_dlq_payload
from walletstream.retry import retry


def test_retry_succeeds_after_transient_failures_and_backs_off():
    calls, delays = [], []

    def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise ConnectionError("not ready")
        return "ok"

    assert retry(flaky, attempts=5, base_delay=0.5, factor=2, sleep=delays.append) == "ok"
    assert delays == [0.5, 1.0]


def test_retry_gives_up_after_the_last_attempt():
    delays = []

    def always_fails():
        raise ConnectionError("down")

    with pytest.raises(ConnectionError):
        retry(always_fails, attempts=3, sleep=delays.append)
    assert len(delays) == 2


def test_retry_does_not_catch_unlisted_exceptions():
    def bug():
        raise ValueError("bug")

    with pytest.raises(ValueError):
        retry(bug, exceptions=(ConnectionError,), sleep=lambda _: None)


def test_dlq_payload_keeps_origin_and_reasons():
    payload = build_dlq_payload(b"{bad", ["payload is not valid JSON"], "transactions", 2, 41)
    assert payload["source"] == {"topic": "transactions", "partition": 2, "offset": 41}
    assert payload["errors"] == ["payload is not valid JSON"]
    assert payload["raw"] == "{bad"
    assert "failed_at" in payload
