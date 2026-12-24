"""Tests for the end of an attempt's log, as go/internal/logs/tail_test.go."""

import logging
import re

import pytest

from mapreduce_reloaded.logs import Tail


@pytest.fixture
def base(caplog):
    caplog.set_level(logging.INFO, "mapreduce_reloaded.test")
    return logging.getLogger("mapreduce_reloaded.test")


def test_tail(base, caplog):
    """A tail keeps what goes through its logger, which still reaches the one
    it was made from."""
    tail = Tail(200)
    assert tail.text() == ""
    log = tail.logger(base)
    log.warning("two %s", "words")
    log.debug("quiet")
    assert [r.getMessage() for r in caplog.records] == ["two words"]
    assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z WARN two words\n", tail.text()), (
        tail.text()
    )
    base.info("not the attempt's")
    assert "attempt" not in tail.text()


def test_tail_is_bounded(base):
    """It holds whole lines, unless the last alone is too long."""
    tail = Tail(200)
    log = tail.logger(base)
    for _ in range(100):
        log.info("line")
    log.info("last\nof it")
    text = tail.text()
    assert 100 < len(text) <= 200 and text.startswith("20") and text.endswith("last\nof it\n")
    log.info("é" * 200)
    text = tail.text()
    assert 190 < len(text.encode()) <= 200 and text.endswith("é\n")
