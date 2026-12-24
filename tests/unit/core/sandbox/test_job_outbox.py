"""``job_outbox.publish``, the one writer of a job's outbox: one record a line,
its kind first, refusing what the server could not read back."""

from __future__ import annotations

import json

import pytest

from harness.core.sandbox.jobs import job_outbox
from harness.core.sandbox.jobs.job_outbox import KIND_KEY, OUTBOX_FILE_ENV


@pytest.fixture
def outbox_file(tmp_path, monkeypatch):
    path = tmp_path / "outbox"
    monkeypatch.setenv(OUTBOX_FILE_ENV, str(path))
    return path


def test_publish_appends_one_line_each_kind_first(outbox_file):
    job_outbox.publish("note", {"text": "a\nb", "n": 1})
    job_outbox.publish("note")

    lines = outbox_file.read_text(encoding="utf-8").split("\n")
    assert lines == ['{"kind":"note","text":"a\\nb","n":1}', '{"kind":"note"}', ""]


def test_publish_refuses_what_the_server_could_not_route(outbox_file, monkeypatch):
    with pytest.raises(ValueError, match="non-empty string"):
        job_outbox.publish("", {})
    with pytest.raises(ValueError, match="'other', not 'note'"):
        job_outbox.publish("note", {"kind": "other"})
    with pytest.raises(ValueError):
        job_outbox.publish("note", {"x": float("nan")})
    with pytest.raises(TypeError, match="a dict, not list"):
        job_outbox.publish("note", [1])  # type: ignore[arg-type]
    assert not outbox_file.exists()
    # A record naming its own kind the same is taken as written.
    job_outbox.publish("note", {"kind": "note", "x": 1})
    assert outbox_file.read_text() == '{"kind":"note","x":1}\n'
    monkeypatch.delenv(OUTBOX_FILE_ENV)
    with pytest.raises(RuntimeError, match="ExecuteCode and Bash"):
        job_outbox.publish("note", {})


def test_chartkits_layers_share_the_outbox_naming_no_kind(outbox_file, monkeypatch):
    """chartkit appends its layers to the same file, under the chart name the
    server sets for it, naming no kind, so every server reads them as layers;
    a layer a job's code publishes here under the chart-layer kind reads the
    same."""
    import pandas as pd

    from chartkit import Chart
    from chartkit.protocol import CHART_FILE_ENV, OUTBOX_KIND
    from chartkit.schema import parse_layer

    monkeypatch.setenv(CHART_FILE_ENV, str(outbox_file))
    idx = pd.bdate_range("2026-01-02", periods=30)
    bars = pd.DataFrame(
        {"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 1e6}, index=idx
    )
    chart = Chart(bars, "NVDA", title="x")
    chart.level(1.5)
    layer = chart.publish()
    job_outbox.publish(OUTBOX_KIND, layer)

    bare, typed = outbox_file.read_text().splitlines()
    assert json.loads(bare) == layer
    assert json.loads(typed) == {KIND_KEY: OUTBOX_KIND, **layer}
    assert parse_layer(typed) == parse_layer(bare)
