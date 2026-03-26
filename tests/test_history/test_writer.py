import json

import pytest

from opendrip.history.writer import append_execution, read_history


@pytest.fixture
def history_file(tmp_path, monkeypatch):
    path = tmp_path / "history.jsonl"
    monkeypatch.setattr("opendrip.history.writer.settings.history_file", str(path))
    return path


def test_append_execution(history_file):
    record = {"schedule": "test-btc", "status": "success"}
    append_execution(record)

    lines = history_file.read_text().strip().split("\n")
    assert len(lines) == 1

    data = json.loads(lines[0])
    assert data["schedule"] == "test-btc"
    assert data["status"] == "success"
    assert "logged_at" in data


def test_append_multiple(history_file):
    append_execution({"schedule": "s1", "status": "success"})
    append_execution({"schedule": "s2", "status": "failed"})

    lines = history_file.read_text().strip().split("\n")
    assert len(lines) == 2


def test_read_history_empty(history_file):
    result = read_history()
    assert result == []


def test_read_history(history_file):
    append_execution({"schedule": "s1", "status": "success"})
    append_execution({"schedule": "s2", "status": "failed"})

    result = read_history(limit=50)

    assert len(result) == 2
    # Most recent first
    assert result[0]["schedule"] == "s2"
    assert result[1]["schedule"] == "s1"


def test_read_history_limit(history_file):
    for i in range(10):
        append_execution({"schedule": f"s{i}", "status": "success"})

    result = read_history(limit=3)
    assert len(result) == 3


def test_creates_parent_directory(tmp_path, monkeypatch):
    path = tmp_path / "subdir" / "history.jsonl"
    monkeypatch.setattr("opendrip.history.writer.settings.history_file", str(path))

    append_execution({"schedule": "test", "status": "success"})

    assert path.exists()
