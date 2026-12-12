from __future__ import annotations

from pathlib import Path

import pytest

from src import db, pipeline, report


def test_legacy_pipeline_without_database(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(report, "OUTPUTS_DIR", tmp_path)
    result = pipeline.run_pipeline(persist_to_db=False)
    assert result["persistence"] == {"requested": False, "status": "skipped"}
    assert Path(result["report_path"]).exists()
    assert result["quality"]["quality_score"] > 0
    assert "funnel_overall" in result["product"]


def test_persistence_failure_is_recorded(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(report, "OUTPUTS_DIR", tmp_path)
    monkeypatch.setattr(db, "DATABASE_URL", "sqlite:///:memory:")
    result = pipeline.run_pipeline(persist_to_db=True, strict_db=False)
    assert result["persistence"]["status"] == "failed"
    assert result["persistence"]["error"]


def test_strict_persistence_failure_raises(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(report, "OUTPUTS_DIR", tmp_path)
    monkeypatch.setattr(db, "DATABASE_URL", "sqlite:///:memory:")
    with pytest.raises(db.DatabaseError):
        pipeline.run_pipeline(persist_to_db=True, strict_db=True)
