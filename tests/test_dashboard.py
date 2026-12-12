from __future__ import annotations

from pathlib import Path

import pytest


def test_dashboard_renders_without_exceptions() -> None:
    testing = pytest.importorskip("streamlit.testing.v1")
    app = testing.AppTest.from_file(
        str(Path(__file__).resolve().parent.parent / "dashboard" / "app.py"),
        default_timeout=180,
    )
    app.run()
    assert not app.exception
    titles = [element.value for element in app.title]
    assert any("Auto-EDA" in title for title in titles)
