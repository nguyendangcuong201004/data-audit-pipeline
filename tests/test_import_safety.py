from __future__ import annotations

from pathlib import Path

import pytest

from src import db


def test_import_has_no_filesystem_side_effects(tmp_path: Path) -> None:
    import subprocess
    import sys

    outputs = tmp_path / "outputs-not-created"
    workspace = tmp_path / "workspace-not-created"
    code = "import src.config; print(src.config.OUTPUTS_DIR); print(src.config.WORKSPACE_DIR)"
    result = subprocess.run(
        [sys.executable, "-c", code],
        cwd=Path(__file__).resolve().parent.parent,
        env={
            "PATH": "/usr/bin:/bin:/usr/local/bin",
            "OUTPUTS_DIR": str(outputs),
            "WORKSPACE_DIR": str(workspace),
            "PYTHONPATH": str(Path(__file__).resolve().parent.parent),
        },
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
    assert not outputs.exists()
    assert not workspace.exists()
