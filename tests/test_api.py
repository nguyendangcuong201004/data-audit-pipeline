from __future__ import annotations

import io
from pathlib import Path

import pandas as pd
import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from src.config import TEST_DATABASE_URL
from src.datasets import DatasetWorkspace


@pytest.fixture
def api_client(tmp_path: Path):
    workspace = DatasetWorkspace(tmp_path / "workspace")
    app = create_app(workspace=workspace, database_url=TEST_DATABASE_URL)
    with TestClient(app) as client:
        yield client, workspace


def _csv_bytes() -> bytes:
    frame = pd.DataFrame(
        {
            "id": [1, 2, 3, 4],
            "amount": [10.0, None, 30.0, 40.0],
            "country": ["VN", "VN", "US", "UK"],
            "signup_date": ["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04"],
        }
    )
    buffer = io.BytesIO()
    frame.to_csv(buffer, index=False)
    return buffer.getvalue()


def _upload(client: TestClient) -> str:
    response = client.post(
        "/datasets/upload",
        files={"file": ("sample.csv", _csv_bytes(), "text/csv")},
    )
    assert response.status_code == 201, response.text
    return response.json()["dataset"]["dataset_id"]


def test_legacy_endpoints(api_client) -> None:
    client, _ = api_client
    assert client.get("/health").json() == {"status": "ok"}
    audit = client.post("/run-audit")
    assert audit.status_code == 200
    assert "quality_score" in audit.json()
    profile = client.get("/profile")
    assert profile.status_code == 200
    assert profile.json()["row_count"] == 10
    assert client.get("/anomalies/salary").status_code == 200
    assert client.get("/funnel").status_code == 200
    assert client.get("/funnel/by/segment").status_code == 200
    assert client.get("/experiment/verification").status_code == 200
    assert client.get("/business/segment-value").status_code == 200
    assert client.get("/business/incentive-profitability").status_code == 200
    assert client.get("/anomalies/nope").status_code == 404
    assert client.get("/experiment/nope").status_code == 400


def test_dataset_workflow(api_client) -> None:
    client, workspace = api_client
    dataset_id = _upload(client)
    assert client.get("/datasets").json()["datasets"]
    assert client.get(f"/datasets/{dataset_id}").status_code == 200
    preview = client.get(f"/datasets/{dataset_id}/preview")
    assert preview.status_code == 200
    assert preview.json()["rows"] == 4

    ingest = client.post(f"/datasets/{dataset_id}/ingest", json={})
    assert ingest.status_code == 200, ingest.text
    assert ingest.json()["result"]["rows"] == 4
    assert workspace.get_dataset(dataset_id).prepared_path

    quality = client.post(f"/datasets/{dataset_id}/quality", json={})
    assert quality.status_code == 200
    assert quality.json()["result"]["rows"] == 4

    clean = client.post(
        f"/datasets/{dataset_id}/clean",
        json={
            "cleaning": {
                "missing": {"amount": "median"},
                "duplicates": {"subset": ["id"], "keep": "first"},
            }
        },
    )
    assert clean.status_code == 200, clean.text
    assert clean.json()["result"]["rows_after"] == 4

    profile = client.post(f"/datasets/{dataset_id}/profile")
    assert profile.status_code == 200

    stats = client.post(f"/datasets/{dataset_id}/statistics", json={})
    assert stats.status_code == 200
    assert "amount" in stats.json()["result"]["descriptive"]

    eda = client.post(f"/datasets/{dataset_id}/eda", json={"config": {"sample_size": 50}})
    assert eda.status_code == 200
    assert eda.json()["result"]["overview"]["row_count"] == 4

    report = client.post(
        f"/datasets/{dataset_id}/reports",
        json={"include_optional_profilers": False, "include_interactive": False},
    )
    assert report.status_code == 200, report.text
    run = report.json()
    assert run["status"] == "succeeded"
    assert set(run["result"]["artifacts"]) == {"html", "json", "markdown"}
    run_id = run["run_id"]
    assert client.get(f"/runs/{run_id}").status_code == 200
    assert client.get(f"/datasets/{dataset_id}/runs").json()
    for fmt in ("html", "json", "markdown"):
        download = client.get(f"/runs/{run_id}/reports/{fmt}")
        assert download.status_code == 200
        assert download.content
    assert client.get(f"/runs/{run_id}/reports/pdf").status_code == 400


def test_upload_validation(api_client, monkeypatch) -> None:
    client, _ = api_client
    response = client.post(
        "/datasets/upload",
        files={"file": ("malware.exe", b"MZ", "application/octet-stream")},
    )
    assert response.status_code == 415
    response = client.post(
        "/datasets/upload",
        files={"file": ("empty.csv", b"", "text/csv")},
    )
    assert response.status_code == 400

    import api.main as api_main

    monkeypatch.setattr(api_main, "MAX_UPLOAD_BYTES", 10)
    response = client.post(
        "/datasets/upload",
        files={"file": ("big.csv", b"a,b\n1,2\n3,4\n", "text/csv")},
    )
    assert response.status_code == 400


def test_unknown_dataset_and_invalid_cleaning(api_client) -> None:
    client, _ = api_client
    assert client.get("/datasets/00000000-0000-0000-0000-000000000000").status_code == 404
    dataset_id = _upload(client)
    response = client.post(f"/datasets/{dataset_id}/clean", json={"cleaning": {"unknown_key": 1}})
    assert response.status_code == 400
    assert client.post(f"/datasets/{dataset_id}/statistics", json={"columns": ["nope"]}).status_code == 400


def test_path_traversal_is_rejected(api_client) -> None:
    client, _ = api_client
    assert client.get("/datasets/../../etc/passwd").status_code == 404
    assert client.get("/runs/../../etc/passwd").status_code == 404
