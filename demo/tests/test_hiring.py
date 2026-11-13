from decimal import Decimal
import json

import pytest

from demo.hiring import run
from demo.hiring.export import export_report
from demo.api.app import create_app
from fastapi.testclient import TestClient
import httpx


@pytest.mark.parametrize(
    "amount", ["NaN", "Infinity", "-1", "10000.01", "1.001", "bad"]
)
def test_amount_rejects_unbounded_or_inexact_input(amount):
    with pytest.raises(ValueError):
        run.amount_value(amount)


def test_offline_export_labels_recording_and_escapes_database_text(tmp_path):
    evidence = run.Evidence(tmp_path / "recording", Decimal("80"))
    evidence.step("SQL Server", "</h2><script>alert(1)</script>", decision="refuse")
    rendered = export_report(evidence.data)
    assert "RECORDED EVIDENCE — NO LIVE DATABASE CONNECTION" in rendered
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in rendered
    assert "<script>alert(1)</script>" not in rendered


def test_report_failure_is_retained_without_driver_secrets(tmp_path, monkeypatch):
    def fail(*args):
        raise ConnectionError("password=must-not-appear")

    monkeypatch.setattr(run, "postgres_demo", fail)
    out = tmp_path / "evidence"
    assert run.main(["--output", str(out)]) == 1
    raw = (out / "report.json").read_text()
    report = json.loads(raw)
    assert report["status"] == "failed"
    assert report["error_type"] == "ConnectionError"
    assert "must-not-appear" not in raw
    assert report["finished_at"]


def test_evidence_is_not_silently_overwritten(tmp_path):
    out = tmp_path / "evidence"
    evidence = run.Evidence(out, Decimal("140.00"))
    evidence.step("SQL Server", "Refused", cached_value=None)
    with pytest.raises(FileExistsError):
        run.Evidence(out, Decimal("150.00"))
    report = json.loads((out / "report.json").read_text())
    assert report["steps"][0]["cached_value"] is None
    assert "replay" in report["capture"]["sqlserver"]


def test_presenter_required_and_missing_proxy_fails_closed(monkeypatch):
    monkeypatch.delenv("SMPLCACHE_DEMO_PROXY_TOKEN", raising=False)
    monkeypatch.delenv("SMPLCACHE_DEMO_PRESENTER_TOKEN", raising=False)
    with TestClient(create_app()) as client:
        payload = {"action": "start", "id": "1234567890abcdef"}
        assert client.post("/api/hiring", json=payload).status_code == 401
        assert client.get("/api/hiring").status_code == 503
        response = client.get("/hiring/")
        assert response.status_code == 200
        assert "script-src 'self'" in response.headers["content-security-policy"]
        assert "not native SQL Server CDC" in response.text


def test_proxy_caches_reads_and_uses_separate_server_credential(monkeypatch):
    monkeypatch.setenv("SMPLCACHE_DEMO_PROXY_TOKEN", "proxy-only")
    monkeypatch.setenv("SMPLCACHE_DEMO_PRESENTER_TOKEN", "presenter-only")
    requests = []

    def handler(request):
        requests.append(request)
        assert request.headers["authorization"] == "Bearer proxy-only"
        assert request.url.host == "smplcache-ci-controller.vercel.app"
        if request.method == "POST":
            return httpx.Response(202, json={"accepted": True})
        return httpx.Response(200, json={"state": "offline", "report": None})

    original = httpx.AsyncClient
    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        lambda **kw: original(transport=httpx.MockTransport(handler), **kw),
    )
    with TestClient(create_app()) as client:
        for _ in range(2):
            assert client.get("/api/hiring").json()["state"] == "offline"
        assert len(requests) == 1
        payload = {"action": "start", "id": "1234567890abcdef", "amount": "140.25"}
        assert (
            client.post(
                "/api/hiring", json=payload, headers={"Authorization": "Bearer wrong"}
            ).status_code
            == 401
        )
        assert len(requests) == 1
        assert (
            client.post(
                "/api/hiring",
                json=payload,
                headers={"Authorization": "Bearer presenter-only"},
            ).status_code
            == 202
        )
        assert "presenter-only" not in requests[-1].content.decode()
        assert (
            client.post(
                "/api/hiring", json={**payload, "amount": "1; DROP TABLE"}
            ).status_code
            == 422
        )


def test_proxy_does_not_publish_upstream_error_or_follow_redirect(monkeypatch):
    monkeypatch.setenv("SMPLCACHE_DEMO_PROXY_TOKEN", "proxy-only")
    original = httpx.AsyncClient
    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        lambda **kw: original(
            transport=httpx.MockTransport(
                lambda request: httpx.Response(500, text="secret upstream diagnostic")
            ),
            **kw,
        ),
    )
    with TestClient(create_app()) as client:
        response = client.get("/api/hiring")
        assert response.status_code == 503
        assert "secret" not in response.text
