from __future__ import annotations

import json
import threading
from pathlib import Path
from typing import Any

import pytest

from tablassert import extras, webui
from tablassert.cli import APP
from tablassert.errors import MissingExtraError


def _sample_payload(data_path: Path) -> webui.WebUIBuildRequest:
    return webui.WebUIBuildRequest.model_validate(
        {
            "source": {"kind": "text", "local": str(data_path), "url": ["https://example.org/data.tsv"], "delimiter": "\t", "row_slice_start": 1},
            "statement": {
                "subject_column": "A",
                "subject_prioritize": "Gene",
                "predicate": "associated_with",
                "object_column": "B",
                "object_prioritize": "Disease",
            },
            "provenance": {"repo": "PMID", "publication": "12345678"},
            "graph": {
                "name": "ui-kg",
                "version": "0.1.0",
                "fullmap": ".fullmap",
                "infores_id": "infores:tablassert-draft",
                "description": "UI generated KG",
                "license_name": "CC0 1.0 Universal",
                "data_access_url": "https://example.org/data.tsv",
                "contribution": "Curator - modeling",
                "artifact_base_url": "https://example.org/kg",
                "artifact_base_path": "./output",
            },
        }
    )


def test_webui_requires_webui_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(extras, "find_spec", lambda name: None)
    with pytest.raises(MissingExtraError, match="fastapi"):
        APP(["webui"], exit_on_error=False, result_action="return_value")


def test_webui_refuses_non_localhost_bind(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(extras, "require", lambda *a, **_kw: None)
    with pytest.raises(SystemExit) as exc:
        APP(["webui", "--host", "0.0.0.0"], exit_on_error=False, result_action="return_value")
    assert exc.value.code == 1


def test_webui_payload_validates_and_round_trips_cli_validate(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    data_path: Path = tmp_path / "data.tsv"
    data_path.write_text("a\tb\nBRCA1\tTP53\n", encoding="utf-8")

    payload = _sample_payload(data_path)
    result: webui.ValidationResponse = webui.validate_payload(payload)
    assert result.valid is True
    assert result.errors == []
    assert "kind: text" in result.table_yaml
    assert "name: ui-kg" in result.graph_yaml

    table_cfg, graph_cfg = webui.build_configs_from_payload(payload)
    _, graph_path = webui.write_configs(tmp_path, table_cfg, graph_cfg)
    monkeypatch.chdir(tmp_path)
    APP(["validate", str(graph_path), "--schema", "graph"], exit_on_error=False, result_action="return_value")


def test_webui_payload_reports_validation_errors(tmp_path: Path) -> None:
    payload = _sample_payload(tmp_path / "data.tsv")
    payload.graph.infores_id = "not-an-infores"
    result: webui.ValidationResponse = webui.validate_payload(payload)
    assert result.valid is False
    assert any("infores" in err.lower() for err in result.errors)


def test_webui_routes_when_fastapi_installed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("fastapi")
    pytest.importorskip("httpx")
    from fastapi.testclient import TestClient  # pyright: ignore[reportMissingImports]

    from tablassert import cli

    called: list[Path] = []
    monkeypatch.setattr(cli, "build_pipeline", lambda graph_path, _progress: called.append(graph_path))

    app = webui.create_app(output_dir=tmp_path)
    client = TestClient(app)

    health = client.get("/api/health")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"

    home = client.get("/")
    assert home.status_code == 200
    assert "Tablassert Web UI" in home.text

    payload = _sample_payload(tmp_path / "data.tsv").model_dump()
    val_resp = client.post("/api/validate", json=payload)
    assert val_resp.status_code == 200
    assert val_resp.json()["valid"] is True

    build_resp = client.post("/api/build", json=payload)
    assert build_resp.status_code == 200
    events: list[dict[str, Any]] = [json.loads(line) for line in build_resp.text.splitlines() if line.strip()]
    assert events[-1]["event"] == "done"
    assert called == [tmp_path / "graph.yaml"]


def test_webui_refuses_overwriting_existing_configs_unless_enabled(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("fastapi")
    pytest.importorskip("httpx")
    from fastapi.testclient import TestClient  # pyright: ignore[reportMissingImports]

    from tablassert import cli

    called: list[Path] = []
    monkeypatch.setattr(cli, "build_pipeline", lambda graph_path, _progress: called.append(graph_path))

    graph_sentinel = tmp_path / "graph.yaml"
    table_sentinel = tmp_path / "tables" / "table.yaml"
    table_sentinel.parent.mkdir(parents=True)
    graph_sentinel.write_text("# sentinel graph\n", encoding="utf-8")
    table_sentinel.write_text("# sentinel table\n", encoding="utf-8")

    payload_obj = _sample_payload(tmp_path / "data.tsv")
    table_cfg, graph_cfg = webui.build_configs_from_payload(payload_obj)
    with pytest.raises(FileExistsError, match="Refusing to overwrite"):
        webui.write_configs(tmp_path, table_cfg, graph_cfg)

    client = TestClient(webui.create_app(output_dir=tmp_path))
    resp = client.post("/api/build", json=payload_obj.model_dump())
    assert resp.status_code == 409
    events = [json.loads(line) for line in resp.text.splitlines() if line.strip()]
    assert events == [{"event": "error", "detail": events[0]["detail"]}]
    assert "overwrite" in events[0]["detail"].lower()
    assert graph_sentinel.read_text(encoding="utf-8") == "# sentinel graph\n"
    assert table_sentinel.read_text(encoding="utf-8") == "# sentinel table\n"
    assert called == []

    overwrite_payload = payload_obj.model_dump()
    overwrite_payload["overwrite"] = True
    ok_resp = client.post("/api/build", json=overwrite_payload)
    assert ok_resp.status_code == 200
    ok_events = [json.loads(line) for line in ok_resp.text.splitlines() if line.strip()]
    assert ok_events[-1]["event"] == "done"
    assert called == [graph_sentinel]


def test_webui_build_serializes_concurrent_requests_and_handles_negative_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("fastapi")
    pytest.importorskip("httpx")
    from fastapi.testclient import TestClient  # pyright: ignore[reportMissingImports]

    from tablassert import cli

    client = TestClient(webui.create_app(output_dir=tmp_path))

    # 1. Invalid build returns 400 NDJSON error without touching files.
    bad_payload = _sample_payload(tmp_path / "data.tsv")
    bad_payload.graph.infores_id = "bad-infores"
    bad_resp = client.post("/api/build", json=bad_payload.model_dump())
    assert bad_resp.status_code == 400
    assert bad_resp.headers["content-type"].startswith("application/x-ndjson")
    bad_events = [json.loads(line) for line in bad_resp.text.splitlines() if line.strip()]
    assert len(bad_events) == 1
    assert bad_events[0]["event"] == "error"
    assert bad_events[0]["errors"]
    assert not (tmp_path / "graph.yaml").exists()

    # 2. Worker exception emits error event and releases the build lock.
    def _boom(_graph_path: Path, _progress: Any) -> None:
        raise RuntimeError("boom")

    monkeypatch.setattr(cli, "build_pipeline", _boom)
    payload = _sample_payload(tmp_path / "data.tsv").model_dump()
    err_resp = client.post("/api/build", json=payload)
    assert err_resp.status_code == 200
    err_events = [json.loads(line) for line in err_resp.text.splitlines() if line.strip()]
    assert [e["event"] for e in err_events] == ["started", "error"]
    assert err_events[-1]["detail"] == "boom"

    # 3. Concurrent build while one is active gets 409 and never overwrites files.
    started = threading.Event()
    release = threading.Event()

    def _blocking_build(_graph_path: Path, _progress: Any) -> None:
        started.set()
        assert release.wait(timeout=5)

    monkeypatch.setattr(cli, "build_pipeline", _blocking_build)
    first_result: list[Any] = []
    overwrite_payload = {**payload, "overwrite": True}

    def _run_first() -> None:
        first_result.append(client.post("/api/build", json=overwrite_payload))

    first_thread = threading.Thread(target=_run_first, daemon=True)
    first_thread.start()
    assert started.wait(timeout=5)

    second_resp = client.post("/api/build", json=overwrite_payload)
    assert second_resp.status_code == 409
    second_events = [json.loads(line) for line in second_resp.text.splitlines() if line.strip()]
    assert second_events == [{"event": "error", "detail": "A build is already in progress."}]

    release.set()
    first_thread.join(timeout=5)
    assert len(first_result) == 1
    assert first_result[0].status_code == 200
    first_events = [json.loads(line) for line in first_result[0].text.splitlines() if line.strip()]
    assert first_events[-1]["event"] == "done"

    # 4. Subsequent build acquires the released lock cleanly.
    monkeypatch.setattr(cli, "build_pipeline", lambda _graph_path, _progress: None)
    final_resp = client.post("/api/build", json=overwrite_payload)
    assert final_resp.status_code == 200
    final_events = [json.loads(line) for line in final_resp.text.splitlines() if line.strip()]
    assert final_events[-1]["event"] == "done"


@pytest.mark.parametrize("bad_port", [0, 70000])
def test_webui_refuses_invalid_port(monkeypatch: pytest.MonkeyPatch, bad_port: int) -> None:
    monkeypatch.setattr(extras, "require", lambda *a, **_kw: None)
    with pytest.raises(SystemExit) as exc:
        APP(["webui", "--port", str(bad_port)], exit_on_error=False, result_action="return_value")
    assert exc.value.code == 1


def test_webui_write_configs_rejects_path_type_conflicts(tmp_path: Path) -> None:
    pytest.importorskip("fastapi")
    pytest.importorskip("httpx")
    from fastapi.testclient import TestClient  # pyright: ignore[reportMissingImports]

    file_root = tmp_path / "file_root"
    file_root.write_text("not a dir", encoding="utf-8")
    payload = _sample_payload(tmp_path / "data.tsv").model_dump()
    payload["overwrite"] = True

    client_file = TestClient(webui.create_app(output_dir=file_root))
    resp_file = client_file.post("/api/build", json=payload)
    assert resp_file.status_code == 409
    assert json.loads(resp_file.text.strip())["event"] == "error"

    dir_target = tmp_path / "dir_target"
    (dir_target / "graph.yaml").mkdir(parents=True)
    client_dir = TestClient(webui.create_app(output_dir=dir_target))
    resp_dir = client_dir.post("/api/build", json=payload)
    assert resp_dir.status_code == 409
    assert json.loads(resp_dir.text.strip())["event"] == "error"


def test_webui_serves_built_solidjs_static_assets(tmp_path: Path) -> None:
    pytest.importorskip("fastapi")
    pytest.importorskip("httpx")
    from fastapi.testclient import TestClient  # pyright: ignore[reportMissingImports]

    dist_dir = webui.DEFAULT_STATIC_DIR
    assert (dist_dir / "index.html").is_file()
    asset_files = list((dist_dir / "assets").glob("index-*.js"))
    assert asset_files, "Expected built SolidJS 2.0 JS bundle under _webui_dist/assets/"

    app = webui.create_app(output_dir=tmp_path)
    client = TestClient(app)

    home = client.get("/")
    assert home.status_code == 200
    assert '<div id="root"></div>' in home.text

    js_resp = client.get(f"/assets/{asset_files[0].name}")
    assert js_resp.status_code == 200
    assert len(js_resp.content) > 0
