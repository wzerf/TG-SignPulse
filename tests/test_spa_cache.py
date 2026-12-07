import importlib

import pytest


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "path",
    ["", "chats", "index.html", "sw.js", "registerSW.js", "manifest.webmanifest"],
)
async def test_spa_mutable_shell_is_revalidated(tmp_path, monkeypatch, path):
    main = importlib.import_module("backend.main")
    monkeypatch.setattr(main, "web_dir", tmp_path)
    for filename in ("index.html", "sw.js", "registerSW.js", "manifest.webmanifest"):
        (tmp_path / filename).write_text(filename, encoding="utf-8")
    response = await main.serve_spa(path)
    assert response.headers["cache-control"] == "no-cache, must-revalidate"
    assert response.status_code == 200
