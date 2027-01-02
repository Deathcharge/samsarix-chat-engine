# Copyright (c) 2026 Samsarix LLC
# SPDX-License-Identifier: MPL-2.0
"""Run the README's examples the way a newcomer does: as scripts, against a real server."""

from __future__ import annotations

import os
import re
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path

import httpx2 as httpx
import pytest

from tests.process_helpers import LoggedServer, _stop_server, _unused_port, _wait_ready

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "examples"
API_KEY = "example-operator-key"
SIGNING_SECRET = "example-signing-secret-of-32-bytes"


def _environment(**extra: str) -> dict[str, str]:
    clean = {key: value for key, value in os.environ.items() if not key.startswith(("SAMSARIX_CHAT_", "HELIX_CHAT_"))}
    return {**clean, "PYTHONPATH": str(ROOT), "NO_PROXY": "127.0.0.1", **extra}


def _run(*command: str, **environment: str) -> str:
    completed = subprocess.run(  # noqa: S603 - this interpreter and repository-owned scripts
        [sys.executable, *command], env=_environment(**environment), capture_output=True, text=True, timeout=30
    )
    assert completed.returncode == 0, completed.stderr
    return completed.stdout


class Service:
    def __init__(self, tmp_path: Path) -> None:
        self.tmp_path = tmp_path
        self.processes: list[LoggedServer] = []

    async def start(self, *command: str, **environment: str) -> str:
        port = _unused_port()
        process = LoggedServer(
            [sys.executable, *command, "--port", str(port)],
            env=_environment(**environment),
        )
        self.processes.append(process)
        url = f"http://127.0.0.1:{port}"
        async with httpx.AsyncClient(trust_env=False) as client:
            await _wait_ready(client, url, process)
        return url

    async def serve(self, **environment: str) -> str:
        database = str(self.tmp_path / "chat.db")
        return await self.start("-m", "samsarix_chat_engine", "serve", "--database", database, **environment)


@pytest.fixture
def service(tmp_path: Path) -> Iterator[Service]:
    running = Service(tmp_path)
    try:
        yield running
    finally:
        for process in running.processes:
            _stop_server(process)


async def test_rest_and_websocket_examples_need_no_credentials_on_loopback(service: Service) -> None:
    url = await service.serve()
    assert "Hello from the REST example" in _run(str(EXAMPLES / "01_rest_chat.py"), SAMSARIX_CHAT_URL=url)
    output = _run(str(EXAMPLES / "02_websocket_chat.py"), SAMSARIX_CHAT_WS_URL=url.replace("http", "ws", 1))
    assert "Hello from the REST example" in output  # history
    assert "Hello over WebSocket" in output


async def test_support_workflow_example_with_signed_members(service: Service) -> None:
    secrets = {"SAMSARIX_CHAT_API_KEY": API_KEY, "SAMSARIX_CHAT_TOKEN_SIGNING_SECRET": SIGNING_SECRET}
    url = await service.serve(**secrets)

    def token(subject: str) -> str:
        command = ("-m", "samsarix_chat_engine", "token", "issue", "--subject", subject, "--room", "support-demo")
        return _run(*command, **secrets).strip()

    output = _run(
        str(EXAMPLES / "03_support_workflow.py"),
        SAMSARIX_CHAT_URL=url,
        SAMSARIX_CHAT_API_KEY=API_KEY,
        SAMSARIX_CHAT_CUSTOMER_TOKEN=token("customer-1"),
        SAMSARIX_CHAT_AGENT_TOKEN=token("agent-7"),
    )
    assert '"customer_mentions": [\n    "agent-7"' in output


async def test_browser_demo_serves_its_page_beside_the_api(
    service: Service, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)  # the demo keeps its database under ./data
    url = await service.start(str(EXAMPLES / "04_browser_demo.py"))
    async with httpx.AsyncClient(base_url=url, trust_env=False) as client:
        page = await client.get("/demo")
        assert page.status_code == 200 and page.headers["content-type"].startswith("text/html")
        room = re.search(r'const ROOM = "([^"]+)"', page.text)
        reaction = re.search(r'const REACTION = "([^"]+)"', page.text)
        assert room is not None and reaction is not None
        # The page relies on these unauthenticated loopback calls.
        created = await client.post("/v1/rooms", json={"id": room[1], "name": "Demo"})
        assert created.status_code == 201
        messages = f"/v1/rooms/{room[1]}/messages"
        message = (await client.post(messages, json={"sender": "ana", "content": "hi"})).json()
        reacted = await client.put(f"{messages}/{message['id']}/reactions/{reaction[1]}", json={"reactor": "ben"})
        assert reacted.json()["message"]["reactions"] == [{"key": reaction[1], "count": 1}]
    assert (tmp_path / "data" / "browser-demo.db").is_file()
