# Copyright (c) 2026 Samsarix LLC
# SPDX-License-Identifier: MPL-2.0
"""Run the README's examples the way a newcomer does: as scripts, against a real server."""

from __future__ import annotations

import asyncio
import json
import os
import re
import subprocess
import sys
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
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

    def run_beside(self, script: str, **environment: str) -> None:
        """Start an example that is a client and keeps running."""

        self.processes.append(LoggedServer([sys.executable, str(EXAMPLES / script)], env=_environment(**environment)))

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


async def _conversation(url: str, room: str, *lines: str, until: str) -> list[dict[str, str]]:
    """Write into a room as Ana once its bot is there, and wait for an answer."""

    messages = f"{url}/v1/rooms/{room}/messages"
    async with httpx.AsyncClient(trust_env=False) as client:
        for _ in range(200):
            if (await client.get(f"{url}/v1/stats")).json()["active_connections"]:
                break
            await asyncio.sleep(0.05)
        for line in lines:
            assert (await client.post(messages, json={"sender": "Ana", "content": line})).status_code == 201
        for _ in range(200):
            items: list[dict[str, str]] = (await client.get(messages)).json()["items"]
            if any(until in item["content"] for item in items if item["sender"] != "Ana"):
                return items
            await asyncio.sleep(0.05)
    raise AssertionError(f"no answer with {until!r} in {items}")


async def _create_general(url: str) -> None:
    async with httpx.AsyncClient(trust_env=False) as client:
        created = await client.post(f"{url}/v1/rooms", json={"id": "general", "name": "General"})
        assert created.status_code == 201


async def test_bot_example(service: Service) -> None:
    url = await service.serve()
    await _create_general(url)
    service.run_beside("05_bot.py", SAMSARIX_CHAT_URL=url)
    items = await _conversation(url, "general", "/roll 20", "hello", until="Hello Ana!")
    assert any(re.fullmatch(r"Ana rolled \d+ out of 20", item["content"]) for item in items)


async def test_local_ai_example_sends_the_conversation_to_the_model(service: Service) -> None:
    asked: list[dict[str, object]] = []

    class FakeOllama(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802 - stdlib handler contract
            asked.append({"path": self.path, **json.loads(self.rfile.read(int(self.headers["Content-Length"])))})
            body = json.dumps({"message": {"role": "assistant", "content": "Because of scattering."}}).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:
            pass

    ollama = ThreadingHTTPServer(("127.0.0.1", 0), FakeOllama)
    threading.Thread(target=ollama.serve_forever, daemon=True).start()
    try:
        url = await service.serve()
        await _create_general(url)
        address = f"http://127.0.0.1:{ollama.server_address[1]}"
        service.run_beside("06_local_ai_bot.py", SAMSARIX_CHAT_URL=url, OLLAMA_URL=address)
        await _conversation(url, "general", "Nice weather", "@ai why is the sky blue?", until="scattering")
    finally:
        ollama.shutdown()
        ollama.server_close()
    assert len(asked) == 1 and asked[0]["path"] == "/api/chat" and asked[0]["stream"] is False
    messages = asked[0]["messages"]
    assert isinstance(messages, list)
    assert [line["content"] for line in messages[1:]] == ["Ana: Nice weather", "Ana: @ai why is the sky blue?"]


async def test_demo_command_serves_a_page_a_room_and_a_bot(service: Service) -> None:
    url = await service.start("-m", "samsarix_chat_engine", "demo", "--no-browser")
    items = await _conversation(url, "demo", "/pick tacos", "/roll 1", until="out of 2")
    assert "I'm a bot" in items[0]["content"]
    assert any(item["content"] == "tacos!" for item in items)
    async with httpx.AsyncClient(base_url=url, trust_env=False) as client:
        page = await client.get("/demo")
        script = re.search(r'<script src="([^"]+)"', page.text)
        assert script is not None
        element = await client.get(script[1])
        assert element.headers["content-type"].startswith("text/javascript")
        assert 'customElements.define("samsarix-chat"' in element.text
