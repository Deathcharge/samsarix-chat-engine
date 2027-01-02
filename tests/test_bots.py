# Copyright (c) 2026 Samsarix LLC
# SPDX-License-Identifier: MPL-2.0
"""Run bots against a real server process."""

from __future__ import annotations

import asyncio
import json
import os
import sys
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path

import httpx2 as httpx
import pytest

from samsarix_chat_engine import AccessTokenService, Message
from samsarix_chat_engine.bots import _MAX_CONTENT_BYTES, Bot, BotError, _split
from tests.process_helpers import LoggedServer, _stop_server, _unused_port, _wait_ready

SECRET = "bot-test-signing-secret-of-32-bytes"
OPERATOR = "bot-test-operator-key"


class Room:
    """A server with one room that can be stopped and started again on the same address."""

    def __init__(self, tmp_path: Path, **environment: str) -> None:
        self.port = _unused_port()
        self.url = f"http://127.0.0.1:{self.port}"
        self._database = str(tmp_path / "bots.db")
        self._environment = {
            **{key: value for key, value in os.environ.items() if not key.startswith("SAMSARIX_CHAT_")},
            **environment,
        }
        headers = {"X-API-Key": OPERATOR} if environment else {}
        self.http = httpx.AsyncClient(base_url=self.url, trust_env=False, headers=headers)
        self._process: LoggedServer | None = None

    async def start(self) -> None:
        command = ["-m", "samsarix_chat_engine", "serve", "--port", str(self.port), "--database", self._database]
        self._process = LoggedServer([sys.executable, *command], env=self._environment)
        await _wait_ready(self.http, self.url, self._process)

    def stop(self) -> None:
        if self._process is not None:
            _stop_server(self._process)

    async def say(self, content: str, sender: str = "ana", **extra: object) -> dict[str, object]:
        response = await self.http.post(
            "/v1/rooms/general/messages", json={"sender": sender, "content": content, **extra}
        )
        assert response.status_code == 201, response.text
        return dict(response.json())

    async def said_by(self, sender: str) -> list[str]:
        items = (await self.http.get("/v1/rooms/general/messages")).json()["items"]
        return [item["content"] for item in items if item["sender"] == sender]


@asynccontextmanager
async def running_room(tmp_path: Path, **environment: str) -> AsyncIterator[Room]:
    room = Room(tmp_path, **environment)
    try:
        await room.start()
        assert (await room.http.post("/v1/rooms", json={"id": "general", "name": "General"})).status_code == 201
        yield room
    finally:
        await room.http.aclose()
        room.stop()


@asynccontextmanager
async def running_bot(bot: Bot) -> AsyncIterator[None]:
    task = asyncio.create_task(bot.start())
    try:
        await eventually(connected(bot))
        yield
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def eventually(check: Callable[[], Awaitable[bool]]) -> None:
    async def poll() -> None:
        while not await check():  # noqa: ASYNC110 - the change happens in another process
            await asyncio.sleep(0.02)

    await asyncio.wait_for(poll(), 15)


def connected(bot: Bot, expected: bool = True) -> Callable[[], Awaitable[bool]]:
    async def check() -> bool:
        return (bot._socket is not None) is expected

    return check


async def test_commands_messages_help_and_other_bots(tmp_path: Path) -> None:
    async with running_room(tmp_path) as room:
        await room.say("/echo from before the bot came")
        bot = Bot("parrot", room="general", server=room.url)

        @bot.command("echo", "<text>: say it again")
        def echo(message: Message, text: str) -> str:
            return f"{message.sender} said {text}"

        @bot.on_message
        async def listen(message: Message) -> str | None:
            if message.content == "crash":
                raise RuntimeError("a broken handler")
            return "hello" if message.content == "hi" else None

        async with running_bot(bot):
            for content in ("/echo  one two", "crash", "nothing to say to this", "/unknown", "/HELP", "hi"):
                await room.say(content)
            await room.say("hi", sender="other-bot", metadata={"bot": True})
            await eventually(lambda: _has(room, "parrot", 3))
            await asyncio.sleep(0.1)
            assert await room.said_by("parrot") == ["ana said one two", "/echo <text>: say it again", "hello"]


async def _has(room: Room, sender: str, count: int) -> bool:
    return len(await room.said_by(sender)) >= count


async def test_bot_reconnects_and_answers_what_it_missed_once(tmp_path: Path) -> None:
    async with running_room(tmp_path) as room:
        bot = Bot("counter", room="general", server=room.url)
        bot.on_message(lambda message: f"saw {message.content}")
        async with running_bot(bot):
            await room.say("1")
            await eventually(lambda: _has(room, "counter", 1))
            room.stop()
            await eventually(connected(bot, False))
            await room.start()
            await room.say("2")  # may arrive before or after the bot is back
            await eventually(lambda: _has(room, "counter", 2))
            await room.say("3")
            await eventually(lambda: _has(room, "counter", 3))
            assert await room.said_by("counter") == ["saw 1", "saw 2", "saw 3"]


async def test_signed_bot_and_final_refusals(tmp_path: Path) -> None:
    secrets = {"SAMSARIX_CHAT_API_KEY": OPERATOR, "SAMSARIX_CHAT_TOKEN_SIGNING_SECRET": SECRET}
    issuer = AccessTokenService(
        SECRET, issuer="samsarix-chat-engine", audience="samsarix-chat", max_lifetime_seconds=600, clock_skew_seconds=0
    )

    async def token() -> str:
        return issuer.issue(
            "signed-bot", rooms=["general"], permissions=["room:read", "room:write"], expires_in_seconds=60
        )

    async with running_room(tmp_path, **secrets) as room:
        bot = Bot("ignored", room="general", server=room.url, token=token)
        bot.on_message(lambda message: "here")
        async with running_bot(bot):
            await room.say("anyone?")
            await eventually(lambda: _has(room, "signed-bot", 1))
        for refused, reason in (
            (Bot("x", room="general", server=room.url), "needs a token"),
            (Bot("x", room="general", server=room.url, token="not-a-token"), "refused the token"),
            (Bot("x", room="elsewhere", server=room.url, token=token), "may not enter"),
        ):
            with pytest.raises(BotError, match=reason):
                await asyncio.wait_for(refused.start(), 10)


async def test_busy_handler_shows_typing_and_long_answers_are_split(tmp_path: Path) -> None:
    from websockets.asyncio.client import connect

    answer = "word " * 1_500
    async with running_room(tmp_path) as room:
        bot = Bot("thinker", room="general", server=room.url)

        @bot.on_message
        async def think(message: Message) -> str:
            await asyncio.sleep(0.6)
            return answer

        async with running_bot(bot):
            address = room.url.replace("http", "ws") + "/v1/rooms/general/ws?username=ana"
            async with connect(address, proxy=None) as socket:
                await socket.send(json.dumps({"type": "message", "content": "think"}))
                events = []
                while sum(event["type"] == "message.created" for event in events) < 3:
                    events.append(json.loads(await asyncio.wait_for(socket.recv(), 10)))
        kinds = [event["type"] for event in events]
        assert kinds.index("typing.started") < len(kinds) - 1
        parts = [event["message"]["content"] for event in events if event["type"] == "message.created"][1:]
        assert len(parts) == 2 and " ".join(parts) == answer.strip()


@pytest.mark.parametrize("content", ["", "short", "a b " * 3_000, "x" * 9_000, "🎲" * 9_000, '"\n\\' * 5_000])
def test_split_respects_both_limits_and_loses_nothing(content: str) -> None:
    parts = list(_split(content, 4_000))
    assert all(len(part) <= 4_000 for part in parts)
    assert all(len(json.dumps(part, ensure_ascii=False).encode()) <= _MAX_CONTENT_BYTES for part in parts)
    assert "".join("".join(parts).split()) == "".join(content.split())


def test_server_address_is_validated() -> None:
    assert Bot("a b", room="r", server="https://x.test/chat/")._url == "wss://x.test/chat/v1/rooms/r/ws?username=a+b"
    with pytest.raises(ValueError, match="http"):
        Bot("x", room="general", server="localhost:8000")
