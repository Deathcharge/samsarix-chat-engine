# Copyright (c) 2026 Samsarix LLC
# SPDX-License-Identifier: MPL-2.0
"""Write a program that takes part in a room.

::

    from samsarix_chat_engine.bots import Bot

    bot = Bot("dice", room="general")

    @bot.command("roll", "roll one die")
    async def roll(message, text):
        return f"You rolled {random.randint(1, 6)}"

    bot.run()

The bot is an ordinary WebSocket client. It can run on another machine, and it knows nothing about
language models: a handler may call one, or a database, or nothing at all.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import random
import uuid
from collections import deque
from collections.abc import Awaitable, Callable, Iterator
from typing import Any, TypeAlias
from urllib.parse import quote, urlencode, urlsplit, urlunsplit

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, InvalidHandshake

from .models import Message

logger = logging.getLogger(__name__)

Reply: TypeAlias = "str | None"
MessageHandler: TypeAlias = "Callable[[Message], Reply | Awaitable[Reply]]"
CommandHandler: TypeAlias = "Callable[[Message, str], Reply | Awaitable[Reply]]"
TokenSource: TypeAlias = "str | Callable[[], str | Awaitable[str]]"

# The server closes with these when trying again cannot help.
_FINAL_CLOSE_CODES = {
    1008: "the server needs a username or a token",
    4401: "the server refused the token",
    4403: "this bot may not enter the room",
    4404: "the room does not exist",
    4409: "the room is archived",
}
_MAX_CONTENT_BYTES = 15_000  # as JSON, inside the server's default 16 KiB frame
_MAX_QUEUED_MESSAGES = 200
_TYPING_DELAY = 0.3
_TYPING_REFRESH = 4.0


class BotError(RuntimeError):
    """The bot cannot continue, and reconnecting would not help."""


class Bot:
    """Answer messages in one room, reconnecting when the connection drops.

    Handlers run one at a time, in order. While one is busy the room sees the bot typing. Messages
    that arrive during a short disconnect are answered afterwards, as long as they are still among
    the newest 50; messages from before the bot first connected are not.
    """

    def __init__(
        self,
        username: str,
        *,
        room: str,
        server: str = "http://127.0.0.1:8000",
        token: TokenSource | None = None,
        answer_bots: bool = False,
    ) -> None:
        """``username`` is ignored by servers that take the identity from ``token``.

        ``token`` may be a function, which is then called for every connection so that the token can
        be short-lived. ``answer_bots`` lets bots answer each other; make sure that such a
        conversation ends by itself.
        """

        self.username = username
        self.room = room
        self._url = _websocket_url(server, room, None if token is not None else username)
        self._token = token
        self._answer_bots = answer_bots
        self._message_handlers: list[MessageHandler] = []
        self._commands: dict[str, tuple[str, CommandHandler]] = {}
        self._socket: ClientConnection | None = None
        self._queue: asyncio.Queue[Message] = asyncio.Queue()
        self._recent: deque[str] = deque(maxlen=400)
        self._max_message_chars = 4_000
        self._started = False

    # ---- handlers ---------------------------------------------------------------------------

    def on_message(self, handler: MessageHandler) -> MessageHandler:
        """Call ``handler(message)`` for every message that is not one of this bot's commands."""

        self._message_handlers.append(handler)
        return handler

    def command(self, name: str, description: str = "") -> Callable[[CommandHandler], CommandHandler]:
        """Call ``handler(message, text)`` when someone writes ``/name text``. ``/help`` lists commands."""

        def register(handler: CommandHandler) -> CommandHandler:
            self._commands[name.casefold()] = (description, handler)
            return handler

        return register

    # ---- talking ----------------------------------------------------------------------------

    async def send(self, content: str, *, reply_to: Message | None = None) -> None:
        """Post to the room. Text over the server's message limit is split into several messages."""

        parent = None if reply_to is None else reply_to.parent_message_id or reply_to.id
        for part in _split(content, self._max_message_chars):
            await self._command(
                type="message",
                content=part,
                client_message_id=f"bot-{uuid.uuid4().hex}",
                metadata={"bot": True},
                **({} if parent is None else {"parent_message_id": parent}),
            )

    async def _command(self, **command: Any) -> None:
        if self._socket is None:
            raise ConnectionError("The bot is not connected")
        await self._socket.send(json.dumps(command, ensure_ascii=False))

    # ---- running ----------------------------------------------------------------------------

    def run(self) -> None:
        """Run until interrupted with Ctrl+C."""

        logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
        try:
            asyncio.run(self.start())
        except KeyboardInterrupt:
            pass

    async def start(self) -> None:
        """Run until cancelled. Raises :class:`BotError` when the server turns the bot away for good."""

        worker = asyncio.create_task(self._answer_queue(), name=f"samsarix-bot-{self.username}")
        failures = 0
        try:
            while True:
                try:
                    async for connected in self._listen():
                        if connected:
                            failures = 0
                except ConnectionClosed as exc:
                    code = exc.rcvd.code if exc.rcvd is not None else 1006
                    if code in _FINAL_CLOSE_CODES:
                        raise BotError(f"{self.username} stopped: {_FINAL_CLOSE_CODES[code]}") from exc
                    logger.warning("%s lost the connection (%s), reconnecting", self.username, code)
                except (OSError, InvalidHandshake) as exc:
                    logger.warning("%s could not connect (%s), retrying", self.username, exc)
                finally:
                    self._socket = None
                delay = min(0.5 * 2**failures, 15.0) * random.uniform(0.5, 1.0)  # noqa: S311 - jitter, not a secret
                failures = min(failures + 1, 10)
                await asyncio.sleep(delay)
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)

    async def _listen(self) -> Any:
        """Read one connection to its end, yielding True once the room is joined."""

        async with connect(self._url, max_size=None) as socket:
            while True:
                event = json.loads(await socket.recv())
                kind = event["type"]
                if kind == "auth.required":
                    if self._token is None:
                        raise BotError(f"{self.username} stopped: the server needs a token")
                    await socket.send(json.dumps({"type": "auth", "token": await self._current_token()}))
                elif kind == "ready":
                    self.username = event["username"]
                    self._max_message_chars = event["max_message_chars"]
                elif kind == "history":
                    self._socket = socket
                    self._catch_up([Message.model_validate(item) for item in event["items"]])
                    logger.info("%s joined %s", self.username, self.room)
                    yield True
                elif kind == "message.created":
                    self._receive(Message.model_validate(event["message"]))
                elif kind == "error":
                    logger.warning("%s: the server answered %s: %s", self.username, event["code"], event["message"])

    async def _current_token(self) -> str:
        if callable(self._token):
            result = self._token()
            return await result if inspect.isawaitable(result) else result
        return self._token or ""

    def _catch_up(self, history: list[Message]) -> None:
        if self._started:
            # Everything after the last message this bot saw arrived while it was away.
            seen = [index for index, message in enumerate(history) if message.id in self._recent]
            for message in history[seen[-1] + 1 if seen else 0 :]:
                self._receive(message)
        self._started = True
        for message in history:
            self._remember(message)

    def _remember(self, message: Message) -> bool:
        if message.id in self._recent:
            return False
        self._recent.append(message.id)
        return True

    def _receive(self, message: Message) -> None:
        # The reader must never wait for a handler: the server drops clients that stop reading.
        if not self._remember(message) or message.sender == self.username or message.deleted_at is not None:
            return
        if message.metadata.get("bot") is True and not self._answer_bots:
            return
        if self._queue.qsize() >= _MAX_QUEUED_MESSAGES:
            logger.warning("%s is too far behind and skipped a message", self.username)
            return
        self._queue.put_nowait(message)

    async def _answer_queue(self) -> None:
        while True:
            message = await self._queue.get()
            typing = asyncio.create_task(self._show_typing())
            try:
                for reply in await self._answer(message):
                    await self.send(reply)
            except (ConnectionClosed, ConnectionError):
                logger.warning("%s could not send an answer because the connection dropped", self.username)
            except Exception:
                logger.exception("A handler of %s failed", self.username)
            finally:
                typing.cancel()
                await asyncio.gather(typing, return_exceptions=True)

    async def _answer(self, message: Message) -> list[str]:
        name, _, text = message.content.strip().partition(" ")
        if name.startswith("/"):
            name = name[1:].casefold()
            if name == "help" and name not in self._commands and self._commands:
                lines = [f"/{command} {description}".rstrip() for command, (description, _) in self._commands.items()]
                return ["\n".join(lines)]
            if name in self._commands:
                return await _replies(self._commands[name][1](message, text.strip()))
        answers: list[str] = []
        for handler in self._message_handlers:
            answers += await _replies(handler(message))
        return answers

    async def _show_typing(self) -> None:
        await asyncio.sleep(_TYPING_DELAY)
        while True:
            try:
                await self._command(type="typing", active=True)
            except (ConnectionClosed, ConnectionError):
                return
            await asyncio.sleep(_TYPING_REFRESH)


async def _replies(result: Reply | Awaitable[Reply]) -> list[str]:
    answer = await result if inspect.isawaitable(result) else result
    return [answer] if answer and answer.strip() else []


def _websocket_url(server: str, room: str, username: str | None) -> str:
    parts = urlsplit(server)
    if parts.scheme not in {"http", "https"} or not parts.netloc:
        raise ValueError("server must be an http:// or https:// address")
    path = f"{parts.path.rstrip('/')}/v1/rooms/{quote(room, safe='')}/ws"
    query = "" if username is None else urlencode({"username": username})
    return urlunsplit((parts.scheme.replace("http", "ws"), parts.netloc, path, query, ""))


def _split(content: str, max_chars: int) -> Iterator[str]:
    """Cut text into pieces that the server accepts, at a line or word end where there is one."""

    rest = content.strip()
    while rest:
        size = min(len(rest), max_chars)
        while len(json.dumps(rest[:size], ensure_ascii=False).encode("utf-8")) > _MAX_CONTENT_BYTES:
            size = size * 3 // 4
        if size < len(rest):
            cut = max(rest.rfind("\n", 0, size), rest.rfind(" ", 0, size))
            size = cut if cut > size // 2 else size
        yield rest[:size].rstrip()
        rest = rest[size:].lstrip()
