# Copyright (c) 2026 Samsarix LLC
# SPDX-License-Identifier: MPL-2.0
"""``samsarix-chat demo``: a room with two people and a bot, on loopback only."""

from __future__ import annotations

import asyncio
import random
import tempfile
import webbrowser
from pathlib import Path

import uvicorn
from fastapi.responses import FileResponse

from .app import WEB_ASSETS, create_app
from .bots import Bot
from .config import Settings
from .models import Message, RoomCreate

ROOM = "demo"


def demo_bot(server: str) -> Bot:
    """The bot in the demo room, written the way any other bot is."""

    bot = Bot("dicebot", room=ROOM, server=server)

    @bot.command("roll", "[sides]: roll a die")
    def roll(message: Message, text: str) -> str:
        sides = max(2, int(text)) if text.isdecimal() and len(text) <= 6 else 6
        return f"{message.sender} rolled {random.randint(1, sides)} out of {sides} 🎲"  # noqa: S311 - a game

    @bot.command("pick", "pizza, ramen, tacos: choose for you")
    def pick(message: Message, text: str) -> str:
        choices = [choice.strip() for choice in text.split(",") if choice.strip()]
        if not choices:
            return "Give me a few things to choose from, like /pick pizza, ramen, tacos"
        return f"{random.choice(choices)}!"  # noqa: S311 - a game

    return bot


async def _serve(port: int, database: Path, open_browser: bool) -> int:
    app = create_app(Settings(database_path=database))

    @app.get("/demo", include_in_schema=False)
    async def page() -> FileResponse:
        return FileResponse(WEB_ASSETS / "demo.html", media_type="text/html")

    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning", ws_max_size=16_384))
    serving = asyncio.create_task(server.serve())
    while not server.started and not serving.done():  # noqa: ASYNC110 - uvicorn only exposes a flag
        await asyncio.sleep(0.02)
    if serving.done():
        serving.result()
        return 1

    store = app.state.store
    if await store.get_room(ROOM) is None:
        await store.create_room(RoomCreate(id=ROOM, name="Demo room"), actor="samsarix-chat demo")
        welcome = "Hi! Write in either box and watch the other one. I'm a bot: try /roll 20 or /help"
        await store.create_message(
            room_id=ROOM,
            sender="dicebot",
            content=welcome,
            client_message_id=None,
            allow_frozen=True,
            metadata={"bot": True},
        )

    bot = asyncio.create_task(demo_bot(f"http://127.0.0.1:{port}").start())
    url = f"http://127.0.0.1:{port}/demo"
    print(f"The demo is at {url}. Press Ctrl+C to stop.", flush=True)
    if open_browser:
        await asyncio.to_thread(webbrowser.open, url)
    try:
        await serving
    finally:
        bot.cancel()
        await asyncio.gather(bot, return_exceptions=True)
    return 0


def run_demo(port: int, database: Path | None, *, open_browser: bool) -> int:
    """Run the demo until Ctrl+C. Without ``database`` the conversation is thrown away afterwards."""

    with tempfile.TemporaryDirectory(prefix="samsarix-chat-demo-", ignore_cleanup_errors=True) as folder:
        try:
            return asyncio.run(_serve(port, database or Path(folder) / "demo.db", open_browser))
        except KeyboardInterrupt:
            return 0
