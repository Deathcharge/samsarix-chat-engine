"""A bot with two commands that also answers a greeting.

Start ``samsarix-chat serve``, create the room ``general``, and run ``python examples/05_bot.py``.
Then write ``/help``, ``/roll 20`` or ``hello`` in the room from any other client.
"""

from __future__ import annotations

import os
import random
from datetime import datetime

from samsarix_chat_engine import Message
from samsarix_chat_engine.bots import Bot

bot = Bot(
    "helper",
    room=os.getenv("SAMSARIX_CHAT_ROOM", "general"),
    server=os.getenv("SAMSARIX_CHAT_URL", "http://127.0.0.1:8000"),
    token=os.getenv("SAMSARIX_CHAT_ACCESS_TOKEN"),
)


@bot.command("roll", "[sides]: roll a die")
def roll(message: Message, text: str) -> str:
    sides = max(2, int(text)) if text.isdecimal() and len(text) <= 6 else 6
    return f"{message.sender} rolled {random.randint(1, sides)} out of {sides}"  # noqa: S311 - a game


@bot.command("time", "what time it is where the bot runs")
def time(message: Message, text: str) -> str:
    return datetime.now().strftime("It is %H:%M here")


@bot.on_message
async def greet(message: Message) -> str | None:
    if message.content.strip().casefold() in {"hi", "hello", "hey"}:
        return f"Hello {message.sender}!"
    return None  # say nothing


if __name__ == "__main__":
    bot.run()
