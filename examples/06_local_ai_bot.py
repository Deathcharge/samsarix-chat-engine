"""Put a language model that runs on your own computer into a room.

It uses Ollama (https://ollama.com), so there is no account, no API key and no bill:

    ollama pull llama3.2
    python examples/06_local_ai_bot.py

Then write ``@ai why is the sky blue?`` in the room ``general``. Everything after ``@ai`` and the
last few messages of the room go to the model, and nowhere else. To use another model or provider,
replace ``ask_model``.
"""

from __future__ import annotations

import asyncio
import json
import os
from collections import deque
from urllib.request import Request, urlopen

from samsarix_chat_engine import Message
from samsarix_chat_engine.bots import Bot

OLLAMA_URL = os.getenv("OLLAMA_URL", "http://127.0.0.1:11434")
MODEL = os.getenv("OLLAMA_MODEL", "llama3.2")
INSTRUCTIONS = "You are a helpful member of a group chat. Answer the last message briefly, in plain text."

bot = Bot(
    "ai",
    room=os.getenv("SAMSARIX_CHAT_ROOM", "general"),
    server=os.getenv("SAMSARIX_CHAT_URL", "http://127.0.0.1:8000"),
    token=os.getenv("SAMSARIX_CHAT_ACCESS_TOKEN"),
)
conversation: deque[dict[str, str]] = deque(maxlen=12)


def ask_model(messages: list[dict[str, str]]) -> str:
    body = json.dumps({"model": MODEL, "messages": messages, "stream": False}).encode()
    request = Request(f"{OLLAMA_URL}/api/chat", body, {"Content-Type": "application/json"})  # noqa: S310 - your own address
    with urlopen(request, timeout=300) as response:  # noqa: S310 - your own address
        return str(json.load(response)["message"]["content"])


@bot.on_message
async def answer(message: Message) -> str | None:
    conversation.append({"role": "user", "content": f"{message.sender}: {message.content}"})
    if not message.content.lstrip().casefold().startswith("@ai"):
        return None
    try:
        reply = await asyncio.to_thread(ask_model, [{"role": "system", "content": INSTRUCTIONS}, *conversation])
    except OSError as exc:
        return f"I can't reach the model at {OLLAMA_URL} ({exc}). Is Ollama running?"
    conversation.append({"role": "assistant", "content": reply})
    return reply


if __name__ == "__main__":
    bot.run()
