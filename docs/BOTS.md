# Bots

A bot is an ordinary program that joins a room over WebSocket. It can run on another machine, and the engine treats it like any other member. The Python package has a small helper for writing one:

```python
import random

from samsarix_chat_engine.bots import Bot

bot = Bot("dice", room="general")


@bot.command("roll", "[sides]: roll a die")
def roll(message, text):
    return f"{message.sender} rolled {random.randint(1, int(text or 6))}"


@bot.on_message
async def greet(message):
    if message.content == "hello":
        return f"Hello {message.sender}!"


bot.run()
```

Start `samsarix-chat serve`, create the room `general`, and run the file. Then write `/roll 20` from any client. `/help` lists the commands.

[`examples/05_bot.py`](../examples/05_bot.py) is a complete version.

## How it behaves

- **A handler returns its answer**, or `None` to say nothing. It can be a normal function or `async`. Use `async` for anything that waits, or the bot cannot do anything else meanwhile.
- **Handlers run one at a time, in order.** While one is busy, the room sees that the bot is typing. Up to 200 messages wait their turn; after that new ones are skipped and logged.
- **It reconnects by itself.** Messages that arrived while it was away are answered afterwards if they are still among the newest 50. Messages from before the bot first started are not. Nothing is stored, so a bot that is restarted begins fresh.
- **Delivery is best effort.** If the connection drops while an answer is being sent, that answer can be lost. For work that must not be missed, use [webhooks](WEBHOOKS.md).
- **Long answers are split** at the server's message limit.
- **A handler that fails** is logged, and the bot carries on.
- **Bots ignore each other.** Every message from this helper carries `{"bot": true}` in its metadata, which the [chat element](CHAT_ELEMENT.md) shows as a label. Pass `answer_bots=True` to let bots talk to each other, and make sure that the conversation can end. The label is a courtesy, not proof: anyone who can write can set it.

`await bot.send("text")` posts at any other time, for example from a timer, and `reply_to=message` makes it a reply. `await bot.start()` runs the bot inside a program that already has an event loop.

## On a server with access control

Give the bot its own token, like a person. Pass a function to get a fresh one for every connection:

```python
bot = Bot("dice", room="general", server="https://chat.example.com", token=fetch_token)
```

The name then comes from the token. Grant only `room:read` and `room:write`. `start()` and `run()` raise `BotError` when the server turns the bot away for good.

## Connect a language model

The engine has no model inside and never calls one. A handler can:

```python
@bot.on_message
async def answer(message):
    if message.content.startswith("@ai"):
        return await ask_your_model(message.content)
```

[`examples/06_local_ai_bot.py`](../examples/06_local_ai_bot.py) does this with [Ollama](https://ollama.com) on your own computer, so it needs no account or API key. Several such bots, each with its own name and instructions, can share a room with people.

Two things to decide before you do this with other people in the room. Their messages go to whatever model you connect, so tell them. And everything they write is untrusted input: do not let the model's answer trigger anything that the writer could not do themselves.
