# Samsarix Chat Engine

[![CI](https://github.com/Deathcharge/samsarix-chat-engine/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Deathcharge/samsarix-chat-engine/actions/workflows/ci.yml)
[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-3776AB.svg)](pyproject.toml)
[![License: MPL-2.0](https://img.shields.io/badge/License-MPL--2.0-brightgreen.svg)](LICENSE)

Add a live chat room to your website with two lines of HTML. Everything runs on your own computer or server: one Python process, one SQLite file, and no Redis, no hosted account and no monthly bill.

![Two people and a bot talking in one room, each on their own screen](docs/images/demo.gif)

- **A chat box for any page:** [`<samsarix-chat>`](docs/CHAT_ELEMENT.md) has replies, reactions, editing, typing signals, dark mode and a corner button, with no build step.
- **Bots in a few lines of Python:** they join a room like a person. [One example](examples/06_local_ai_bot.py) connects a language model on your own computer. See [Bots](docs/BOTS.md).
- **Your users stay yours:** your application decides who may enter which room, and the engine enforces it with short-lived tokens.
- **Everything a chat needs behind it:** history that survives restarts, threads, search, pins, unread counts, moderation, exports and signed webhooks, over plain HTTP and WebSockets.

## Try it

With [uv](https://docs.astral.sh/uv/), one command opens a room with two people and a bot in your browser:

```bash
uvx --from git+https://github.com/Deathcharge/samsarix-chat-engine samsarix-chat demo
```

Or with plain Python 3.10 or newer, which is also how you install it to keep:

```bash
git clone https://github.com/Deathcharge/samsarix-chat-engine.git
cd samsarix-chat-engine
python -m venv .venv
source .venv/bin/activate        # PowerShell: .venv\Scripts\Activate.ps1
python -m pip install .
samsarix-chat demo
```

The demo only listens on your own machine and forgets the conversation when you stop it. Add `--database chat.db` to keep it.

## Put it on your page

Leave the demo running, save this as `index.html`, and serve the folder with `python -m http.server 3000`:

```html
<!doctype html>
<script src="http://127.0.0.1:8000/embed/samsarix-chat.js"></script>
<samsarix-chat room="demo" username="Cleo"></samsarix-chat>
```

<http://localhost:3000> is now a third person in the room.

Add the word `launcher` to the tag to get a round button in the corner instead:

<img src="docs/images/launcher.png" alt="The chat opened from a button in the corner of a small web page" width="320">

For real users, replace `username` with `token-url`, an address in your application that says who is signed in. [The chat element](docs/CHAT_ELEMENT.md) shows that endpoint, the colors, and what to allow when the page lives on another address.

## Use the service

Stop the demo, then start the real thing and create a room. It binds to `127.0.0.1:8000` and creates `data/samsarix-chat.db`:

```bash
samsarix-chat serve
```

In another terminal, create a room, post to it, and read it back:

```bash
curl -X POST http://127.0.0.1:8000/v1/rooms \
  -H "Content-Type: application/json" \
  -d '{"id":"general","name":"General"}'

curl -X POST http://127.0.0.1:8000/v1/rooms/general/messages \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: getting-started-1" \
  -d '{"sender":"Andrew","content":"Hello, room"}'

curl http://127.0.0.1:8000/v1/rooms/general/messages
```

The same journey in Python, over HTTP and then over a WebSocket:

```bash
python examples/01_rest_chat.py
python examples/02_websocket_chat.py
```

Interactive API docs are at <http://127.0.0.1:8000/docs>. [Getting started](docs/GETTING_STARTED.md) continues with restart recovery and signed user tokens.

## Connect a client

Connect to `ws://127.0.0.1:8000/v1/rooms/{room_id}/ws?username=Ana`. The server sends `ready` and `history`, then accepts JSON commands:

```json
{"type":"message","content":"Hello","client_message_id":"browser-42"}
{"type":"typing","active":true}
{"type":"ping"}
```

Everyone in the room receives `message.created`, followed by `message.updated`, `message.deleted`, reactions, pins, typing and presence as they happen. Repeating a `client_message_id` returns the original message instead of a duplicate. Once you turn on authentication, browsers receive `auth.required` first and answer with `{"type":"auth","token":"..."}`; credentials never go in the URL.

Messages can also carry a `parent_message_id` for a reply, `metadata` such as a ticket number, `attachments` that point at files you host, and `mentioned_subjects`. The [API reference](docs/API_REFERENCE.md) has every command, event and error code.

For browser or Node applications there is a typed, dependency-free [TypeScript client](clients/typescript/README.md) that handles authentication, reconnects with backoff, and keeps a room timeline in sync. It builds from this repository and is not on npm yet.

## Embed it

```python
from pathlib import Path

from samsarix_chat_engine import Settings, create_app

app = create_app(Settings(database_path=Path("data/chat.db")))
```

`create_app()` returns a complete FastAPI application that you can serve or mount.

## What you get

- **Messages:** persisted history, edits, deletions, search within a room, one-level threads, reactions, shared pins, and retry-safe sends.
- **Live state:** presence, expiring typing signals, unread counts, a cross-room inbox query, and opt-in [read receipts](docs/READ_RECEIPTS.md).
- **Access:** an operator API key plus short-lived per-room [user tokens](docs/AUTHORIZATION.md), signed with a shared secret or verified from your public keys.
- **Moderation:** freeze a room, mute or ban a member, archive, export, and delete, with an [audit trail](docs/CONVERSATION_CONTROLS.md).
- **Integration:** signed, retrying [webhooks](docs/WEBHOOKS.md), message metadata, [file references](docs/ATTACHMENTS.md) and [mentions](docs/MENTIONS.md) that your application resolves.
- **Operation:** [backup and restore](docs/OPERATIONS.md), age-based retention, health checks, rate and size limits, and a hardened container.

It deliberately does not include user registration, password storage, file hosting, end-to-end encryption, federation, or a built-in AI model.

## Where it stands

Version 0.12.0 is an alpha release. The supported setup is one process with one SQLite file, which suits an embedded support, classroom or team chat and not a large public network. `main` also carries finished features that are newer than that release, listed under Unreleased in the [changelog](CHANGELOG.md).

Running several instances on PostgreSQL works as a [guarded preview](docs/POSTGRES_PREVIEW.md). CI tests it under load, process pauses and database outages, and it stays a preview until the remaining gates in the [roadmap](ROADMAP.md) pass.

## Before you expose it

The defaults are for your own machine: no credentials, and loopback only. The CLI refuses a public address until you configure an API key or token verification. For a real deployment, give users short-lived room tokens, keep the operator API key on your servers, terminate TLS at a proxy, and list your exact browser origins. Messages are stored as plain text in the SQLite file. [Security, privacy, and operating cost](docs/ARCHITECTURE.md#security-privacy-and-operating-cost) covers the rest.

Every setting is an environment variable. See [Configuration](docs/CONFIGURATION.md).

## Run it in a container

Docker Compose packages the supported one-process topology. Create the two ignored files described in [`secrets/README.md`](secrets/README.md), then run:

```bash
docker compose config --quiet
docker compose build --pull
docker compose up --detach
docker compose ps
curl http://127.0.0.1:8000/readyz
```

The profile publishes only to host loopback, runs as UID/GID 10001, mounts `/data` as the sole durable writable volume, and reads operator/token secrets from `/run/secrets`. It is intentionally single-replica: do not add Uvicorn workers or scale the Compose service. See [Container deployment](docs/CONTAINER_DEPLOYMENT.md) before exposing it through a TLS reverse proxy or relying on its volume.

## Documentation

| If you want to | Read |
| --- | --- |
| Put a chat on a web page | [The chat element](docs/CHAT_ELEMENT.md) |
| Write a bot, or connect a model | [Bots](docs/BOTS.md) |
| Follow a longer walkthrough | [Getting started](docs/GETTING_STARTED.md) |
| Look up an endpoint, event or error | [API reference](docs/API_REFERENCE.md) |
| Issue tokens and set permissions | [Identity and room authorization](docs/AUTHORIZATION.md) |
| Build a support desk on it | [Application workflows](docs/APPLICATION_WORKFLOWS.md) and `examples/03_support_workflow.py` |
| Change a setting | [Configuration](docs/CONFIGURATION.md) |
| Back up, restore, export or delete | [Data lifecycle operations](docs/OPERATIONS.md) |
| Deploy it | [Container deployment](docs/CONTAINER_DEPLOYMENT.md) |
| Know exactly what is guaranteed | [Architecture and guarantees](docs/ARCHITECTURE.md) |
| Run several instances | [PostgreSQL preview](docs/POSTGRES_PREVIEW.md) and [Kubernetes evaluation](deploy/kubernetes/README.md) |

## Development

```bash
python -m pip install --upgrade pip setuptools wheel
python -m pip install -e ".[dev]"
python -m ruff check .
python -m ruff format --check .
python -m mypy samsarix_chat_engine
python -m pip_audit
python -m pytest --cov=samsarix_chat_engine --cov-report=term-missing
python -m build
python -m twine check dist/*
python scripts/smoke_installed_wheel.py  # run with an installed wheel's Python
```

CI runs the tests on CPython 3.10–3.14 on Linux and CPython 3.12 on Windows, verifies the TypeScript package, uses the chat element in a real Chromium, and builds/smokes the hardened Linux container. See [Contributing](CONTRIBUTING.md) and the living [productization record](docs/PRODUCTIZATION.md).

Tagged releases use a tag-only, least-privilege workflow that builds the wheel and source archive once, verifies a fresh wheel install, publishes SHA-256 checksums, and creates GitHub/Sigstore provenance attestations before attaching the same files to a versioned GitHub prerelease. It does not publish to PyPI or npm. Maintainers and consumers can follow the [release integrity and verification guide](docs/RELEASING.md).

## License

Copyright (c) 2026 Samsarix LLC. The source is licensed under the [Mozilla Public License 2.0](LICENSE). MPL-2.0 keeps distributed modifications to covered source files open and preserves license notices, while allowing those files to be combined with separate proprietary files in a larger work.

The canonical Python package, command, and environment prefix are `samsarix_chat_engine`, `samsarix-chat`, and `SAMSARIX_CHAT_*`. Version 0.12 keeps `helix_chat_engine`, `helix-chat`, and `HELIX_CHAT_*` as deprecated compatibility aliases. If only `data/helix-chat.db` exists, the CLI reuses it so the rename does not hide existing data.

For general inquiries, email contact@samsarix.com. For product support and private security reports, email support@samsarix.com or read [SECURITY.md](SECURITY.md).
