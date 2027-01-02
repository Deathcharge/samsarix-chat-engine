# Copyright (c) 2026 Samsarix LLC
# SPDX-License-Identifier: MPL-2.0
"""A small application that owns its users and puts the chat on its own page, as an integrator would."""

from __future__ import annotations

import argparse
import os
from typing import Any

import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse

from samsarix_chat_engine import AccessTokenService

CHAT = os.environ["CHAT_URL"]
app = FastAPI()
issued: list[str] = []


@app.get("/readyz")
async def ready() -> dict[str, str]:
    return {"status": "ready"}


@app.get("/")
async def page(user: str, launcher: bool = False) -> HTMLResponse:
    extra = "launcher" if launcher else ""
    body = f"""<!doctype html><title>Shop</title><body>
      <h1>A shop</h1><p>Signed in as {user}</p>
      <script src="{CHAT}/embed/samsarix-chat.js"></script>
      <samsarix-chat room="support" token-url="/chat-token" heading="Support" {extra}></samsarix-chat>"""
    # The element must work on a page that forbids inline scripts and styles.
    policy = f"default-src 'none'; script-src {CHAT}; connect-src 'self' {CHAT} {CHAT.replace('http', 'ws')}"
    response = HTMLResponse(body, headers={"Content-Security-Policy": policy})
    response.set_cookie("user", user, httponly=True, samesite="strict")
    return response


@app.post("/chat-token")
async def token(request: Request) -> dict[str, Any]:
    service = AccessTokenService(
        os.environ["SAMSARIX_CHAT_TOKEN_SIGNING_SECRET"],
        issuer="samsarix-chat-engine",
        audience="samsarix-chat",
        max_lifetime_seconds=3_600,
        clock_skew_seconds=0,
    )
    user = request.cookies["user"]  # a real application would look up its own session here
    room = (await request.json())["room"]
    issued.append(user)
    # Ana's first token expires almost at once, so her page has to fetch another one.
    lifetime = 2 if user == "ana" and issued.count("ana") == 1 else 600
    permissions: list[Any] = ["room:read", "room:write"]
    return {"token": service.issue(user, rooms=[room], permissions=permissions, expires_in_seconds=lifetime)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, required=True)
    uvicorn.run(app, host="127.0.0.1", port=parser.parse_args().port, log_level="warning")
