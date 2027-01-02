# Copyright (c) 2026 Samsarix LLC
# SPDX-License-Identifier: MPL-2.0
"""Use <samsarix-chat> in a real browser, the way people do.

Skipped unless Playwright and its Chromium are installed::

    python -m pip install playwright && python -m playwright install chromium
    python -m pytest tests/browser

Set CHAT_PICTURES to a folder to keep the pictures that the README uses.
"""

from __future__ import annotations

import os
import re
import sys
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import httpx2 as httpx
import pytest

pytest.importorskip("playwright")

from playwright.sync_api import Browser, Error, Locator, Page, WebSocketRoute, expect, sync_playwright  # noqa: E402

from tests.process_helpers import LoggedServer, _stop_server, _unused_port  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
SECRETS = {
    "SAMSARIX_CHAT_API_KEY": "browser-test-operator-key",
    "SAMSARIX_CHAT_TOKEN_SIGNING_SECRET": "browser-test-signing-secret-32-bytes",
}
Start = Callable[..., tuple[str, LoggedServer]]


@pytest.fixture(scope="module")
def browser() -> Iterator[Browser]:
    with sync_playwright() as playwright:
        try:
            browser = playwright.chromium.launch()
        except Error as exc:
            if os.environ.get("CHAT_BROWSER_REQUIRED"):
                raise
            pytest.skip(f"Chromium is not installed: {exc.message.splitlines()[0]}")
        yield browser
        browser.close()


@pytest.fixture
def start() -> Iterator[Start]:
    processes: list[LoggedServer] = []

    def run(*command: str, port: int | None = None, **environment: str) -> tuple[str, LoggedServer]:
        port = port or _unused_port()
        clean = {key: value for key, value in os.environ.items() if not key.startswith("SAMSARIX_CHAT_")}
        process = LoggedServer(
            # http.server is the only command here that takes its port without an option name
            [sys.executable, *command, *(["--port"] if "http.server" not in command else []), str(port)],
            env={**clean, "PYTHONPATH": str(ROOT), **environment},
        )
        processes.append(process)
        url = f"http://127.0.0.1:{port}"
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline and process.poll() is None:
            try:
                if httpx.get(f"{url}/readyz", trust_env=False).status_code == 200:
                    return url, process
            except httpx.HTTPError:
                time.sleep(0.05)
        raise AssertionError(process.output_tail())

    yield run
    for process in processes:
        _stop_server(process)


@pytest.fixture
def open_page(browser: Browser) -> Iterator[Callable[..., Page]]:
    """Open a page as a separate person, and fail the test if the page logs an error."""

    contexts: list[Any] = []
    problems: list[str] = []

    def run(url: str, **options: Any) -> Page:
        context = browser.new_context(**{"viewport": {"width": 1040, "height": 860}, **options})
        contexts.append(context)
        page: Page = context.new_page()
        page.on("pageerror", lambda error: problems.append(str(error)))
        page.goto(url)
        return page

    yield run
    for context in contexts:
        context.close()
    assert problems == []


def picture(target: Page | Locator, name: str) -> None:
    if folder := os.environ.get("CHAT_PICTURES"):
        Path(folder).mkdir(parents=True, exist_ok=True)
        target.screenshot(path=str(Path(folder) / f"{name}.png"))


def say(chat: Locator, text: str) -> None:
    chat.get_by_label("Message", exact=True).fill(text)
    chat.get_by_label("Message", exact=True).press("Enter")


def message(chat: Locator, text: str) -> Locator:
    return chat.locator(".message", has_text=text)


def act(chat: Locator, text: str, action: str) -> None:
    row = message(chat, text)
    row.hover()
    row.get_by_label(action, exact=True).first.click()


def test_demo_page(start: Start, open_page: Callable[..., Page]) -> None:
    url, _ = start("-m", "samsarix_chat_engine", "demo", "--no-browser")
    page = open_page(f"{url}/demo", device_scale_factor=2)
    ana, ben = page.locator("samsarix-chat").nth(0), page.locator("samsarix-chat").nth(1)
    expect(ana.locator(".status")).to_have_text("3 here")

    say(ana, "Is anyone up for lunch?")
    expect(message(ben, "Is anyone up for lunch?").locator(".who")).to_contain_text("Ana")
    expect(message(ana, "Is anyone up for lunch?")).to_have_class(re.compile("mine"))

    ben.get_by_label("Message", exact=True).press_sequentially("Yes! Somewhere")
    expect(ana.locator(".typing")).to_have_text("Ben is typing…")
    say(ben, "Yes! Somewhere with a terrace")
    expect(ana.locator(".typing")).to_have_text("")

    act(ana, "with a terrace", "React with heart")
    expect(message(ben, "with a terrace").locator(".reactions")).to_have_text("❤️ 1")
    act(ana, "with a terrace", "React with heart")  # a second click takes it back
    expect(message(ben, "with a terrace").locator(".reactions")).to_have_count(0)
    act(ana, "with a terrace", "React with heart")

    say(ana, "/pick ramen, tacos, pizza")
    expect(ben.locator(".message .tag", has_text="bot")).to_have_count(2)
    act(ben, "/pick", "Reply")
    say(ben, "The bot has spoken. See you at 12:30")
    expect(message(ana, "The bot has spoken").locator(".quote")).to_contain_text("Ana: /pick")
    ana.get_by_label("Message", exact=True).fill("")
    page.mouse.move(0, 0)
    picture(page, "demo-light")
    page.emulate_media(color_scheme="dark")
    picture(page, "demo-dark")
    page.emulate_media(color_scheme="light")

    act(ben, "See you at 12:30", "Edit")
    say(ben, "See you at one, http://example.com/menu. <img src=x onerror=alert(1)>")
    edited = message(ana, "See you at one")
    expect(edited.locator(".edited")).to_be_visible()
    expect(edited.get_by_role("link")).to_have_attribute("href", "http://example.com/menu")
    expect(edited.locator("img")).to_have_count(0)  # markup stays text
    page.on("dialog", lambda dialog: dialog.accept())
    act(ben, "See you at one", "Delete")
    expect(message(ana, "Message deleted")).to_be_visible()


def test_signed_people_on_another_site(start: Start, open_page: Callable[..., Page], tmp_path: Path) -> None:
    host_port, chat_port = _unused_port(), _unused_port()
    database = str(tmp_path / "chat.db")
    serve = ("-m", "samsarix_chat_engine", "serve", "--database", database)
    settings = {**SECRETS, "SAMSARIX_CHAT_ALLOWED_ORIGINS": f"http://127.0.0.1:{host_port}"}
    chat, server = start(*serve, port=chat_port, **settings)
    host, _ = start(str(ROOT / "tests/browser/host_page.py"), port=host_port, CHAT_URL=chat, **SECRETS)
    operator = httpx.Client(base_url=chat, trust_env=False, headers={"X-API-Key": SECRETS["SAMSARIX_CHAT_API_KEY"]})
    with operator:
        assert operator.post("/v1/rooms", json={"id": "support", "name": "Support"}).status_code == 201
        for number in range(70):
            posted = operator.post(
                "/v1/rooms/support/messages", json={"sender": "desk", "content": f"note {number:02}"}
            )
            if posted.status_code == 429:
                break

        ana_page = open_page(f"{host}/?user=ana")
        ana = ana_page.locator("samsarix-chat")
        expect(ana.locator("h2")).to_have_text("Support")
        expect(ana.locator(".panel")).to_have_css("border-radius", "14px")  # styled despite the strict policy
        expect(message(ana, "note 00")).to_have_count(0)
        ana.get_by_text("Show older messages").click()
        expect(message(ana, "note 00")).to_have_count(1)

        ben_page = open_page(f"{host}/?user=ben&launcher=true", viewport={"width": 420, "height": 800})
        ben = ben_page.locator("samsarix-chat")
        expect(ben.locator(".panel")).to_be_hidden()
        ben_page.wait_for_timeout(500)
        say(ana, "My parcel never came")
        expect(ben.locator(".badge")).to_have_text("1")
        ben.get_by_label("Open or close the chat").click()
        expect(ben.locator(".badge")).to_be_hidden()
        expect(message(ben, "My parcel never came")).to_be_visible()
        picture(ben_page, "launcher")

        ana_page.wait_for_timeout(1_500)  # her first token is over by now
        act(ana, "My parcel never came", "Edit")
        say(ana, "My parcel never came, order 48")
        expect(message(ben, "order 48")).to_be_visible()

        # A draft survives a restart of the server.
        _stop_server(server)
        expect(ana.locator(".status")).to_have_text("Reconnecting…")
        ana.get_by_label("Message", exact=True).fill("Are you still there?")
        start(*serve, port=chat_port, **settings)
        expect(ana.locator(".status")).to_have_text(re.compile("here"), timeout=20_000)
        expect(ben.locator(".status")).to_have_text(re.compile("here"), timeout=20_000)
        ana.get_by_role("button", name="Send", exact=True).click()
        expect(message(ben, "Are you still there?")).to_have_count(1)

        assert operator.patch("/v1/rooms/support", json={"archived": True}).status_code == 200
        expect(ana.locator(".status")).to_have_text("This room is archived")
        expect(ana.get_by_role("button", name="Send", exact=True)).to_be_disabled()


def test_readme_page_on_another_local_port(start: Start, open_page: Callable[..., Page], tmp_path: Path) -> None:
    url, _ = start("-m", "samsarix_chat_engine", "demo", "--no-browser")
    snippet = re.search(r"```html\n(<!doctype html>.*?)```", (ROOT / "README.md").read_text(encoding="utf-8"), re.S)
    assert snippet is not None
    (tmp_path / "index.html").write_text(snippet[1].replace("http://127.0.0.1:8000", url), encoding="utf-8")
    (tmp_path / "readyz").touch()
    site, _ = start("-m", "http.server", "--directory", str(tmp_path), "--bind", "127.0.0.1")
    chat = open_page(site.replace("127.0.0.1", "localhost")).locator("samsarix-chat")
    say(chat, "Hello from my own page")
    act(chat, "Hello from my own page", "React with tada")
    expect(message(chat, "Hello from my own page").locator(".reactions")).to_have_text("🎉 1")


def test_missing_room_and_missing_token_explain_themselves(start: Start, open_page: Callable[..., Page]) -> None:
    url, _ = start("-m", "samsarix_chat_engine", "demo", "--no-browser")
    page = open_page(f"{url}/demo")
    chat = page.locator("samsarix-chat").first
    chat.evaluate("chat => chat.setAttribute('room', 'nowhere')")
    expect(chat.locator(".status")).to_have_text("This room doesn't exist")
    chat.evaluate("chat => chat.setAttribute('room', 'demo')")
    expect(chat.locator(".status")).to_have_text("3 here")


def test_message_lost_on_the_way_is_sent_again_once(start: Start, open_page: Callable[..., Page]) -> None:
    url, _ = start("-m", "samsarix_chat_engine", "demo", "--no-browser")
    page = open_page("about:blank")
    dropped: list[str] = []

    def relay(socket: WebSocketRoute) -> None:
        server = socket.connect_to_server()

        def forward(frame: str | bytes) -> None:
            if "Ana" in socket.url and '"message"' in str(frame) and not dropped:
                dropped.append(str(frame))
                socket.close(code=1012)
            else:
                server.send(frame)

        socket.on_message(forward)

    page.route_web_socket(re.compile("/ws"), relay)
    page.goto(f"{url}/demo")
    ana, ben = page.locator("samsarix-chat").nth(0), page.locator("samsarix-chat").nth(1)
    expect(ana.locator(".status")).to_have_text("3 here")
    say(ana, "Did this arrive?")
    expect(message(ben, "Did this arrive?")).to_have_count(1)
    expect(message(ana, "Did this arrive?")).to_have_count(1)
    expect(ana.locator(".pending")).to_have_count(0)
    assert len(dropped) == 1
