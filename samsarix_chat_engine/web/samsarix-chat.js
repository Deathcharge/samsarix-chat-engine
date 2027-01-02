// Copyright (c) 2026 Samsarix LLC
// SPDX-License-Identifier: MPL-2.0
//
// <samsarix-chat>: a chat room for any web page. No build step, no dependencies.
//
//   <script src="https://chat.example.com/embed/samsarix-chat.js"></script>
//   <samsarix-chat room="general" token-url="/chat-token"></samsarix-chat>
//
// Everything a room contains is untrusted input: this file only ever writes it with textContent.
(() => {
  "use strict";
  if (customElements.get("samsarix-chat")) return;

  // The engine serves this file, so its own address is the default server.
  const SCRIPT_URL = document.currentScript?.src;

  const REACTIONS = new Map([
    ["thumbsup", "👍"], ["heart", "❤️"], ["laugh", "😂"], ["tada", "🎉"], ["eyes", "👀"], ["check", "✅"],
  ]);
  const GROUP_WINDOW_MS = 5 * 60 * 1000;
  const MAX_MESSAGES = 1000;
  // Codes after which trying again cannot help until something changes on the server.
  const FINAL_CLOSE = new Map([
    [4403, "You don't have access to this room"],
    [4404, "This room doesn't exist"],
    [4409, "This room is archived"],
    [1008, "This chat needs a username or a token"],
  ]);

  const CSS = `
    :host {
      --_accent: var(--samsarix-accent, #4f5bd5);
      --_accent-text: var(--samsarix-accent-text, #fff);
      --_bg: var(--samsarix-background, light-dark(#fff, #17181d));
      --_text: var(--samsarix-text, light-dark(#1d1f27, #eceef4));
      --_muted: var(--samsarix-muted, light-dark(#626777, #a0a5b5));
      --_line: var(--samsarix-line, light-dark(#e3e5ec, #2e3039));
      --_bubble: var(--samsarix-bubble, light-dark(#f0f1f6, #262830));
      --_radius: var(--samsarix-radius, 14px);
      color-scheme: light dark;
      display: block; height: 480px; min-height: 0;
      font: 15px/1.45 var(--samsarix-font, system-ui, sans-serif);
    }
    :host([hidden]) { display: none; }
    :host([theme="light"]) { color-scheme: light; }
    :host([theme="dark"]) { color-scheme: dark; }
    :host([launcher]) { position: fixed; right: 20px; bottom: 20px; z-index: 2147483000; height: auto; }
    * { box-sizing: border-box; }
    button { font: inherit; color: inherit; cursor: pointer; }
    :focus-visible { outline: 2px solid var(--_accent); outline-offset: 2px; }
    .panel {
      height: 100%; display: flex; flex-direction: column; overflow: hidden; position: relative;
      background: var(--_bg); color: var(--_text); border: 1px solid var(--_line); border-radius: var(--_radius);
    }
    :host([launcher]) .panel {
      width: min(370px, calc(100vw - 40px)); height: min(560px, calc(100dvh - 110px)); margin-bottom: 12px;
      box-shadow: 0 12px 40px #0004;
    }
    .panel[hidden], .launch[hidden], .jump[hidden], .older[hidden], .context[hidden], .badge[hidden] { display: none; }
    header { display: flex; align-items: baseline; gap: 10px; padding: 12px 16px; border-bottom: 1px solid var(--_line); }
    h2 { font-size: 1rem; margin: 0; flex: 1; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
    .status { font-size: .8rem; color: var(--_muted); }
    .status::before {
      content: ""; display: inline-block; width: 8px; height: 8px; border-radius: 50%; margin-right: 6px; background: #c9a227;
    }
    .status[data-state="online"]::before { background: #2fa36b; }
    .status[data-state="stopped"]::before { background: #c8453b; }
    .log { flex: 1; overflow-y: auto; overscroll-behavior: contain; padding: 12px 16px; margin: 0; list-style: none; }
    .older { display: block; margin: 0 auto 10px; }
    .older, .jump { border: 1px solid var(--_line); background: var(--_bg); border-radius: 99px; padding: 3px 12px; font-size: .8rem; }
    .jump { position: absolute; left: 50%; translate: -50% 0; bottom: 92px; box-shadow: 0 3px 12px #0003; }
    .announcer { position: absolute; width: 1px; height: 1px; overflow: hidden; clip-path: inset(50%); }
    .day, .note { text-align: center; color: var(--_muted); font-size: .78rem; margin: 10px 0; }
    .message { display: grid; grid-template-columns: 32px minmax(0, 1fr); column-gap: 9px; margin-top: 12px; position: relative; }
    .message.follows { margin-top: 3px; }
    .message.follows .avatar, .message.follows .who { display: none; }
    .avatar {
      width: 32px; height: 32px; border-radius: 50%; display: grid; place-items: center; grid-row: span 2;
      font-size: .75rem; font-weight: 600; color: #fff;
    }
    .who { font-size: .8rem; color: var(--_muted); margin-bottom: 2px; }
    .who b { color: var(--_text); font-weight: 600; }
    .tag { font-size: .68rem; border: 1px solid var(--_line); border-radius: 5px; padding: 0 4px; margin-left: 5px; }
    .body { grid-column: 2; min-width: 0; }
    .bubble {
      display: inline-block; max-width: 100%; padding: 7px 12px; background: var(--_bubble);
      border-radius: 12px; white-space: pre-wrap; overflow-wrap: anywhere;
    }
    .mine { grid-template-columns: minmax(0, 1fr); }
    .mine .avatar { display: none; }
    .mine .body { grid-column: 1; text-align: right; padding-left: 15%; }
    .mine .bubble { background: var(--_accent); color: var(--_accent-text); text-align: left; }
    .bubble a { color: inherit; }
    .gone .bubble { background: none; border: 1px dashed var(--_line); color: var(--_muted); font-style: italic; }
    .pending .bubble { opacity: .6; }
    .quote {
      display: block; font-size: .8rem; opacity: .8; border-left: 2px solid currentColor; padding-left: 7px; margin-bottom: 4px;
      overflow: hidden; text-overflow: ellipsis; white-space: nowrap;
    }
    .files { font-size: .82rem; color: var(--_muted); }
    .edited { font-size: .72rem; color: var(--_muted); margin: 0 6px; }
    .reactions { display: flex; flex-wrap: wrap; gap: 4px; margin-top: 3px; }
    .mine .reactions { justify-content: flex-end; }
    .reactions button, .actions button { border: 1px solid var(--_line); background: var(--_bg); border-radius: 99px; font-size: .78rem; padding: 1px 8px; }
    .actions {
      position: absolute; right: 0; top: -14px; display: none; gap: 3px; padding: 3px; z-index: 1;
      background: var(--_bg); border: 1px solid var(--_line); border-radius: 99px; box-shadow: 0 2px 10px #0002;
    }
    .actions button { border: 0; padding: 2px 6px; }
    .actions button:hover { background: var(--_bubble); }
    .message:hover .actions, .message:focus-within .actions { display: flex; }
    .typing { min-height: 1.5em; padding: 0 16px; font-size: .8rem; color: var(--_muted); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
    form { display: flex; align-items: flex-end; gap: 8px; padding: 0 12px 12px; }
    .context { display: flex; gap: 8px; align-items: center; padding: 4px 16px; font-size: .8rem; color: var(--_muted); }
    .context span { flex: 1; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
    .context button { border: 0; background: none; }
    textarea {
      flex: 1; min-width: 0; resize: none; font: inherit; color: inherit; background: transparent; max-height: 130px;
      border: 1px solid var(--_line); border-radius: 12px; padding: 8px 12px;
    }
    textarea::placeholder { color: var(--_muted); opacity: 1; }
    .send { border: 0; border-radius: 12px; padding: 9px 16px; background: var(--_accent); color: var(--_accent-text); }
    .send:disabled { opacity: .5; cursor: default; }
    .launch {
      display: block; margin-left: auto; width: 56px; height: 56px; border: 0; border-radius: 50%; position: relative;
      background: var(--_accent); color: var(--_accent-text); box-shadow: 0 6px 20px #0004;
    }
    .badge {
      position: absolute; top: -3px; right: -3px; min-width: 21px; padding: 0 5px; border-radius: 99px;
      background: #c8453b; color: #fff; font-size: .75rem; line-height: 21px;
    }
    @media (pointer: coarse) { textarea { font-size: 16px; } }
  `;

  const el = (tag, className, text) => {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (text !== undefined) node.textContent = text;
    return node;
  };
  const button = (className, text, label, onclick) => {
    const node = el("button", className, text);
    node.type = "button";
    if (label) { node.setAttribute("aria-label", label); node.title = label; }
    node.onclick = onclick;
    return node;
  };
  const hue = (name) => [...name].reduce((sum, letter) => (sum * 31 + letter.codePointAt(0)) % 360, 7);
  const initials = (name) => name.split(/[\s_.-]+/).filter(Boolean).slice(0, 2).map((part) => [...part][0]).join("").toUpperCase();
  // crypto.randomUUID only exists on secure pages; IDs here need to be unique, not secret.
  const newId = () => crypto.randomUUID?.() ?? `${Date.now()}-${Math.random().toString(36).slice(2)}`;

  /** Write text into a node, turning plain http(s) addresses into links. */
  function writeLinked(node, text) {
    for (const part of text.split(/(https?:\/\/[^\s<>"']+[^\s<>"'.,;:!?)\]])/)) {
      if (/^https?:\/\//.test(part) && URL.canParse?.(part)) {
        const link = el("a", "", part);
        link.href = part;
        link.target = "_blank";
        link.rel = "noopener noreferrer nofollow ugc";
        node.append(link);
      } else if (part) node.append(part);
    }
  }

  class SamsarixChat extends HTMLElement {
    static observedAttributes = ["room", "server", "username", "token-url", "heading", "placeholder"];

    #messages = new Map();   // id -> message, in chronological order
    #outbox = new Map();     // client_message_id -> command not yet confirmed by the server
    #typists = new Map();    // username -> expiry timer
    #parts = null;
    #socket = null;
    #token = null;
    #me = "";
    #olderCursor = null;
    #retry = 0;
    #retryTimer = 0;
    #refusals = 0;
    #typingSent = 0;
    #typingTimer = 0;
    #replyTo = null;
    #editing = null;
    #unread = 0;
    #connectQueued = false;
    #tokenSource = null;
    #goOnline = () => { if (this.#retryTimer) this.#connect(); };

    connectedCallback() {
      if (!this.#parts) this.#build();
      if (Object.hasOwn(this, "getToken")) {  // set before this script had loaded
        const source = this.getToken;
        delete this.getToken;
        this.#tokenSource = source;
      }
      addEventListener("online", this.#goOnline);
      this.#queueConnect();
    }

    disconnectedCallback() {
      removeEventListener("online", this.#goOnline);
      this.#disconnect();
    }

    attributeChangedCallback(name, before, after) {
      if (!this.#parts || before === after) return;
      if (name === "heading") this.#parts.title.textContent = after || this.room;
      else if (name === "placeholder") this.#parts.input.placeholder = after || "Write a message";
      else this.#queueConnect(name === "room" || name === "server");
    }

    get room() { return this.getAttribute("room") || ""; }

    /** Set to an async function returning a room token. It runs on every connect, so tokens can be short-lived. */
    get getToken() { return this.#tokenSource; }
    set getToken(source) {
      this.#tokenSource = source;
      if (this.#parts) this.#queueConnect();
    }

    /** Open or close the panel of a `launcher` chat. */
    toggle(open = this.#parts.panel.hidden) {
      this.#parts.panel.hidden = !open;
      this.#parts.launch.setAttribute("aria-expanded", String(open));
      if (!open) return;
      this.#setUnread(0);
      this.#scrollToEnd();
      this.#parts.input.focus();
    }

    // ---- connection -------------------------------------------------------------------------

    /** Frameworks set several attributes in a row; connect once, after the last of them. */
    #queueConnect(clear = false) {
      if (clear) {
        this.#messages.clear();
        this.#outbox.clear();
        this.#olderCursor = null;
        this.#cancelContext();
        this.#renderAll();
      }
      if (this.#connectQueued) return;
      this.#connectQueued = true;
      queueMicrotask(() => {
        this.#connectQueued = false;
        if (!this.isConnected) return;
        this.#retry = this.#refusals = 0;
        this.#connect();
      });
    }

    #url(path) {
      const server = this.getAttribute("server");
      const base = server ? new URL(server, location.href).href : new URL("..", SCRIPT_URL ?? location.href).href;
      return new URL(`v1/rooms/${encodeURIComponent(this.room)}${path}`, base.endsWith("/") ? base : `${base}/`);
    }

    async #fetchToken() {
      if (this.#tokenSource) return this.#tokenSource({ room: this.room });
      const url = this.getAttribute("token-url");
      if (!url) return null;
      const response = await fetch(url, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ room: this.room }),
      });
      if (!response.ok) throw new Error(`The token address answered ${response.status}`);
      return (await response.json()).token;
    }

    #disconnect() {
      clearTimeout(this.#retryTimer);
      this.#retryTimer = 0;
      const socket = this.#socket;
      this.#socket = null;  // handlers of a replaced socket ignore themselves
      socket?.close();
      for (const name of [...this.#typists.keys()]) this.#setTypist(name, 0);
      this.#typingSent = 0;
    }

    async #connect() {
      this.#disconnect();
      if (!this.room) return this.#setStatus("stopped", "No room chosen");
      this.#setStatus("connecting", "Connecting…");
      const attempt = this.#socket = { close() {} };  // placeholder while the token loads
      try {
        this.#token = await this.#fetchToken();
      } catch (error) {
        if (this.#socket === attempt) this.#retryLater();
        console.warn("samsarix-chat: could not get a token.", error);
        return;
      }
      if (this.#socket !== attempt) return;
      const url = this.#url("/ws");
      url.protocol = url.protocol.replace("http", "ws");
      if (!this.#token && this.getAttribute("username")) url.searchParams.set("username", this.getAttribute("username"));
      const socket = this.#socket = new WebSocket(url);
      socket.onmessage = ({ data }) => { if (this.#socket === socket) this.#receive(JSON.parse(data)); };
      socket.onclose = ({ code }) => { if (this.#socket === socket) this.#closed(code); };
    }

    #closed(code) {
      this.#socket = null;
      this.#parts.send.disabled = true;
      for (const name of [...this.#typists.keys()]) this.#setTypist(name, 0);
      if (FINAL_CLOSE.has(code)) return this.#setStatus("stopped", FINAL_CLOSE.get(code));
      // A refused token may simply have expired. Ask for a new one, but not forever.
      if (code === 4401 && ++this.#refusals >= 3) return this.#setStatus("stopped", "Sign-in was refused");
      this.#retryLater();
    }

    #retryLater() {
      this.#setStatus("connecting", "Reconnecting…");
      const delay = Math.min(500 * 2 ** this.#retry++, 15000) * (0.5 + Math.random() / 2);
      this.#retryTimer = setTimeout(() => this.#connect(), delay);
    }

    #command(command) {
      if (this.#socket?.readyState !== WebSocket.OPEN) return false;
      this.#socket.send(JSON.stringify(command));
      return true;
    }

    async #http(method, path, body) {
      const request = () => fetch(this.#url(path), {
        method,
        headers: {
          ...(body && { "Content-Type": "application/json" }),
          ...(this.#token && { Authorization: `Bearer ${this.#token}` }),
        },
        body: body && JSON.stringify(body),
      });
      let response = await request();
      if (response.status === 401 && this.#token) {
        this.#token = await this.#fetchToken();
        response = await request();
      }
      const result = response.status === 204 ? null : await response.json();
      if (!response.ok) throw new Error(result?.error?.message || `The server answered ${response.status}`);
      return result;
    }

    /** Run something the person asked for, and tell them if it fails. */
    async #attempt(action) {
      try { return await action(); } catch (error) { this.#note(error.message); }
    }

    // ---- events from the server -------------------------------------------------------------

    #receive(event) {
      switch (event.type) {
        case "auth.required":
          if (this.#token) this.#command({ type: "auth", token: this.#token });
          else { this.#disconnect(); this.#setStatus("stopped", "Sign in to chat"); }
          break;
        case "ready":
          this.#me = event.username;
          this.#parts.title.textContent = this.getAttribute("heading") || event.room.name;
          this.#parts.input.maxLength = event.max_message_chars;
          this.#setPeople(event.active_connections);
          break;
        case "history": this.#replaceHistory(event); break;
        case "message.created": this.#created(event.message); break;
        case "message.updated":
        case "message.deleted":
        case "message.reaction.updated":
        case "message.pin.updated":
          if (this.#messages.has(event.message.id)) {
            this.#messages.set(event.message.id, event.message);
            this.#renderAll();
          }
          break;
        case "presence.joined": this.#setPeople(event.active_connections); break;
        case "presence.left":
          this.#setPeople(event.active_connections);
          this.#setTypist(event.username, 0);
          break;
        case "typing.started": this.#setTypist(event.username, event.expires_in); break;
        case "typing.stopped": this.#setTypist(event.username, 0); break;
        case "room.frozen": this.#note("Only administrators can post for now"); break;
        case "room.unfrozen": this.#note("Everyone can post again"); break;
        case "error": this.#refused(event); break;
      }
    }

    #replaceHistory({ items, next_before: cursor }) {
      // Keep older pages the person already loaded when they still join up with the new snapshot.
      const joins = items.length > 0 && this.#messages.has(items[0].id);
      const older = joins ? [...this.#messages.values()].slice(0, [...this.#messages.keys()].indexOf(items[0].id)) : [];
      if (!older.length) this.#olderCursor = cursor;
      this.#messages = new Map([...older, ...items].map((message) => [message.id, message]));
      for (const message of items) this.#outbox.delete(message.client_message_id);
      this.#retry = this.#refusals = 0;
      this.#parts.send.disabled = false;
      this.#renderAll();
      this.#scrollToEnd();
      // Repeating a client_message_id never creates a duplicate, so unconfirmed messages can go again.
      for (const command of this.#outbox.values()) this.#command(command);
    }

    #created(message) {
      const mine = message.sender === this.#me;
      this.#outbox.delete(message.client_message_id);
      this.#messages.set(message.id, message);
      this.#setTypist(message.sender, 0);
      const follow = mine || this.#atEnd();
      this.#forgetOldest(follow);
      this.#renderAll();
      if (!mine) this.#parts.announcer.textContent = `${message.sender}: ${message.content}`;
      if (follow) this.#scrollToEnd(); else this.#parts.jump.hidden = false;
      if (!mine && this.#parts.panel.hidden) this.#setUnread(this.#unread + 1);
      this.dispatchEvent(new CustomEvent("samsarix-message", { detail: { message, mine }, bubbles: true, composed: true }));
    }

    /** Keep a tab that stays open for days from growing without end; older pages load again on request. */
    #forgetOldest(atEnd) {
      if (!atEnd || this.#messages.size <= MAX_MESSAGES) return;
      const kept = [...this.#messages].slice(-MAX_MESSAGES / 2);
      this.#messages = new Map(kept);
      this.#olderCursor = kept[0][0];
    }

    #refused({ code, message }) {
      if (code === "typing_rate_limit_exceeded") return;
      // Commands are answered in order, so a refusal belongs to the oldest unconfirmed message.
      const [id, command] = this.#outbox.entries().next().value ?? [];
      if (id) {
        this.#outbox.delete(id);
        if (!this.#parts.input.value) this.#parts.input.value = command.content;
        this.#renderAll();
      }
      this.#note(message);
    }

    // ---- what the person does ---------------------------------------------------------------

    #submit() {
      const content = this.#parts.input.value.trim();
      if (!content || this.#parts.send.disabled) return;
      if (this.#editing) {
        const id = this.#editing;
        this.#attempt(async () => {
          await this.#http("PATCH", `/messages/${id}`, { content });
          this.#cancelContext();
          this.#parts.input.value = "";
          this.#fitInput();
        });
        return;
      }
      const command = { type: "message", content, client_message_id: newId() };
      if (this.#replyTo) command.parent_message_id = this.#replyTo;
      if (!this.#command(command)) return;
      this.#outbox.set(command.client_message_id, command);
      clearTimeout(this.#typingTimer);
      this.#typingSent = 0;
      this.#parts.input.value = "";
      this.#fitInput();
      this.#cancelContext();
      this.#renderAll();
      this.#scrollToEnd();
    }

    #typingSignal() {
      clearTimeout(this.#typingTimer);
      const stop = () => { if (this.#typingSent) { this.#typingSent = 0; this.#command({ type: "typing", active: false }); } };
      if (!this.#parts.input.value) return stop();
      // The server forgets a typist after a few seconds, so repeat the signal while they keep going.
      if (!this.#editing && Date.now() - this.#typingSent > 4000 && this.#command({ type: "typing", active: true })) {
        this.#typingSent = Date.now();
      }
      this.#typingTimer = setTimeout(stop, 4000);
    }

    #react(message, key) {
      return this.#attempt(async () => {
        const path = `/messages/${message.id}/reactions/${key}`;
        const actor = this.#token ? {} : { reactor: this.#me };
        // History only carries counts, so "did I already react?" is answered by the server.
        if (!(await this.#http("PUT", path, actor)).changed) await this.#http("DELETE", path, actor);
      });
    }

    #setContext(kind, message) {
      this.#replyTo = kind === "reply" ? message.parent_message_id || message.id : null;
      this.#editing = kind === "edit" ? message.id : null;
      this.#parts.contextText.textContent = kind === "reply" ? `Replying to ${message.sender}: ${message.content}` : "Editing your message";
      this.#parts.context.hidden = false;
      if (kind === "edit") { this.#parts.input.value = message.content; this.#fitInput(); }
      this.#parts.input.focus();
    }

    #cancelContext() {
      this.#replyTo = this.#editing = null;
      if (this.#parts) this.#parts.context.hidden = true;
    }

    #loadOlder() {
      return this.#attempt(async () => {
        const { older, log } = this.#parts;
        older.disabled = true;
        try {
          const room = this.room;
          const page = await this.#http("GET", `/messages?limit=50&before=${encodeURIComponent(this.#olderCursor)}`);
          if (room !== this.room) return;
          this.#olderCursor = page.next_before;
          this.#messages = new Map([...page.items.map((message) => [message.id, message]), ...this.#messages]);
          const fromEnd = log.scrollHeight - log.scrollTop;
          this.#renderAll();
          log.scrollTop = log.scrollHeight - fromEnd;  // keep the message they were reading in place
        } finally { older.disabled = false; }
      });
    }

    // ---- drawing ----------------------------------------------------------------------------

    #build() {
      const root = this.attachShadow({ mode: "open" });
      try {
        const sheet = new CSSStyleSheet();  // works under a strict Content-Security-Policy
        sheet.replaceSync(CSS);
        root.adoptedStyleSheets = [sheet];
      } catch { root.append(el("style", "", CSS)); }

      const panel = el("section", "panel");
      const header = el("header");
      const title = el("h2", "", this.getAttribute("heading") || this.room);
      const status = el("span", "status");
      status.setAttribute("role", "status");
      header.append(title, status);
      panel.setAttribute("aria-label", "Chat");

      const log = el("ol", "log");
      log.tabIndex = 0;
      log.onscroll = () => { if (this.#atEnd()) jump.hidden = true; };
      const older = button("older", "Show older messages", "", () => this.#loadOlder());
      const jump = button("jump", "New messages ↓", "", () => this.#scrollToEnd());
      jump.hidden = true;

      // The log is redrawn as a whole, so a separate line tells screen readers only what is new.
      const announcer = el("div", "announcer");
      announcer.setAttribute("aria-live", "polite");
      const typing = el("div", "typing");
      typing.setAttribute("role", "status");
      const context = el("div", "context");
      const contextText = el("span");
      context.append(contextText, button("", "✕", "Cancel", () => {
        if (this.#editing) { input.value = ""; this.#fitInput(); }
        this.#cancelContext();
      }));
      context.hidden = true;

      const form = el("form");
      const input = el("textarea");
      input.rows = 1;
      input.placeholder = this.getAttribute("placeholder") || "Write a message";
      input.setAttribute("aria-label", "Message");
      input.oninput = () => { this.#fitInput(); this.#typingSignal(); };
      input.onkeydown = (event) => {
        // isComposing: Enter also confirms a word in Japanese, Chinese and Korean keyboards.
        if (event.key === "Enter" && !event.shiftKey && !event.isComposing) { event.preventDefault(); this.#submit(); }
        if (event.key === "Escape" && !context.hidden) context.querySelector("button").click();
      };
      const send = el("button", "send", "Send");
      send.disabled = true;
      form.append(input, send);
      form.onsubmit = (event) => { event.preventDefault(); this.#submit(); };
      panel.append(header, log, announcer, jump, typing, context, form);
      root.append(panel);

      const launch = button("launch", "💬", "Open or close the chat", () => this.toggle());
      const badge = el("span", "badge");
      badge.hidden = true;
      launch.append(badge);
      panel.hidden = this.hasAttribute("launcher");
      launch.hidden = !panel.hidden;
      launch.setAttribute("aria-expanded", "false");
      root.append(launch);
      this.#parts = { panel, title, status, log, announcer, older, jump, typing, context, contextText, input, send, launch, badge };
    }

    #fitInput() {
      const { input } = this.#parts;
      input.style.height = "auto";
      input.style.height = `${input.scrollHeight + 2}px`;
    }

    #atEnd() {
      const { log } = this.#parts;
      return log.scrollHeight - log.scrollTop - log.clientHeight < 60;
    }

    #scrollToEnd() {
      this.#parts.log.scrollTop = this.#parts.log.scrollHeight;
      this.#parts.jump.hidden = true;
    }

    #setStatus(state, text) {
      this.#parts.status.dataset.state = state;
      this.#parts.status.textContent = text;
      if (state !== "online") this.#parts.send.disabled = true;
      this.dispatchEvent(new CustomEvent("samsarix-status", { detail: { state, text }, bubbles: true, composed: true }));
    }

    #setPeople(count) { this.#setStatusOnline(`${count} here`); }

    #setStatusOnline(text) {
      const was = this.#parts.status.dataset.state;
      if (was === "online") this.#parts.status.textContent = text; else this.#setStatus("online", text);
    }

    #setUnread(count) {
      this.#unread = count;
      this.#parts.badge.textContent = count > 99 ? "99+" : String(count);
      this.#parts.badge.hidden = count === 0;
    }

    #setTypist(name, seconds) {
      clearTimeout(this.#typists.get(name));
      this.#typists.delete(name);
      if (seconds && name !== this.#me) this.#typists.set(name, setTimeout(() => this.#setTypist(name, 0), seconds * 1000));
      const names = [...this.#typists.keys()];
      this.#parts.typing.textContent = names.length === 0 ? ""
        : names.length > 2 ? "Several people are typing…"
        : `${names.join(" and ")} ${names.length > 1 ? "are" : "is"} typing…`;
    }

    #note(text) {
      const follow = this.#atEnd();
      this.#parts.log.append(el("li", "note", text));
      if (follow) this.#scrollToEnd();
    }

    #renderAll() {
      if (!this.#parts) return;
      const { log, older } = this.#parts;
      const position = log.scrollTop;
      const rows = [];
      if (this.#olderCursor) { const row = el("li"); row.append(older); rows.push(row); }
      let previous = null;
      for (const message of this.#messages.values()) {
        const at = new Date(message.created_at);
        if (!previous || new Date(previous.created_at).toDateString() !== at.toDateString()) {
          rows.push(el("li", "day", at.toLocaleDateString([], { weekday: "long", month: "long", day: "numeric" })));
          previous = null;
        }
        rows.push(this.#row(message, previous));
        previous = message;
      }
      for (const command of this.#outbox.values()) {
        rows.push(this.#row({ ...command, sender: this.#me, created_at: new Date(), pending: true }, null));
      }
      log.replaceChildren(...rows);
      log.scrollTop = position;
    }

    #row(message, previous) {
      const mine = message.sender === this.#me;
      const follows = previous?.sender === message.sender && !message.parent_message_id
        && new Date(message.created_at) - new Date(previous.created_at) < GROUP_WINDOW_MS;
      const row = el("li", "message");
      row.classList.toggle("mine", mine);
      row.classList.toggle("follows", follows);
      row.classList.toggle("gone", Boolean(message.deleted_at));
      row.classList.toggle("pending", Boolean(message.pending));

      const avatar = el("span", "avatar", initials(message.sender));
      avatar.style.background = `hsl(${hue(message.sender)} 45% 42%)`;
      avatar.setAttribute("aria-hidden", "true");
      const body = el("div", "body");
      const who = el("div", "who");
      who.append(el("b", "", mine ? "You" : message.sender));
      if (message.metadata?.bot === true) who.append(el("span", "tag", "bot"));
      who.append(` ${new Date(message.created_at).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" })}`);

      const bubble = el("div", "bubble");
      const parent = this.#messages.get(message.parent_message_id);
      if (parent && !message.deleted_at) {
        bubble.append(el("span", "quote", parent.deleted_at ? "Deleted message" : `${parent.sender}: ${parent.content}`));
      }
      if (message.deleted_at) bubble.append("Message deleted"); else writeLinked(bubble, message.content);
      body.append(who, bubble);
      if (message.edited_at && !message.deleted_at) body.append(el("span", "edited", "edited"));
      if (message.attachments?.length) {
        body.append(el("div", "files", `📎 ${message.attachments.map((file) => file.name).join(", ")}`));
      }
      if (message.reactions?.length) {
        const reactions = el("div", "reactions");
        for (const { key, count } of message.reactions) {
          reactions.append(button("", `${REACTIONS.get(key) ?? `:${key}:`} ${count}`, `React with ${key}`, () => this.#react(message, key)));
        }
        body.append(reactions);
      }
      row.append(avatar, body);
      if (!message.deleted_at && !message.pending) row.append(this.#actions(message, mine));
      return row;
    }

    #actions(message, mine) {
      const actions = el("div", "actions");
      for (const [key, emoji] of [...REACTIONS].slice(0, 4)) {
        actions.append(button("", emoji, `React with ${key}`, () => this.#react(message, key)));
      }
      actions.append(button("", "↩", "Reply", () => this.#setContext("reply", message)));
      if (mine) {
        actions.append(
          button("", "✎", "Edit", () => this.#setContext("edit", message)),
          button("", "🗑", "Delete", () => {
            if (confirm("Delete this message for everyone?")) this.#attempt(() => this.#http("DELETE", `/messages/${message.id}`));
          }),
        );
      }
      return actions;
    }
  }

  customElements.define("samsarix-chat", SamsarixChat);
})();
