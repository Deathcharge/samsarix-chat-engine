# The chat element

`<samsarix-chat>` puts a room on any web page. It is one JavaScript file that the engine serves itself, with no build step and no dependencies, so it works in plain HTML, in a server-rendered page, and inside React, Vue or Svelte.

```html
<script src="https://chat.example.com/embed/samsarix-chat.js"></script>
<samsarix-chat room="general" token-url="/chat-token"></samsarix-chat>
```

People can write, reply, react, edit and delete their own messages, load older pages, and see who is typing. The element reconnects by itself, sends unconfirmed messages again without creating duplicates, and follows the page's light or dark mode.

To look at it first, run `samsarix-chat demo`.

## Who is writing

**On your own machine**, a service without credentials accepts any name:

```html
<samsarix-chat room="general" username="Ana"></samsarix-chat>
```

**In a real deployment**, your application decides who may enter which room and hands out a short-lived token. Set `SAMSARIX_CHAT_TOKEN_SIGNING_SECRET` on both sides, then add one address to your application. In FastAPI:

```python
from samsarix_chat_engine import AccessTokenService

tokens = AccessTokenService(signing_secret, issuer="samsarix-chat-engine", audience="samsarix-chat")


@app.post("/chat-token")
async def chat_token(body: TokenRequest, user: CurrentUser) -> dict[str, str]:
    if not user.may_enter(body.room):  # your rule
        raise HTTPException(403)
    token = tokens.issue(user.id, rooms=[body.room], permissions=["room:read", "room:write"], expires_in_seconds=900)
    return {"token": token}
```

The element sends `POST` with `{"room": "general"}` to `token-url` and expects `{"token": "..."}` back. It asks again for every connection and when a token has expired. Any language that can sign a JWT works; see [Identity and room authorization](AUTHORIZATION.md).

If your framework needs more than that, such as a CSRF header, give the element a function:

```html
<script>
  document.querySelector("samsarix-chat").getToken = async ({ room }) => {
    const response = await fetch(`/chat-token/${room}`, { method: "POST", headers: { "X-CSRF-Token": csrf } });
    return (await response.json()).token;
  };
</script>
```

Never put the operator API key in a page.

## When the page lives on another address

Until you list addresses, the engine only accepts pages on `localhost` and `127.0.0.1`, on any port. A page opened straight from a file has no address, so serve it, for example with `python -m http.server 3000`. For everything else, list your site:

```bash
SAMSARIX_CHAT_ALLOWED_ORIGINS=https://www.example.com,https://app.example.com
```

From then on only the listed addresses work. List the page's address even when the page and the engine share a domain. If the page has a Content-Security-Policy, allow the engine in `script-src` and `connect-src` (both `https:` and `wss:`). Inline styles do not need to be allowed.

## Attributes

| Attribute | Meaning |
| --- | --- |
| `room` | Room ID. Required, and the room must already exist. |
| `token-url` | Address on your site that returns a token for the signed-in person |
| `username` | Display name, only for a service without credentials |
| `server` | Address of the engine. Defaults to where the script came from; set it if you host the file yourself. |
| `launcher` | Show a round button in the corner that opens the chat, with an unread count |
| `heading` | Title. Defaults to the room's name. |
| `placeholder` | Hint in the empty message box |
| `theme` | `light` or `dark`. Defaults to the page's own color scheme. |

Changing `room`, `server`, `username` or `token-url` reconnects.

## Look

The element is 480 pixels high unless you say otherwise. Set its size with ordinary CSS and its colors with variables:

```css
samsarix-chat {
  height: 600px;
  --samsarix-accent: #0d7f6c;
  --samsarix-accent-text: #fff;
  --samsarix-radius: 4px;
  --samsarix-font: "Inter", sans-serif;
}
```

`--samsarix-background`, `--samsarix-text`, `--samsarix-muted`, `--samsarix-line` and `--samsarix-bubble` are there too.

## Events and methods

```javascript
const chat = document.querySelector("samsarix-chat");
chat.addEventListener("samsarix-message", ({ detail }) => {
  if (!detail.mine) document.title = `New message from ${detail.message.sender}`;
});
chat.addEventListener("samsarix-status", ({ detail }) => console.log(detail.state, detail.text));
chat.toggle(true); // open a launcher chat; toggle(false) closes it
```

`state` is `connecting`, `online` or `stopped`. A stopped chat says why, for example that the room is archived, and does not try again until an attribute or `getToken` changes.

## Limits

- It is one room. A list of rooms is yours to draw; [`POST /v1/read-states/query`](API_REFERENCE.md) gives you unread counts for it.
- Files show by name only, because the engine does not host them. Pins, read receipts and search are in the API and not in the element.
- It needs a browser from 2024 or later (Chrome 123, Safari 17.5, Firefox 120).
- Message text is always shown as text, never as HTML. Plain `http` and `https` addresses become links.

For a client of your own design, use the [TypeScript client](../clients/typescript/README.md), or read [`examples/browser_demo.html`](../examples/browser_demo.html), which speaks the protocol by hand in one short page.
