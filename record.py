from pathlib import Path
from playwright.sync_api import sync_playwright, expect
Path("out").mkdir(exist_ok=True); Path("site").mkdir()
Path("site/index.html").write_text("""<!doctype html><meta name=viewport content="width=device-width"><title>Fern & Pot</title>
<style>body{margin:0;font:16px/1.5 system-ui,sans-serif;background:#f4f1ea;color:#2b2a26}header{padding:22px 32px;font-weight:700;font-size:1.2rem}
main{padding:20px 32px}h1{font-size:2rem;margin:.2em 0}.g{display:grid;grid-template-columns:repeat(3,1fr);gap:18px;margin-top:22px}.g div{background:#e2ddcf;border-radius:14px;height:190px}
samsarix-chat{--samsarix-accent:#3c6e47}</style><header>Fern &amp; Pot</header><main><h1>Houseplants that forgive you</h1><p>Hard to kill, easy to love. Free delivery in town.</p><div class=g><div></div><div></div><div></div><div></div><div></div><div></div></div></main>
<script src="http://127.0.0.1:8000/embed/samsarix-chat.js"></script><samsarix-chat room="demo" username="Cleo" heading="Ask us anything" launcher></samsarix-chat>""")
import subprocess, sys, time, json, urllib.request
subprocess.Popen([sys.executable, "-m", "http.server", "3000", "--directory", "site"]); time.sleep(1)
with sync_playwright() as p:
    b = p.chromium.launch()
    page = b.new_context(viewport={"width": 900, "height": 620}, device_scale_factor=2, color_scheme="light").new_page()
    page.goto("http://127.0.0.1:3000")
    chat = page.locator("samsarix-chat")
    chat.get_by_label("Open or close the chat").click()
    expect(chat.locator(".status")).to_have_text("2 here")
    chat.evaluate("c => c.shadowRoot.querySelector('.panel').style.height = '430px'")
    def say(text):
        chat.get_by_label("Message", exact=True).fill(text); chat.get_by_label("Message", exact=True).press("Enter")
        expect(chat.locator(".message", has_text=text)).to_have_count(1)
    say("Is the fern safe for cats?")
    r = urllib.request.Request("http://127.0.0.1:8000/v1/rooms/demo/messages", json.dumps({"sender": "Marta", "content": "Yes, the Boston fern is. Keep the lilies away from them, though."}).encode(), {"Content-Type": "application/json"}); urllib.request.urlopen(r)
    expect(chat.locator(".message", has_text="Boston")).to_have_count(1)
    say("Perfect, I'll take two")
    page.evaluate("document.activeElement.blur()"); chat.evaluate("c => c.shadowRoot.activeElement?.blur()"); page.mouse.move(0, 0); page.wait_for_timeout(300)
    page.screenshot(path="out/launcher.png"); b.close()
