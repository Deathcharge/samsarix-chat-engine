"""Serve a small chat page next to the engine: open it in two tabs and talk to yourself.

Run from the repository root after ``python -m pip install .``::

    python examples/04_browser_demo.py

The page is a demonstration of the HTTP and WebSocket contracts, not a product frontend.
It runs without credentials, so this script only ever binds to loopback.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import uvicorn
from fastapi.responses import FileResponse

from samsarix_chat_engine import Settings, create_app

PAGE = Path(__file__).with_name("browser_demo.html")
DATABASE = Path("data/browser-demo.db")

app = create_app(Settings(database_path=DATABASE))


@app.get("/demo", include_in_schema=False)
async def demo() -> FileResponse:
    return FileResponse(PAGE, media_type="text/html")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run the Samsarix Chat Engine browser demo on loopback.")
    parser.add_argument("--port", type=int, default=8000, help="loopback port (default: 8000)")
    args = parser.parse_args()
    print(f"Open http://127.0.0.1:{args.port}/demo in two browser tabs. Press Ctrl+C to stop.", flush=True)
    uvicorn.run(app, host="127.0.0.1", port=args.port, log_level="warning", ws_max_size=16_384)
