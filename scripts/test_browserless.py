r"""Standalone Browserless API test script for probing a single public social profile URL.

Usage:
    1. Add BROWSERLESS_TOKEN=your_token to .env (or set it in your environment).
    2. Run:
       .\.venv\Scripts\python.exe scripts\test_browserless.py "https://www.instagram.com/natgeo/"
"""

from __future__ import annotations

import argparse
import html
import json
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path


def load_env_token() -> tuple[str, str]:
    """Read BROWSERLESS_TOKEN / BROWSERLESS_API_KEY and optional BROWSERLESS_BASE_URL from env or .env."""
    env_map: dict[str, str] = {}
    env_path = Path(__file__).resolve().parent.parent / ".env"
    if env_path.is_file():
        for line in env_path.read_text(encoding="utf-8", errors="ignore").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            env_map[k.strip()] = v.strip().strip('"').strip("'")

    token = (
        os.environ.get("BROWSERLESS_TOKEN")
        or os.environ.get("BROWSERLESS_API_KEY")
        or env_map.get("BROWSERLESS_TOKEN")
        or env_map.get("BROWSERLESS_API_KEY")
        or ""
    )
    base_url = (
        os.environ.get("BROWSERLESS_BASE_URL")
        or env_map.get("BROWSERLESS_BASE_URL")
        or "https://production-sfo.browserless.io"
    ).rstrip("/")
    return token, base_url


def extract_meta(raw_html: str) -> dict[str, str]:
    title_match = re.search(r"<title[^>]*>(.*?)</title>", raw_html, flags=re.IGNORECASE | re.DOTALL)
    title = html.unescape(title_match.group(1).strip()) if title_match else ""

    def meta(name: str) -> str:
        pat = re.compile(
            rf'<meta[^>]+(?:name|property)=["\']{re.escape(name)}["\'][^>]+content=["\']([^"\']*)["\']',
            flags=re.IGNORECASE,
        )
        m = pat.search(raw_html)
        if not m:
            pat_rev = re.compile(
                rf'<meta[^>]+content=["\']([^"\']*)["\'][^>]+(?:name|property)=["\']{re.escape(name)}["\']',
                flags=re.IGNORECASE,
            )
            m = pat_rev.search(raw_html)
        return html.unescape(m.group(1).strip()) if m else ""

    return {
        "title": title,
        "og:title": meta("og:title"),
        "description": meta("description") or meta("og:description"),
    }


def strip_text(raw_html: str) -> str:
    cleaned = re.sub(r"<(script|style|noscript)[^>]*>.*?</\1>", " ", raw_html, flags=re.IGNORECASE | re.DOTALL)
    cleaned = re.sub(r"<[^>]+>", " ", cleaned)
    cleaned = html.unescape(cleaned)
    return re.sub(r"\s+", " ", cleaned).strip()


def main() -> int:
    parser = argparse.ArgumentParser(description="Test fetching a public profile via Browserless /content API.")
    parser.add_argument("url", help="Public profile URL to test (Instagram, X, LinkedIn, etc.)")
    parser.add_argument("--base-url", default=None, help="Override Browserless base URL")
    parser.add_argument("--stealth", action="store_true", help="Enable Browserless stealth=true query param")
    parser.add_argument("--residential", action="store_true", help="Enable proxy=residential (if plan supports it)")
    args = parser.parse_args()

    token, default_base = load_env_token()
    if not token:
        print("ERROR: Set BROWSERLESS_TOKEN (or BROWSERLESS_API_KEY) in .env or environment.", file=sys.stderr)
        return 1

    base_url = (args.base_url or default_base).rstrip("/")
    query: dict[str, str] = {"token": token}
    if args.stealth:
        query["stealth"] = "true"
    if args.residential:
        query["proxy"] = "residential"

    endpoint = f"{base_url}/content?{urllib.parse.urlencode(query)}"
    payload = json.dumps(
        {
            "url": args.url,
            "gotoOptions": {"waitUntil": "networkidle2", "timeout": 30000},
        }
    ).encode("utf-8")

    req = urllib.request.Request(
        endpoint,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )

    try:
        with urllib.request.urlopen(req, timeout=45) as resp:
            status = resp.status
            body = resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        err_body = exc.read().decode("utf-8", errors="replace")[:500]
        print(f"HTTP {exc.code} from Browserless: {err_body}", file=sys.stderr)
        return 1
    except urllib.error.URLError as exc:
        print(f"Network error calling Browserless: {exc.reason}", file=sys.stderr)
        return 1

    meta = extract_meta(body)
    text = strip_text(body)
    lowered = text.lower()
    wall_hits = [
        kw
        for kw in ("log in", "login", "sign in", "authwall", "join linkedin", "something went wrong", "checkpoint")
        if kw in lowered
    ]

    print(f"Status: {status}")
    print(f"HTML bytes: {len(body)}")
    print(f"Title: {meta['title']}")
    print(f"OG Title: {meta['og:title']}")
    print(f"Description: {meta['description']}")
    print(f"Login/Block indicators: {wall_hits or 'None detected'}")
    print(f"Text preview: {text[:400]}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
