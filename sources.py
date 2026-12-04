"""Multi-platform song finder. Tries sources in order, falls back if one fails.

Env vars:
  SOURCE_ORDER   default "jiosaavn,youtube,audius"
  JIOSAAVN_APIS  comma separated base URLs of a JioSaavn API (unofficial).
                 Default https://saavn.dev -- public hosts go down often, so
                 better deploy your own copy (open source "jiosaavn-api") and
                 put its URL here first.
"""
import os
import html
import asyncio

import httpx

client = httpx.AsyncClient(
    timeout=httpx.Timeout(25, connect=8),
    follow_redirects=True,
    headers={"User-Agent": "Mozilla/5.0"},
)

SOURCE_ORDER = [s.strip() for s in os.getenv("SOURCE_ORDER", "jiosaavn,youtube,audius").split(",") if s.strip()]
SAAVN_APIS = [u.strip().rstrip("/") for u in os.getenv("JIOSAAVN_APIS", "https://saavn.dev").split(",") if u.strip()]
APP_NAME = "musicbot"
MAX_BYTES = 48 * 1024 * 1024  # Telegram bot upload limit is 50 MB


async def jiosaavn(q: str):
    for base in SAAVN_APIS:
        try:
            r = await client.get(f"{base}/api/search/songs", params={"query": q, "limit": 5})
            r.raise_for_status()
            results = (r.json().get("data") or {}).get("results") or []
            for s in results:
                links = s.get("downloadUrl") or []
                if not links:
                    continue
                artists = ((s.get("artists") or {}).get("primary")) or []
                images = s.get("image") or []
                return {
                    "source": "jiosaavn",
                    "id": s["id"],
                    "title": html.unescape(s.get("name") or q),
                    "artist": html.unescape(", ".join(a["name"] for a in artists)) or None,
                    "duration": int(s["duration"]) if s.get("duration") else None,
                    "thumbnail": images[-1]["url"] if images else None,
                    "url": links[-1]["url"],  # highest quality is last
                    "ext": "m4a",
                }
        except Exception:
            continue
    return None


async def youtube(q: str):
    from main import resolve, _search_sync  # lazy import, avoids circular import

    results = await asyncio.to_thread(_search_sync, q, 5)
    # skip hour-long mixes / live streams
    results = [x for x in results if x.get("duration") and x["duration"] <= 1200]
    if not results:
        return None
    d = await resolve(results[0]["id"], "audio")
    return {
        "source": "youtube",
        "id": d["id"],
        "title": d["title"],
        "artist": d["artist"],
        "duration": d["duration"],
        "thumbnail": d["thumbnail"],
        "url": d["url"],
        "headers": d["headers"],
        "ext": "m4a",
    }


async def audius(q: str):
    r = await client.get(
        "https://api.audius.co/v1/tracks/search",
        params={"query": q, "limit": 1, "app_name": APP_NAME},
    )
    r.raise_for_status()
    data = r.json().get("data") or []
    if not data:
        return None
    t = data[0]
    art = t.get("artwork") or {}
    return {
        "source": "audius",
        "id": t["id"],
        "title": t.get("title") or q,
        "artist": (t.get("user") or {}).get("name"),
        "duration": t.get("duration"),
        "thumbnail": art.get("480x480") or art.get("150x150"),
        "url": f"https://api.audius.co/v1/tracks/{t['id']}/stream?app_name={APP_NAME}",
        "ext": "mp3",
    }


SOURCES = {"jiosaavn": jiosaavn, "youtube": youtube, "audius": audius}


async def get_by_id(source: str, song_id: str):
    """Rebuild a track after a restart / cache expiry."""
    if source == "youtube":
        from main import resolve

        d = await resolve(song_id, "audio")
        return {"source": "youtube", "id": d["id"], "title": d["title"], "artist": d["artist"],
                "duration": d["duration"], "thumbnail": d["thumbnail"], "url": d["url"],
                "headers": d["headers"], "ext": "m4a"}
    if source == "audius":
        return {"source": "audius", "id": song_id, "title": song_id, "ext": "mp3",
                "url": f"https://api.audius.co/v1/tracks/{song_id}/stream?app_name={APP_NAME}"}
    if source == "jiosaavn":
        for base in SAAVN_APIS:
            try:
                r = await client.get(f"{base}/api/songs/{song_id}")
                r.raise_for_status()
                s = (r.json().get("data") or [None])[0]
                if s and s.get("downloadUrl"):
                    return {"source": "jiosaavn", "id": song_id, "title": html.unescape(s.get("name", "")),
                            "url": s["downloadUrl"][-1]["url"], "ext": "m4a"}
            except Exception:
                continue
    return None


async def find_track(q: str, only: str | None = None):
    """Try each source in order; first one that works wins."""
    for name in ([only] if only else SOURCE_ORDER):
        fn = SOURCES.get(name)
        if not fn:
            continue
        try:
            track = await asyncio.wait_for(fn(q), timeout=15)
            if track:
                return track
        except Exception:
            continue
    return None


async def download(track: dict) -> bytes:
    buf = bytearray()
    async with client.stream("GET", track["url"], headers=track.get("headers") or {}) as r:
        r.raise_for_status()
        async for chunk in r.aiter_bytes(65536):
            buf += chunk
            if len(buf) > MAX_BYTES:
                raise ValueError("File too big")
    return bytes(buf)
              
