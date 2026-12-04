import os
import time
import asyncio
import urllib.parse
from collections import OrderedDict
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse, RedirectResponse
import httpx
import yt_dlp

# Render Environment Variables mein API_KEY set kar sakte hain, warna default chalega
API_KEY = os.getenv("API_KEY", "ASHISH_SUPER_FAST_2026")

# Memory-safe LRU Cache (Max 500 songs, 2 Hours TTL) - Render 512MB RAM ke liye safe
CACHE = OrderedDict()
MAX_CACHE_SIZE = 500
CACHE_TTL = 7200

http_client: httpx.AsyncClient = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global http_client
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    }
    http_client = httpx.AsyncClient(timeout=8.0, headers=headers, follow_redirects=True)
    yield
    await http_client.aclose()


app = FastAPI(title="Super-Fast Hybrid Music API", lifespan=lifespan)

# Web apps aur mini apps se direct call karne ke liye CORS enabled
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET"],
    allow_headers=["*"],
)


def verify_key(key: str):
    if key != API_KEY:
        raise HTTPException(status_code=403, detail="Invalid API Key")


def set_cache(key: str, value: dict):
    if key in CACHE:
        CACHE.move_to_end(key)
    CACHE[key] = (value, time.time())
    if len(CACHE) > MAX_CACHE_SIZE:
        CACHE.popitem(last=False)


async def search_jiosaavn(query: str):
    """Primary Engine: Fast 320kbps HD audio (Zero Cookie)"""
    search_url = (
        f"https://www.jiosaavn.com/api.php?__call=search.getResults"
        f"&p=1&q={urllib.parse.quote(query)}&_format=json&_marker=0&ctx=web6dot0"
    )
    try:
        resp = await http_client.get(search_url)
        results = resp.json().get("results", [])
        if not results:
            return None

        song = results[0]
        encrypted_url = song.get("more_info", {}).get("encrypted_media_url")
        if not encrypted_url:
            return None

        auth_url = (
            f"https://www.jiosaavn.com/api.php?__call=song.generateAuthToken"
            f"&url={urllib.parse.quote(encrypted_url)}&bitrate=320&api_version=4"
            f"&_format=json&ctx=web6dot0&_marker=0"
        )
        auth_resp = await http_client.get(auth_url)
        stream_link = auth_resp.json().get("auth_url")
        if not stream_link:
            return None

        return {
            "source": "jiosaavn",
            "id": song.get("id"),
            "title": song.get("title"),
            "duration": int(song.get("more_info", {}).get("duration", 0)),
            "thumbnail": song.get("image", "").replace("150x150", "500x500"),
            "artist": song.get("more_info", {}).get("music", "JioSaavn"),
            "stream_url": stream_link,
        }
    except Exception:
        return None


def _extract_ytdlp(search_target: str):
    """Runs yt-dlp in background threadpool without blocking server"""
    ydl_opts = {
        "format": "bestaudio[ext=m4a]/bestaudio/best",
        "noplaylist": True,
        "quiet": True,
        "no_warnings": True,
        "geo_bypass": True,
        "extractor_args": {
            "youtube": {
                "player_client": ["android", "ios"],
                "player_skip": ["webpage", "configs"],
            }
        },
    }
    if os.path.exists("cookies.txt") and os.path.getsize("cookies.txt") > 0:
        ydl_opts["cookiefile"] = "cookies.txt"

    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(search_target, download=False)
        track = info["entries"][0] if "entries" in info and info["entries"] else info
        if not track:
            return None

        return {
            "source": "soundcloud" if search_target.startswith("scsearch") else "youtube",
            "id": track.get("id"),
            "title": track.get("title"),
            "duration": track.get("duration") or 0,
            "thumbnail": track.get("thumbnail"),
            "artist": track.get("uploader") or "Unknown",
            "stream_url": track.get("url"),
        }


async def search_fallback(query: str, force_yt: bool = False):
    """Backup Engine: SoundCloud (Zero Block) + YouTube"""
    loop = asyncio.get_running_loop()

    if query.startswith("http") or force_yt:
        target = query if query.startswith("http") else f"ytsearch1:{query}"
        return await loop.run_in_executor(None, _extract_ytdlp, target)

    try:
        sc_res = await loop.run_in_executor(None, _extract_ytdlp, f"scsearch1:{query}")
        if sc_res and sc_res.get("stream_url"):
            return sc_res
    except Exception:
        pass

    try:
        return await loop.run_in_executor(None, _extract_ytdlp, f"ytsearch1:{query}")
    except Exception:
        return None


@app.get("/")
@app.head("/")
def health_check():
    """Supports both GET and HEAD for UptimeRobot & Render checks"""
    return {"status": "online", "engine": "Super-Fast Hybrid Music API"}


@app.get("/search")
async def search_song(
    query: str = Query(..., description="Song name or URL"),
    key: str = Query(..., description="API Key"),
    source: str = Query("auto", description="auto | saavn | youtube"),
):
    verify_key(key)
    clean_query = query.strip()
    cache_key = f"{source}:{clean_query.lower()}"

    if cache_key in CACHE:
        cached_data, ts = CACHE[cache_key]
        if time.time() - ts < CACHE_TTL:
            return {"cached": True, **cached_data}

    result = None
    if not clean_query.startswith("http") and source in ("auto", "saavn"):
        result = await search_jiosaavn(clean_query)

    if not result and source in ("auto", "youtube"):
        result = await search_fallback(clean_query, force_yt=(source == "youtube"))

    if not result or not result.get("stream_url"):
        raise HTTPException(status_code=404, detail="Song not found")

    set_cache(cache_key, result)
    return {"cached": False, **result}


@app.get("/stream")
async def stream_audio(
    query: str = Query(..., description="Song name or URL"),
    key: str = Query(..., description="API Key"),
):
    """Direct Audio Stream for Telegram VC (PyTgCalls)"""
    song = await search_song(query=query, key=key, source="auto")
    stream_url = song["stream_url"]

    if song["source"] == "jiosaavn":
        return RedirectResponse(url=stream_url)

    async def chunk_generator():
        async with httpx.AsyncClient(timeout=None, follow_redirects=True) as stream_client:
            async with stream_client.stream("GET", stream_url) as r:
                async for chunk in r.aiter_bytes(chunk_size=65536):
                    yield chunk

    return StreamingResponse(chunk_generator(), media_type="audio/mp4")
