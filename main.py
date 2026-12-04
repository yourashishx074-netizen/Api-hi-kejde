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

API_KEY = os.getenv("API_KEY", "ASHISH_SUPER_FAST_2026")

# Memory-safe LRU Cache (Max 500 items, 2 Hours TTL)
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
    http_client = httpx.AsyncClient(timeout=5.0, headers=headers, follow_redirects=True)
    yield
    await http_client.aclose()


app = FastAPI(title="Ashish Ultra-Fast Audio & Video API", lifespan=lifespan)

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


async def fetch_jiosaavn(query: str):
    """Super-fast 320kbps HD Audio from JioSaavn Global Mirror"""
    try:
        url = f"https://saavn.dev/api/search/songs?query={urllib.parse.quote(query)}&limit=1"
        resp = await http_client.get(url)
        if resp.status_code != 200:
            return None

        results = resp.json().get("data", {}).get("results", [])
        if not results:
            return None

        song = results[0]
        download_urls = song.get("downloadUrl", [])
        audio_link = download_urls[-1].get("url") if download_urls else None
        if not audio_link:
            return None

        images = song.get("image", [])
        thumb = images[-1].get("url") if images else ""
        artists = song.get("artists", {}).get("primary", [])
        artist_name = artists[0].get("name") if artists else "JioSaavn"

        return {
            "source": "jiosaavn",
            "id": song.get("id"),
            "title": song.get("name"),
            "duration": int(song.get("duration") or 0),
            "thumbnail": thumb,
            "artist": artist_name,
            "audio_url": audio_link,
            "stream_url": audio_link,
            "video_url": None,
        }
    except Exception:
        return None


def _extract_ytdlp(search_target: str, want_video: bool = False):
    """Extracts direct progressive HTTP audio or video (720p/360p mp4)"""
    if want_video:
        fmt = "best[ext=mp4][height<=720][protocol^=http]/best[ext=mp4][protocol^=http]/best[protocol^=http]"
    else:
        fmt = "bestaudio[ext=m4a][protocol^=http]/bestaudio[ext=mp3][protocol^=http]/bestaudio[protocol^=http]/bestaudio"

    ydl_opts = {
        "format": fmt,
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

        media_url = track.get("url")
        return {
            "source": "soundcloud" if search_target.startswith("scsearch") else "youtube",
            "id": track.get("id"),
            "title": track.get("title"),
            "duration": track.get("duration") or 0,
            "thumbnail": track.get("thumbnail"),
            "artist": track.get("uploader") or "Unknown",
            "audio_url": media_url if not want_video else None,
            "stream_url": media_url,
            "video_url": media_url if want_video else None,
        }


async def fetch_yt_or_sc(query: str, want_video: bool = False):
    loop = asyncio.get_running_loop()

    # Video chahiye ya direct YouTube URL hai to seedha YouTube search karein
    if want_video or query.startswith("http"):
        target = query if query.startswith("http") else f"ytsearch1:{query}"
        try:
            return await loop.run_in_executor(None, _extract_ytdlp, target, want_video)
        except Exception:
            return None

    # Audio ke liye pehle SoundCloud (fast & zero block), phir YouTube
    try:
        sc = await loop.run_in_executor(None, _extract_ytdlp, f"scsearch1:{query}", False)
        if sc and sc.get("stream_url"):
            return sc
    except Exception:
        pass

    try:
        return await loop.run_in_executor(None, _extract_ytdlp, f"ytsearch1:{query}", False)
    except Exception:
        return None


@app.get("/")
@app.head("/")
def health_check():
    return {"status": "online", "engine": "Ultra-Fast Audio & Video Music API"}


@app.get("/search")
async def search_media(
    query: str = Query(..., description="Song/Video name or URL"),
    key: str = Query(..., description="API Key"),
    type: str = Query("audio", description="audio | video"),
):
    verify_key(key)
    clean_query = query.strip()
    want_video = type.lower() == "video"
    cache_key = f"{type.lower()}:{clean_query.lower()}"

    if cache_key in CACHE:
        cached_data, ts = CACHE[cache_key]
        if time.time() - ts < CACHE_TTL:
            return {"cached": True, **cached_data}

    result = None

    # Agar Video chahiye to seedha YouTube se MP4 video nikalein
    if want_video:
        result = await fetch_yt_or_sc(clean_query, want_video=True)
    else:
        # Audio ke liye pehle JioSaavn (320kbps), nahi mila to SC/YT
        if not clean_query.startswith("http"):
            result = await fetch_jiosaavn(clean_query)
        if not result:
            result = await fetch_yt_or_sc(clean_query, want_video=False)

    if not result or not result.get("stream_url"):
        raise HTTPException(status_code=404, detail=f"{type.capitalize()} not found")

    set_cache(cache_key, result)
    return {"cached": False, **result}


@app.get("/stream")
async def stream_media(
    query: str = Query(..., description="Song/Video name or URL"),
    key: str = Query(..., description="API Key"),
    type: str = Query("audio", description="audio | video"),
):
    """Direct playable Audio or Video stream for Telegram VC & Web Players"""
    media = await search_media(query=query, key=key, type=type)
    stream_url = media["stream_url"]

    # Direct redirect for fast CDN links (JioSaavn & progressive MP3/M4A)
    if media["source"] in ("jiosaavn", "soundcloud") and ".m3u8" not in stream_url:
        return RedirectResponse(url=stream_url)

    mime = "video/mp4" if type.lower() == "video" else "audio/mp4"

    async def chunk_generator():
        async with httpx.AsyncClient(timeout=None, follow_redirects=True) as stream_client:
            async with stream_client.stream("GET", stream_url) as r:
                async for chunk in r.aiter_bytes(chunk_size=65536):
                    yield chunk

    return StreamingResponse(chunk_generator(), media_type=mime)
