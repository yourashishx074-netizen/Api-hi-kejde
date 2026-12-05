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

CACHE = OrderedDict()
MAX_CACHE_SIZE = 600
CACHE_TTL = 7200

http_client: httpx.AsyncClient = None

SAAVN_MIRRORS = [
    "https://saavn.dev/api",
    "https://jiosaavn-api-privatecvc2.vercel.app",
    "https://saavn.sumit.co/api",
]


@asynccontextmanager
async def lifespan(app: FastAPI):
    global http_client
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    }
    http_client = httpx.AsyncClient(timeout=5.0, headers=headers, follow_redirects=True)
    yield
    await http_client.aclose()


app = FastAPI(title="Ashish Music & Video API V2 Pro", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET"],
    allow_headers=["*"],
)


def verify_key(key: str):
    if key != API_KEY:
        raise HTTPException(status_code=403, detail="Invalid API Key")


def set_cache(key: str, value):
    if key in CACHE:
        CACHE.move_to_end(key)
    CACHE[key] = (value, time.time())
    if len(CACHE) > MAX_CACHE_SIZE:
        CACHE.popitem(last=False)


def get_cache(key: str):
    if key in CACHE:
        val, ts = CACHE[key]
        if time.time() - ts < CACHE_TTL:
            return val
    return None


def _parse_saavn_song(song: dict):
    download_urls = song.get("downloadUrl", [])
    audio_link = download_urls[-1].get("url") or download_urls[-1].get("link") if download_urls else None
    if not audio_link:
        return None

    images = song.get("image", [])
    thumb = (images[-1].get("url") or images[-1].get("link")) if images else ""

    artists_obj = song.get("artists", {})
    if isinstance(artists_obj, dict):
        primary = artists_obj.get("primary", [])
        artist_name = ", ".join([a.get("name", "") for a in primary[:2]]) or "JioSaavn"
    else:
        artist_name = song.get("primaryArtists") or "JioSaavn"

    return {
        "source": "jiosaavn",
        "id": song.get("id"),
        "title": song.get("name") or song.get("title"),
        "duration": int(song.get("duration") or 0),
        "thumbnail": thumb,
        "artist": artist_name,
        "stream_url": audio_link,
    }


async def _query_mirror(base_url: str, query: str, limit: int):
    url = f"{base_url}/search/songs?query={urllib.parse.quote(query)}&limit={limit}"
    resp = await http_client.get(url)
    if resp.status_code != 200:
        return None
    data = resp.json()
    raw_results = data.get("data", {}).get("results", [])
    parsed = [_parse_saavn_song(s) for s in raw_results]
    clean = [p for p in parsed if p]
    return clean if clean else None


async def race_jiosaavn(query: str, limit: int = 1):
    """Races all JioSaavn mirrors simultaneously and returns the fastest valid response"""
    tasks = [asyncio.create_task(_query_mirror(m, query, limit)) for m in SAAVN_MIRRORS]
    try:
        for coro in asyncio.as_completed(tasks):
            res = await coro
            if res:
                for t in tasks:
                    if not t.done():
                        t.cancel()
                return res
    except Exception:
        pass
    return []


def _extract_ytdlp(search_target: str, want_video: bool = False):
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
    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(search_target, download=False)
        entries = info.get("entries", [info]) if "entries" in info else [info]
        results = []
        for track in entries:
            if not track or not track.get("url"):
                continue
            results.append({
                "source": "soundcloud" if search_target.startswith("scsearch") else "youtube",
                "id": track.get("id"),
                "title": track.get("title"),
                "duration": track.get("duration") or 0,
                "thumbnail": track.get("thumbnail"),
                "artist": track.get("uploader") or "Unknown",
                "stream_url": track.get("url"),
            })
        return results


async def fetch_yt_or_sc(query: str, want_video: bool = False, limit: int = 1):
    loop = asyncio.get_running_loop()
    if want_video or query.startswith("http"):
        target = query if query.startswith("http") else f"ytsearch{limit}:{query}"
        try:
            return await loop.run_in_executor(None, _extract_ytdlp, target, want_video)
        except Exception:
            return []

    try:
        sc = await loop.run_in_executor(None, _extract_ytdlp, f"scsearch{limit}:{query}", False)
        if sc:
            return sc
    except Exception:
        pass

    try:
        return await loop.run_in_executor(None, _extract_ytdlp, f"ytsearch{limit}:{query}", False)
    except Exception:
        return []


@app.get("/")
@app.head("/")
def health_check():
    return {"status": "online", "version": "V2 Pro", "features": ["multi-search", "lyrics", "trending", "audio-video"]}


@app.get("/search")
async def search_media(
    query: str = Query(..., description="Song/Video name or URL"),
    key: str = Query(..., description="API Key"),
    type: str = Query("audio", description="audio | video"),
    limit: int = Query(1, ge=1, le=15, description="Number of results (1-15)"),
):
    verify_key(key)
    clean_query = query.strip()
    want_video = type.lower() == "video"
    cache_key = f"search:{type.lower()}:{limit}:{clean_query.lower()}"

    cached = get_cache(cache_key)
    if cached:
        return {"cached": True, **cached}

    results = []
    if want_video:
        results = await fetch_yt_or_sc(clean_query, want_video=True, limit=limit)
    else:
        if not clean_query.startswith("http"):
            results = await race_jiosaavn(clean_query, limit=limit)
        if not results:
            results = await fetch_yt_or_sc(clean_query, want_video=False, limit=limit)

    if not results:
        raise HTTPException(status_code=404, detail="No results found")

    # Backward compatible: top result fields at root + full 'results' array
    payload = {
        **results[0],
        "count": len(results),
        "results": results,
    }
    set_cache(cache_key, payload)
    return {"cached": False, **payload}


@app.get("/trending")
async def get_trending(
    key: str = Query(..., description="API Key"),
    limit: int = Query(10, ge=1, le=20),
):
    """Home page feed ke liye latest trending Hindi songs"""
    verify_key(key)
    cache_key = f"trending:{limit}"
    cached = get_cache(cache_key)
    if cached:
        return {"cached": True, "results": cached}

    results = await race_jiosaavn("Top Hindi Hits 2026", limit=limit)
    if not results:
        raise HTTPException(status_code=404, detail="Trending unavailable")

    set_cache(cache_key, results)
    return {"cached": False, "count": len(results), "results": results}


@app.get("/lyrics")
async def get_lyrics(
    query: str = Query(..., description="Song name + artist"),
    key: str = Query(..., description="API Key"),
):
    """Free synced & plain lyrics via LRCLIB"""
    verify_key(key)
    cache_key = f"lyrics:{query.strip().lower()}"
    cached = get_cache(cache_key)
    if cached:
        return {"cached": True, **cached}

    try:
        url = f"https://lrclib.net/api/search?q={urllib.parse.quote(query.strip())}"
        resp = await http_client.get(url)
        items = resp.json()
        if not items:
            raise HTTPException(status_code=404, detail="Lyrics not found")

        best = items[0]
        payload = {
            "title": best.get("trackName"),
            "artist": best.get("artistName"),
            "plain_lyrics": best.get("plainLyrics") or "",
            "synced_lyrics": best.get("syncedLyrics") or "",
        }
        set_cache(cache_key, payload)
        return {"cached": False, **payload}
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(status_code=404, detail="Lyrics fetch error")


@app.get("/stream")
async def stream_media(
    query: str = Query(..., description="Song/Video name or URL"),
    key: str = Query(..., description="API Key"),
    type: str = Query("audio", description="audio | video"),
):
    media = await search_media(query=query, key=key, type=type, limit=1)
    stream_url = media["stream_url"]

    if media["source"] in ("jiosaavn", "soundcloud") and ".m3u8" not in stream_url:
        return RedirectResponse(url=stream_url)

    mime = "video/mp4" if type.lower() == "video" else "audio/mp4"

    async def chunk_generator():
        async with httpx.AsyncClient(timeout=None, follow_redirects=True) as stream_client:
            async with stream_client.stream("GET", stream_url) as r:
                async for chunk in r.aiter_bytes(chunk_size=65536):
                    yield chunk

    return StreamingResponse(chunk_generator(), media_type=mime)
