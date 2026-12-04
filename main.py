import os
import re
import asyncio
from contextlib import asynccontextmanager

import httpx
import yt_dlp
from cachetools import TTLCache
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import RedirectResponse, StreamingResponse
from starlette.background import BackgroundTask

from sources import find_track, get_by_id

API_KEY = os.getenv("API_KEY")  # optional: set on Render to protect the API
COOKIE_FILE = os.getenv("COOKIE_FILE", "/etc/secrets/cookies.txt")  # optional
VIDEO_ID_RE = re.compile(r"^[\w-]{11}$")

# Stream URLs live for a few hours; cache 30 min so repeat plays are instant.
resolve_cache = TTLCache(maxsize=2000, ttl=1800)
search_cache = TTLCache(maxsize=1000, ttl=600)
resolve_locks: dict[str, asyncio.Lock] = {}
play_cache = TTLCache(maxsize=3000, ttl=600)
track_cache = TTLCache(maxsize=5000, ttl=5 * 3600)


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.http = httpx.AsyncClient(timeout=None, follow_redirects=True)
    yield
    await app.state.http.aclose()


app = FastAPI(title="Music API", version="1.0.0", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["Content-Range", "Accept-Ranges", "Content-Length"],
)


def check_key(request: Request):
    if not API_KEY:
        return
    key = request.headers.get("x-api-key") or request.query_params.get("key")
    if key != API_KEY:
        raise HTTPException(401, "Invalid API key")


def check_id(video_id: str):
    if not VIDEO_ID_RE.match(video_id):
        raise HTTPException(400, "Invalid video id")


def base_opts(fmt: str | None = None, flat: bool = False) -> dict:
    opts = {
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "skip_download": True,
        "socket_timeout": 15,
        "retries": 2,
    }
    if fmt:
        opts["format"] = fmt
    if flat:
        opts["extract_flat"] = True
    if os.path.exists(COOKIE_FILE):
        opts["cookiefile"] = COOKIE_FILE
    return opts


def _resolve_sync(video_id: str, kind: str, height: int) -> dict:
    if kind == "audio":
        fmt = "bestaudio[ext=m4a]/bestaudio/best"
    else:
        fmt = (
            f"best[height<={height}][ext=mp4][vcodec!=none][acodec!=none]"
            f"/best[height<={height}][vcodec!=none][acodec!=none]/best"
        )
    try:
        with yt_dlp.YoutubeDL(base_opts(fmt)) as ydl:
            info = ydl.extract_info(
                f"https://www.youtube.com/watch?v={video_id}", download=False
            )
    except Exception as e:
        raise HTTPException(502, f"Could not fetch media: {str(e)[:200]}")
    return {
        "id": video_id,
        "title": info.get("title"),
        "artist": info.get("artist") or info.get("uploader"),
        "duration": info.get("duration"),
        "thumbnail": info.get("thumbnail"),
        "ext": info.get("ext"),
        "height": info.get("height"),
        "url": info["url"],
        "headers": info.get("http_headers") or {},
    }


async def resolve(video_id: str, kind: str, height: int = 720) -> dict:
    key = f"{kind}:{video_id}:{height}"
    if key in resolve_cache:
        return resolve_cache[key]
    lock = resolve_locks.setdefault(key, asyncio.Lock())
    async with lock:  # avoid duplicate yt-dlp work for the same song
        if key in resolve_cache:
            return resolve_cache[key]
        data = await asyncio.to_thread(_resolve_sync, video_id, kind, height)
        resolve_cache[key] = data
    resolve_locks.pop(key, None)
    return data


def _search_sync(q: str, limit: int) -> list[dict]:
    try:
        with yt_dlp.YoutubeDL(base_opts(flat=True)) as ydl:
            res = ydl.extract_info(f"ytsearch{limit}:{q}", download=False)
    except Exception as e:
        raise HTTPException(502, f"Search failed: {str(e)[:200]}")
    out = []
    for e in res.get("entries", []):
        if not e or not e.get("id"):
            continue
        thumbs = e.get("thumbnails") or []
        out.append(
            {
                "id": e["id"],
                "title": e.get("title"),
                "channel": e.get("channel") or e.get("uploader"),
                "duration": e.get("duration"),
                "thumbnail": thumbs[-1]["url"] if thumbs else None,
            }
        )
    return out


@app.get("/")
async def root():
    return {
        "status": "ok",
        "endpoints": [
            "/search?q=",
            "/info/{id}",
            "/audio/{id}  (JSON)",
            "/video/{id}?quality=720  (JSON)",
            "/stream/audio/{id}  (playable audio)",
            "/stream/video/{id}?quality=720  (playable video)",
        ],
    }


@app.get("/health")
async def health():
    return {"ok": True}


@app.get("/search")
async def search(request: Request, q: str = Query(..., min_length=1), limit: int = Query(10, ge=1, le=25)):
    check_key(request)
    key = f"{q.lower().strip()}:{limit}"
    if key not in search_cache:
        search_cache[key] = await asyncio.to_thread(_search_sync, q, limit)
    return {"query": q, "results": search_cache[key]}


@app.get("/info/{video_id}")
async def info(request: Request, video_id: str):
    check_key(request)
    check_id(video_id)
    d = await resolve(video_id, "audio")
    return {k: d[k] for k in ("id", "title", "artist", "duration", "thumbnail")}


@app.get("/audio/{video_id}")
async def audio_json(request: Request, video_id: str):
    check_key(request)
    check_id(video_id)
    d = await resolve(video_id, "audio")
    base = str(request.base_url).rstrip("/")
    return {
        "id": d["id"],
        "title": d["title"],
        "duration": d["duration"],
        "thumbnail": d["thumbnail"],
        "stream_url": f"{base}/stream/audio/{video_id}",
        "direct_url": d["url"],  # only works from the server's IP; use stream_url
    }


@app.get("/video/{video_id}")
async def video_json(request: Request, video_id: str, quality: int = Query(720, ge=144, le=1080)):
    check_key(request)
    check_id(video_id)
    d = await resolve(video_id, "video", quality)
    base = str(request.base_url).rstrip("/")
    return {
        "id": d["id"],
        "title": d["title"],
        "duration": d["duration"],
        "thumbnail": d["thumbnail"],
        "height": d["height"],
        "stream_url": f"{base}/stream/video/{video_id}?quality={quality}",
    }


async def _proxy(request: Request, d: dict):
    """Proxy the media with Range support so <audio>/<video> tags, seeking
    and Discord bots (ffmpeg) all work. Googlevideo URLs are tied to the
    server IP, so clients can't use the direct URL themselves."""
    headers = {
        k: v
        for k, v in (d.get("headers") or {}).items()
        if k.lower() in ("user-agent", "accept", "accept-language")
    }
    if "range" in request.headers:
        headers["Range"] = request.headers["range"]
    client: httpx.AsyncClient = request.app.state.http
    req = client.build_request("GET", d["url"], headers=headers)
    r = await client.send(req, stream=True)
    if r.status_code >= 400:
        await r.aclose()
        resolve_cache.clear()  # stale URL: force fresh resolve next time
        raise HTTPException(502, "Upstream media error, retry")
    out = {"Accept-Ranges": "bytes", "Cache-Control": "public, max-age=3600"}
    for h in ("content-type", "content-length", "content-range"):
        if h in r.headers:
            out[h.title()] = r.headers[h]
    return StreamingResponse(
        r.aiter_bytes(chunk_size=64 * 1024),
        status_code=r.status_code,
        headers=out,
        background=BackgroundTask(r.aclose),
    )


@app.get("/stream/audio/{video_id}")
async def stream_audio(request: Request, video_id: str):
    check_key(request)
    check_id(video_id)
    return await _proxy(request, await resolve(video_id, "audio"))


@app.get("/stream/video/{video_id}")
async def stream_video(request: Request, video_id: str, quality: int = Query(720, ge=144, le=1080)):
    check_key(request)
    check_id(video_id)
    return await _proxy(request, await resolve(video_id, "video", quality))


def _public(track: dict, base: str) -> dict:
    out = {
        "source": track["source"],
        "id": track["id"],
        "title": track["title"],
        "artist": track.get("artist"),
        "duration": track.get("duration"),
        "thumbnail": track.get("thumbnail"),
        "stream_url": f"{base}/song/{track['source']}/{track['id']}",
    }
    if track["source"] in ("jiosaavn", "audius"):
        out["direct_url"] = track["url"]  # public link, not IP locked
    return out


@app.get("/play")
async def play(request: Request, q: str = Query(..., min_length=1), source: str | None = None):
    """Main endpoint for the bot: song name in, playable link out.
    Tries JioSaavn -> YouTube -> Audius (order via SOURCE_ORDER env)."""
    check_key(request)
    key = f"{q.lower().strip()}:{source}"
    track = play_cache.get(key)
    if not track:
        track = await find_track(q, only=source)
        if not track:
            raise HTTPException(404, "Song not found on any source")
        play_cache[key] = track
    track_cache[f"{track['source']}:{track['id']}"] = track
    return _public(track, str(request.base_url).rstrip("/"))


@app.get("/song/{source}/{song_id}")
async def song_stream(request: Request, source: str, song_id: str):
    """Playable audio (Range/seek supported) for a track returned by /play."""
    check_key(request)
    key = f"{source}:{song_id}"
    track = track_cache.get(key)
    if not track:
        track = await get_by_id(source, song_id)
        if not track:
            raise HTTPException(404, "Track not found")
        track_cache[key] = track
    return await _proxy(request, track)
