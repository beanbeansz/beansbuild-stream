#!/usr/bin/env python3
"""BeansBuild truck stream server, v3.

The video is decoded HERE (ffmpeg), never in the truck browser. The truck page
draws the picture on a <canvas>; audio travels on a separate raw-PCM path.
Everything is plain HTTP request/response (short long-polls), because the
Tesla browser has no multipart streaming and unreliable WebSocket.

One ffmpeg process per session decodes the source once and writes two
outputs: 1-second H.264 Annex B segments and s16le 22050 Hz mono PCM. Both
start at media time 0, so audio byte N and video frame M share one clock.
A second, small ffmpeg (H.264 segments -> JPEG) exists only while somebody
polls /frame.jpg.

Endpoints (all but /login need the token when --token is set):
  /login?k=TOKEN        set the auth cookie, redirect to /player
  /player               the player page (library + full-screen player)
  /status.json          session, state, source, position, duration, viewers ...
  /play?src=S&t=SEC     (needs the X-BB-Req: 1 header, or k=TOKEN in the URL)
                        restart the session at source S, position SEC. S is a
                        library title, a direct media URL, or a page link
                        (YouTube, Twitch, Vimeo ...) resolved with yt-dlp
  /stop?t=SEC           (same header rule) pause: stop decoding now and
                        remember the position
  /api/library          JSON list of the --media folder
  /api/services         the subscription services of the Services row (name, address of their own player)
  /api/twitch?c=NAME    a Twitch channel: live state and past broadcasts
  /api/twitch/live      top live streams (game=ID: one category)
  /api/twitch/games     top categories
  /api/twitch/search?q= channels matching a search, with their live stream
  /api/twitch/followed  live streams the owner follows (after Twitch login)
  /api/twitch/me        Twitch setup state (never any secret)
  /twitch/login         start "Log in with Twitch" (needs twitch-app.json)
  /twitch/callback      where Twitch sends the browser back
                        (channel=NAME also works; the player uses that)
  /thumb?src=S          JPEG poster for a library title
  /seg?i=N&s=SESSION    H.264 segment N (long-polls ~2 s for the next one)
  /audio                PCM stream (chunked), or /audio?poll=1 for polling
  /frame.jpg            JPEG frame for the fallback player
  /frames               multipart JPEG stream (desktop browsers only)
  /                     plain-text status

Usage:
  python3 stream_server.py [SOURCE] [--port 8377] [--fps 24]
                           [--token T] [--media DIR] [--bind ADDR]
Requires ffmpeg on PATH. Python standard library only. Page links also need
yt-dlp (on PATH or next to this script); without it they are refused and
everything else keeps working.
"""
import argparse
import atexit
import hashlib
import hmac
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import calendar
import urllib.error
import urllib.parse
import urllib.request
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

HERE = os.path.dirname(os.path.abspath(__file__))
LAUNCHER_DIR = os.path.join(HERE, "..", "launcher")
_local = os.path.join(HERE, "player.html")
PLAYER_HTML = _local if os.path.exists(_local) else os.path.join(LAUNCHER_DIR, "player.html")
POSITIONS_FILE = os.path.join(HERE, "positions.json")
THUMB_DIR = os.path.join(HERE, ".thumbs")

WIDTH, HEIGHT = 1280, 720
# Quality ladder. The player starts low in Auto and climbs while the
# connection keeps up; a pinned quality stays where the viewer put it.
PROFILES = {"480": (854, 480, "1800k"), "720": (1280, 720, "4M"), "1080": (1920, 1080, "8M")}
PROFILE_ORDER = ["480", "720", "1080"]
AUDIO_RATE = 22050
BPS = AUDIO_RATE * 2            # PCM bytes per second (s16le mono)
IDLE_GRACE = 15.0               # stop decoding this long after the last viewer
AUDIO_DELAY = 1.5               # audio is released this far behind the encoder,
                                # so the matching video segment is ready first
AUDIO_PREROLL = 0.25            # burst sent to a new audio client
AUDIO_KEEP = 20.0               # seconds of PCM kept for late/polling clients
SEG_KEEP = 30                   # segments kept on disk
START_TIMEOUT = 20.0            # no first segment this long after ffmpeg started: the session is ended
# ... for the first of the two ways into a live link, while the other is still untried.
# yt-dlp gets longer: it resolves the page again before the first byte.
START_TIMEOUT_FIRST = {"direct": 10.0, "yt-dlp": 15.0}
STALL_TIMEOUT = 30.0            # live only: no new segment for this long mid-stream
LIVE_IO_TIMEOUT = 15.0          # live links: a network read that hangs this long is an error, not a wait
RESUME_REWIND = 2.0             # resume this much before the saved position
SAVE_EVERY = 5.0
# Buffer-ahead playback (files and VOD links, when the player asks with buf=1):
ENC_AHEAD = 10                  # hold the encoder this many segments past the newest one fetched
ENC_RESUME = 7                  # ... and let it run again below this
BUF_SEG_KEEP = 90               # segments kept on disk for a buffered session
# Renditions (when the player asks with rends=...): height -> (width, height, bitrate x --bitrate).
# 720 is the primary one: its files are seg%06d.264 and everything else is measured on it.
RENDS = {480: (854, 480, 0.4), 720: (1280, 720, 1.0), 1080: (1920, 1080, 2.0)}
PRIMARY = 720
END_SLACK = 5.0                 # a clean ffmpeg exit this close to the end (seconds) ...
END_FRACTION = 0.98             # ... or this far through, means the title is finished
VIDEO_EXT = {".mp4", ".m4v", ".mkv", ".mov", ".avi", ".webm", ".ts", ".m2ts",
             ".mpg", ".mpeg", ".wmv", ".flv", ".3gp", ".ogv"}
EXPOSED = "X-Session, X-Seg-Latest, X-Seg-Start, X-Seg-Frames, X-Seg-Video, X-Seg-Rend, X-Stream-State, X-Audio-T, X-Audio-Next, X-Frame-T"


class Config:
    fps = 24
    token = None
    cookie = None
    media = None
    default_source = None       # canonical key of the CLI SOURCE (None = test pattern)
    loop = False
    buffer = True               # allow buffer-ahead sessions (--no-buffer turns it off)
    bitrate = "4M"
    origins = ()
    encoder = "libx264"
    ytdlp = None                # path of the yt-dlp binary, None when missing
    cookies = None              # owner's YouTube cookies file, None = public mode only
    browser_cookies = None      # browser profile to read the owner's login from (e.g. "chrome")
    hls_picky = False           # ffmpeg knows -extension_picky (7.1+)


CFG = Config()


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def is_url(s):
    return isinstance(s, str) and s.startswith(("http://", "https://"))


# ---------------------------------------------------------------- sources

class SourceError(Exception):
    def __init__(self, status, msg, **extra):
        super().__init__(msg)
        self.code = status          # HTTP status; extra["code"] is the machine-readable reason
        self.extra = extra

    def as_json(self):
        d = {"error": str(self)}
        d.update(self.extra)
        return d


def resolve_source(src):
    """Map a client-supplied src to a canonical key: None (test pattern),
    an http(s) URL, or the real path of a file inside --media (or the CLI
    SOURCE). Anything else is refused: ffmpeg must not be pointed at
    arbitrary paths by whoever holds the token."""
    if src is None or src in ("", "test"):
        return None
    if is_url(src):
        return src
    if "\x00" in src:
        raise SourceError(400, "bad src")
    if CFG.media:
        p = src if os.path.isabs(src) else os.path.join(CFG.media, src)
        rp = os.path.realpath(p)
        if rp.startswith(CFG.media + os.sep):
            if os.path.isfile(rp):
                return rp
            raise SourceError(404, "no such title")
    d = CFG.default_source
    if d and not is_url(d) and os.path.realpath(src) == d:
        return d
    raise SourceError(403, "src must be a title in the media folder or an http(s) URL")


def public_src(key):
    """What clients see and send back to /play."""
    if key is None:
        return "test"
    if not is_url(key) and CFG.media and key.startswith(CFG.media + os.sep):
        return os.path.relpath(key, CFG.media)
    return key


def title_of(key):
    if key is None:
        return "Test pattern"
    if is_url(key):
        ent = _links.get(key)
        t = (ent and ent.get("title")) or POS.get(key).get("title")
        if t:
            return t
        u = urlparse(key)
        tail = os.path.basename(u.path.rstrip("/"))
        return tail or u.netloc
    name = os.path.splitext(os.path.basename(key))[0]
    return re.sub(r"[._]+", " ", name).strip() or name


_probe_cache = {}
_probe_lock = threading.Lock()


def probe(key):
    """Duration and stream presence via `ffmpeg -i` (no ffprobe needed)."""
    if key is None:
        return {"duration": None, "audio": True, "video": True, "fps": None}
    ck = key
    if not is_url(key):
        try:
            st = os.stat(key)
        except OSError:
            return {"duration": None, "audio": None, "video": None, "fps": None}
        ck = (key, st.st_mtime_ns, st.st_size)
    with _probe_lock:
        if ck in _probe_cache:
            return _probe_cache[ck]
    info = {"duration": None, "audio": None, "video": None, "fps": None}
    try:
        r = subprocess.run(["ffmpeg", "-hide_banner", "-nostdin", "-i", key],
                           stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=20)
        out = r.stderr.decode("utf-8", "replace")
    except (OSError, subprocess.TimeoutExpired):
        return info
    m = re.search(r"Duration:\s*(\d+):(\d\d):(\d\d(?:\.\d+)?)", out)
    if m:
        info["duration"] = int(m.group(1)) * 3600 + int(m.group(2)) * 60 + float(m.group(3))
    if "Stream #" in out:
        info["audio"] = bool(re.search(r"Stream #[^\n]*: Audio:", out))
        info["video"] = bool(re.search(r"Stream #[^\n]*: Video:", out))
        v = re.search(r"Stream #[^\n]*: Video:[^\n]*", out)     # first video stream = the one mapped
        hm = v and re.search(r"[ ,](\d{2,5})x(\d{2,5})[ ,\[]", v.group(0))
        if hm:
            info["height"] = int(hm.group(2))
        m = v and (re.search(r"([\d.]+)k? fps", v.group(0)) or re.search(r"([\d.]+)k? tbr", v.group(0)))
        if m:
            try:
                info["fps"] = float(m.group(1)) * (1000 if m.group(0).split()[0].endswith("k") else 1)
            except ValueError:
                pass
    with _probe_lock:
        _probe_cache[ck] = info
    return info


MAX_FPS = 30


def output_fps(src_fps):
    """Output frame rate for a source rate: the source's own rate as a whole
    number, at most 30. Faster sources are halved (60 -> 30, 50 -> 25) so the
    frames that remain are evenly spaced. Unknown or odd rates use --fps."""
    try:
        f = float(src_fps)
    except (TypeError, ValueError):
        return CFG.fps
    if not 5 <= f <= 240:
        return CFG.fps
    while f > MAX_FPS + 0.5:
        f = f / 2 if f <= 2 * MAX_FPS + 1 else MAX_FPS
    return max(1, min(MAX_FPS, int(round(f))))


def session_fps(key):
    """Frame rate for a new session, from what is already known about the
    source. Never resolves a link and never probes a URL: it runs with the
    controller lock held. Controller.play() has looked both up beforehand."""
    if key is None:
        return CFG.fps              # the test pattern stays at --fps
    if is_url(key):
        ent = _links.get(key)
        if ent:
            return output_fps(ent.get("fps"))
        with _probe_lock:
            info = _probe_cache.get(key)
        return output_fps(info.get("fps") if info else None)
    return output_fps(probe(key).get("fps"))


def session_rends(key, want):
    """Renditions a new session encodes: those the player asked for that make
    sense for the source. 720 is always there; 1080 only when the source is
    known to be about that tall (never upscaled). Uses cached facts only."""
    want = {h for h in (want or ()) if h in RENDS}
    if len(want | {PRIMARY}) < 2:
        return [PRIMARY]
    if key is None:
        src_h = HEIGHT
    elif is_url(key):
        ent = _links.get(key)
        with _probe_lock:
            info = _probe_cache.get(key)
        src_h = (ent or {}).get("height") or (info or {}).get("height")
    else:
        src_h = probe(key).get("height")
    if not src_h or src_h < 900:
        want.discard(1080)
    return sorted(want | {PRIMARY})


def scale_rate(rate, k):
    m = re.match(r"^(\d+(?:\.\d+)?)([kKmM]?)$", rate)
    return f"{float(m.group(1)) * k:g}{m.group(2)}" if m else rate


def rend_path(segdir, h, idx):
    return os.path.join(segdir, "seg%06d.264" % idx if h == PRIMARY else "r%d_%06d.264" % (h, idx))


def session_buffered(key):
    """May this source be encoded faster than real time and buffered by the
    player? Only when it has a known length: files, VOD links, direct file
    URLs. Live streams, the test pattern and --loop keep the real-time path.
    Uses what is already known, like session_fps()."""
    if key is None or CFG.loop or not CFG.buffer:
        return False
    if is_url(key):
        ent = _links.get(key)
        if ent:
            return bool(ent.get("duration")) and not ent.get("live")
        with _probe_lock:
            info = _probe_cache.get(key)
        return bool(info and info.get("duration"))
    return bool(probe(key).get("duration"))


def cached_duration(path):
    try:
        st = os.stat(path)
    except OSError:
        return None
    with _probe_lock:
        info = _probe_cache.get((path, st.st_mtime_ns, st.st_size))
    return info["duration"] if info else None



# ---------------------------------------------------------------- page links

# Services whose streams are Widevine/FairPlay protected. yt-dlp cannot (and
# this server will not try to) produce a playable stream for them: /play
# answers with a plain explanation and the address of the service's own player.
DRM_SERVICES = [
    ("netflix.com", "Netflix", "https://www.netflix.com"),
    ("disneyplus.com", "Disney+", "https://www.disneyplus.com"),
    ("hulu.com", "Hulu", "https://www.hulu.com"),
    ("max.com", "HBO Max", "https://www.max.com"),
    ("hbomax.com", "HBO Max", "https://www.max.com"),
    ("primevideo.com", "Prime Video", "https://www.primevideo.com"),
    ("tv.apple.com", "Apple TV+", "https://tv.apple.com"),
    ("tv.youtube.com", "YouTube TV", "https://tv.youtube.com"),
    ("paramountplus.com", "Paramount+", "https://www.paramountplus.com"),
    ("peacocktv.com", "Peacock", "https://www.peacocktv.com"),
    ("discoveryplus.com", "discovery+", "https://www.discoveryplus.com"),
    ("crunchyroll.com", "Crunchyroll", "https://www.crunchyroll.com"),
    ("espn.com", "ESPN", "https://www.espn.com/watch/"),
    ("starz.com", "STARZ", "https://www.starz.com"),
    ("sho.com", "Showtime", "https://www.sho.com"),
    ("open.spotify.com", "Spotify", "https://open.spotify.com"),
    ("music.apple.com", "Apple Music", "https://music.apple.com"),
]
# The player's "Services" row: these, in this order, each opening the service's own
# web player (the same address /play hands back as open_url). Never restreamed.
SERVICE_SHELF = ("Netflix", "Disney+", "HBO Max", "Hulu", "Prime Video", "Apple TV+", "Peacock", "Paramount+")


def service_shelf():
    homes = {}
    for _dom, name, home in DRM_SERVICES:
        homes.setdefault(name, home)
    return [{"name": n, "url": homes[n]} for n in SERVICE_SHELF if n in homes]


DIRECT_EXT = (".mp4", ".m4v", ".mkv", ".mov", ".webm", ".avi", ".ts", ".m2ts", ".flv",
              ".mpg", ".mpeg", ".m3u8", ".mpd", ".mp3", ".aac", ".ogv")
DIRECT_TYPES = ("video/", "audio/", "application/vnd.apple.mpegurl", "application/x-mpegurl",
                "application/dash+xml", "application/octet-stream")
# One combined file of 480-720p if the site has one; otherwise separate
# video (<=720p) + audio; then whatever single file exists. Fragmented DASH
# is skipped because ffmpeg cannot pull it from a bare URL.
YTDLP_FORMAT = ("best[height<=720][height>=480][vcodec!=none][acodec!=none][protocol!*=dash]/"
                "bv*[height<=720][protocol!*=dash]+ba[protocol!*=dash]/"
                "best[height<=720][protocol!*=dash]/best[protocol!*=dash]/best")
LINK_TTL = 3 * 3600             # resolved media URLs expire; re-resolve after this
_links = {}                     # page URL -> resolved entry (kept for the server's lifetime)
_direct = set()                 # URLs known to be plain media, not pages
_resolve_lock = threading.Lock()


def find_tool(*names):
    """A helper binary next to this script (how the Mac keeps them) or on PATH."""
    for n in names:
        p = os.path.join(HERE, n)
        if os.path.isfile(p) and os.access(p, os.X_OK):
            return p
    for n in names:
        p = shutil.which(n)
        if p:
            return p
    return None


def drm_service(url):
    u = urlparse(url)
    host = (u.hostname or "").lower()
    for dom, name, home in DRM_SERVICES:
        if host == dom or host.endswith("." + dom):
            return name, home
    if (host == "amazon.com" or host.endswith(".amazon.com")) and "/video" in u.path:
        return "Prime Video", "https://www.primevideo.com"
    return None


def drm_error(name, home):
    return SourceError(
        422, f"{name} cannot be played here: its copy protection (DRM) prevents restreaming. "
             f"Use the {name} tile in the launcher, which opens {name}'s own player.",
        code="drm", service=name, open_url=home)


def _looks_direct(url):
    return urlparse(url).path.lower().endswith(DIRECT_EXT)


def _sniff_direct(url):
    """Without yt-dlp: ask the server what the URL is."""
    try:
        req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=6) as r:
            return (r.headers.get("Content-Type") or "").lower().startswith(DIRECT_TYPES)
    except Exception:
        return False


def _cookie_args():
    """The owner's login, when he has connected it: a cookies file wins,
    otherwise yt-dlp reads the login straight out of his browser profile.
    Without either, everything stays public."""
    if CFG.cookies:
        return ["--cookies", CFG.cookies]
    if CFG.browser_cookies:
        return ["--cookies-from-browser", CFG.browser_cookies]
    return []


def _run_ytdlp(url):
    cmd = [CFG.ytdlp, "--ignore-config", "--no-playlist", "--no-warnings", "--no-progress",
           "-J", "-f", YTDLP_FORMAT] + _cookie_args() + ["--", url]
    try:
        r = subprocess.run(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                           stderr=subprocess.PIPE, timeout=60)
    except subprocess.TimeoutExpired:
        raise SourceError(504, "The link took too long to resolve. Try again.", code="resolve_failed")
    except OSError as e:
        raise SourceError(503, f"Link support is unavailable: yt-dlp could not be run ({e}).", code="no_ytdlp")
    if r.returncode != 0:
        lines = [l for l in r.stderr.decode("utf-8", "replace").splitlines() if l.strip()]
        msg = re.sub(r"^ERROR:\s*", "", lines[-1]) if lines else "yt-dlp failed"
        low = msg.lower()
        if "drm" in low:
            raise SourceError(422, "This video cannot be played here: its copy protection (DRM) prevents "
                                   "restreaming. Open it in the service's own player instead.",
                              code="drm", service=urlparse(url).hostname or "This site", open_url=url)
        if "unsupported url" in low:
            raise SourceError(415, "No playable video was found at that link.", code="unsupported")
        raise SourceError(502, "Could not open that link: " + msg[:300], code="resolve_failed")
    try:
        info = json.loads(r.stdout)
    except ValueError:
        raise SourceError(502, "Could not open that link: yt-dlp returned no metadata.", code="resolve_failed")
    if info.get("_type") == "playlist":
        entries = [e for e in (info.get("entries") or []) if e]
        if not entries:
            raise SourceError(415, "That link is an empty playlist.", code="unsupported")
        info = entries[0]
    fmts = info.get("requested_formats") or [info]
    video = next((f for f in fmts if f.get("vcodec") not in (None, "none") and f.get("url")), None)
    audio = next((f for f in fmts if f.get("acodec") not in (None, "none") and f.get("url")), None)
    if video is None:
        video = next((f for f in fmts if f.get("url") and f is not audio), None)
    if video is None:
        raise SourceError(415, "That link has no video stream this server can pull.", code="unsupported")
    chosen = [video] if audio is None or audio is video else [video, audio]
    inputs = []
    for f in chosen:
        hdr = dict(f.get("http_headers") or info.get("http_headers") or {})
        inputs.append({"url": f["url"], "ua": hdr.pop("User-Agent", None),
                       "headers": {k: v for k, v in hdr.items() if "\r" not in v and "\n" not in v},
                       "hls": str(f.get("protocol") or "").startswith("m3u8")})
    live = bool(info.get("is_live")) or info.get("live_status") == "is_live"
    dur = info.get("duration")
    has_audio = audio is not None
    if len(chosen) == 1 and not live and (not dur or video.get("acodec") is None):
        # the site gave no codec/duration details (plain file behind a page): ask ffmpeg
        p = probe(video["url"])
        dur = dur or p["duration"]
        if video.get("acodec") is None:
            has_audio = p["audio"] is not False
    return {"kind": "link", "title": (info.get("title") or "").strip() or None,
            "duration": float(dur) if dur and not live else None, "live": live,
            "audio": has_audio, "inputs": inputs, "site": info.get("extractor_key"),
            "height": video.get("height"), "fps": video.get("fps"), "resolved_at": time.time(),
            "thumb": info.get("thumbnail") if is_url(info.get("thumbnail")) else None}   # poster for the tile


def resolve_link(url, force=False):
    """yt-dlp resolution, cached per page URL so seeks do not resolve again."""
    with _resolve_lock:
        ent = _links.get(url)
        if ent and not force and time.time() - ent["resolved_at"] < LINK_TTL:
            return ent
        ent = _run_ytdlp(url)
        _links[url] = ent
        log(f"link resolved: {ent['site']} {ent['title']!r} "
            f"{'live' if ent['live'] else ent['duration']} {ent['height']}p {ent.get('fps')} fps "
            f"inputs={len(ent['inputs'])}")
        return ent


def source_plan(key, force=False):
    """What ffmpeg should open for a canonical source key. Raises SourceError
    with a message fit to show the viewer."""
    if key is None or not is_url(key):
        return {"kind": "file", "inputs": [{"url": key}]}
    direct = {"kind": "direct", "inputs": [{"url": key}]}
    drm = drm_service(key)
    if drm:
        raise drm_error(*drm)
    if key in _direct or _looks_direct(key):
        return direct
    if not CFG.ytdlp:
        if _sniff_direct(key):
            _direct.add(key)
            return direct
        raise SourceError(503, "Link support is unavailable: yt-dlp is not installed on the server. "
                               "Library titles and direct video URLs still work.", code="no_ytdlp")
    try:
        return resolve_link(key, force)
    except SourceError as e:
        if e.extra.get("code") == "unsupported" and _sniff_direct(key):
            _direct.add(key)        # a media URL without a telling extension
            return direct
        raise

# ---------------------------------------------------------------- YouTube search

YT_ID = re.compile(r"^[A-Za-z0-9_-]{11}$")
SEARCH_MAX = 30                 # results returned
SEARCH_TTL = 300                # identical queries are answered from memory this long
_searches = {}                  # normalised query -> (time, results)
_search_lock = threading.BoundedSemaphore(3)    # a few at once: a typed search never queues behind the home shelves


def _yt_results(info, limit):
    """Flat yt-dlp entries -> result tiles. Videos only (no channels,
    playlists or upcoming premieres); shelf entries are unwrapped one level."""
    raw = (info.get("entries") or []) if isinstance(info, dict) else []
    flat = []
    for e in raw:
        if isinstance(e, dict) and isinstance(e.get("entries"), list) \
                and not YT_ID.match(str(e.get("id") or "")):
            flat.extend(x for x in e["entries"] if isinstance(x, dict))
        elif isinstance(e, dict):
            flat.append(e)
    results, seen = [], set()
    for e in flat:
        vid, url = str(e.get("id") or ""), str(e.get("url") or e.get("webpage_url") or "")
        # videos only: channels and playlists have other id shapes / URLs
        if not YT_ID.match(vid) or e.get("ie_key", "Youtube") != "Youtube" or vid in seen:
            continue
        if any(x in url for x in ("/playlist", "/channel/", "/@", "/c/", "/user/")):
            continue
        status = e.get("live_status")
        if status == "is_upcoming":         # a scheduled premiere: nothing to play yet
            continue
        live = bool(e.get("is_live")) or status == "is_live" or e.get("concurrent_view_count") is not None
        dur = e.get("duration")
        seen.add(vid)
        when = e.get("timestamp") or e.get("release_timestamp")
        if not isinstance(when, (int, float)) and re.match(r"^\d{8}$", str(e.get("upload_date") or "")):
            try:
                when = calendar.timegm(time.strptime(e["upload_date"], "%Y%m%d"))
            except ValueError:
                when = None
        results.append({
            "date": int(when) if isinstance(when, (int, float)) and when > 0 else None,
            "id": vid, "url": "https://www.youtube.com/watch?v=" + vid,
            "title": (e.get("title") or "").strip() or vid,
            "channel": e.get("channel") or e.get("uploader") or "",
            "channel_id": e.get("channel_id") or e.get("uploader_id") or "",
            "duration": float(dur) if isinstance(dur, (int, float)) and dur > 0 and not live else None,
            "live": live,
            "thumbnail": f"https://i.ytimg.com/vi/{vid}/hqdefault.jpg",
        })
        if len(results) >= limit:
            break
    return results


def yt_search(query):
    """YouTube search through yt-dlp's flat playlist mode. Uses the owner's
    cookies when he has supplied them; public results otherwise."""
    q = " ".join((query or "").split())[:200]
    if not q:
        raise SourceError(400, "Type something to search for.", code="bad_query")
    if not CFG.ytdlp:
        raise SourceError(503, "Link support is unavailable: yt-dlp is not installed on the server. "
                               "Library titles and direct video URLs still work.", code="no_ytdlp")
    key = q.lower()
    with _search_lock:              # one search at a time; a repeat waits and hits the cache
        hit = _searches.get(key)
        if hit and time.time() - hit[0] < SEARCH_TTL:
            return q, hit[1], True
        cmd = [CFG.ytdlp, "--ignore-config", "--no-warnings", "--no-progress", "--flat-playlist",
               "-J"] + _cookie_args() + ["--", f"ytsearch{SEARCH_MAX + 10}:{q}"]    # extra: some entries get filtered out
        try:
            r = subprocess.run(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, timeout=45)
        except subprocess.TimeoutExpired:
            raise SourceError(504, "The search took too long. Try again.", code="search_failed")
        except OSError as e:
            raise SourceError(503, f"Link support is unavailable: yt-dlp could not be run ({e}).", code="no_ytdlp")
        if r.returncode != 0:
            lines = [l for l in r.stderr.decode("utf-8", "replace").splitlines() if l.strip()]
            msg = re.sub(r"^ERROR:\s*", "", lines[-1]) if lines else "yt-dlp failed"
            raise SourceError(502, "The search failed: " + msg[:300], code="search_failed")
        try:
            info = json.loads(r.stdout)
        except ValueError:
            raise SourceError(502, "The search failed: yt-dlp returned no results data.", code="search_failed")
        results = _yt_results(info, SEARCH_MAX)
        if len(_searches) >= 40:
            for k in sorted(_searches, key=lambda k: _searches[k][0])[:10]:
                del _searches[k]
        if results:                 # an empty answer may be a hiccup: ask again next time
            _searches[key] = (time.time(), results)
        log(f"youtube search {q!r}: {len(results)} videos")
        return q, results, False


def search_response(query):
    q, results, cached = yt_search(query)
    out = []
    for r in results:               # resume points are added fresh, not cached
        saved = POS.get(r["url"])
        out.append(dict(r, position=saved.get("position", 0.0) if not r["live"] else 0.0))
    return {"query": q, "results": out, "cached": cached}


# ------------------------------------------------------------- channels
_CHAN_TTL = 300
_channels_cache = {}            # ("search"|"page", key) -> (time, payload)
_CHAN_ID = re.compile(r"^UC[A-Za-z0-9_-]{22}$")
_CHAN_HANDLE = re.compile(r"^@[A-Za-z0-9_.\-]{2,60}$")
_UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 "
       "(KHTML, like Gecko) Version/17.4 Safari/605.1.15")


def _node_text(node):
    if not node:
        return ""
    if node.get("simpleText"):
        return node["simpleText"]
    return "".join(r.get("text", "") for r in node.get("runs", []))


def yt_channels(query):
    """Channel search: YouTube's own results page with the channels filter,
    parsed from its embedded data. yt-dlp cannot search channels."""
    q = " ".join((query or "").split())[:200]
    if not q:
        raise SourceError(400, "Type something to search for.", code="bad_query")
    key = ("search", q.lower())
    hit = _channels_cache.get(key)
    if hit and time.time() - hit[0] < _CHAN_TTL:
        return q, hit[1], True
    url = ("https://www.youtube.com/results?search_query=" +
           urllib.parse.quote_plus(q) + "&sp=EgIQAg%3D%3D")
    req = urllib.request.Request(url, headers={"User-Agent": _UA, "Accept-Language": "en-US,en;q=0.9"})
    try:
        html = urllib.request.urlopen(req, timeout=20).read().decode("utf-8", "replace")
    except Exception as e:
        raise SourceError(502, f"Channel search failed: {e}", code="search_failed")
    m = re.search(r"var ytInitialData = (\{.*?\});</script>", html, re.S)
    if not m:
        raise SourceError(502, "Channel search failed: YouTube returned an unexpected page.", code="search_failed")
    try:
        data = json.loads(m.group(1))
    except ValueError:
        raise SourceError(502, "Channel search failed: could not read YouTube's answer.", code="search_failed")
    found, seen = [], set()

    def walk(o):
        if isinstance(o, dict):
            c = o.get("channelRenderer")
            if c:
                cid = c.get("channelId")
                if cid and cid not in seen:
                    seen.add(cid)
                    thumbs = (c.get("thumbnail") or {}).get("thumbnails") or []
                    avatar = thumbs[-1].get("url") if thumbs else None
                    if avatar and avatar.startswith("//"):
                        avatar = "https:" + avatar
                    # Current layout: the handle rides in the nav endpoint,
                    # subscriberCountText actually holds the handle too, and
                    # the real count is the videoCountText accessibility label.
                    handle = ""
                    canon = ((c.get("navigationEndpoint") or {}).get("browseEndpoint") or {}).get("canonicalBaseUrl") or ""
                    if canon.startswith("/@"):
                        handle = canon[1:]
                    if not handle:
                        t = _node_text(c.get("subscriberCountText"))
                        if t.startswith("@"):
                            handle = t
                    subs = ""
                    label = (((c.get("videoCountText") or {}).get("accessibility") or {}).get("accessibilityData") or {}).get("label") or ""
                    if "subscriber" in label:
                        subs = label.replace(" million", "M").replace(" thousand", "K")
                    found.append({"id": cid, "name": _node_text(c.get("title")),
                                  "handle": handle, "subs": subs, "avatar": avatar})
            for v in o.values():
                walk(v)
        elif isinstance(o, list):
            for v in o:
                walk(v)

    walk(data)
    found = found[:12]
    if found:
        _channels_cache[key] = (time.time(), found)
    log(f"youtube channel search {q!r}: {len(found)} channels")
    return q, found, False


def channels_response(query):
    q, chans, cached = yt_channels(query)
    return {"query": q, "channels": chans, "cached": cached}


def yt_channel(cid, tab):
    """One channel's videos or live streams, through yt-dlp flat mode."""
    tab = tab if tab in ("videos", "streams") else "videos"
    cid = (cid or "").strip()
    if _CHAN_ID.match(cid):
        base = f"https://www.youtube.com/channel/{cid}"
    elif _CHAN_HANDLE.match(cid):
        base = f"https://www.youtube.com/{cid}"
    else:
        raise SourceError(400, "That is not a channel I can open.", code="bad_channel")
    if not CFG.ytdlp:
        raise SourceError(503, "Link support is unavailable: yt-dlp is not installed on the server.",
                          code="no_ytdlp")
    key = ("page", cid + "/" + tab)
    hit = _channels_cache.get(key)
    if hit and time.time() - hit[0] < _CHAN_TTL:
        return hit[1], True
    cmd = [CFG.ytdlp, "--ignore-config", "--no-warnings", "--no-progress", "--flat-playlist",
           "--playlist-end", "60", "-J"] + _cookie_args() + ["--", f"{base}/{tab}"]
    try:
        r = subprocess.run(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                           stderr=subprocess.PIPE, timeout=45)
    except subprocess.TimeoutExpired:
        raise SourceError(504, "The channel took too long to answer. Try again.", code="feed_failed")
    except OSError as e:
        raise SourceError(503, f"Link support is unavailable: yt-dlp could not be run ({e}).", code="no_ytdlp")
    if r.returncode != 0:
        lines = [l for l in r.stderr.decode("utf-8", "replace").splitlines() if l.strip()]
        msg = re.sub(r"^ERROR:\s*", "", lines[-1]) if lines else "yt-dlp failed"
        if "does not have a" in msg and " tab" in msg:
            # a channel that never streamed has no Live tab at all: that is an
            # empty list, not a failure
            log(f"youtube channel {cid} {tab}: the channel has no such tab")
            return {"id": cid, "name": "", "results": []}, False
        raise SourceError(502, "The channel could not be loaded: " + msg[:300], code="feed_failed")
    try:
        info = json.loads(r.stdout)
    except ValueError:
        raise SourceError(502, "The channel could not be loaded: no data came back.", code="feed_failed")
    results = _yt_results(info, SEARCH_MAX)
    payload = {"id": info.get("channel_id") or cid,
               "name": info.get("uploader") or info.get("channel") or "",
               "results": results}
    if results:
        _channels_cache[key] = (time.time(), payload)
    log(f"youtube channel {cid} {tab}: {len(results)} videos")
    return payload, False


def channel_response(cid, tab):
    payload, cached = yt_channel(cid, tab)
    out = []
    for r in payload["results"]:
        saved = POS.get(r["url"])
        out.append(dict(r, position=saved.get("position", 0.0) if not r["live"] else 0.0))
    return {"channel": {"id": payload["id"], "name": payload["name"]},
            "results": out, "cached": cached}


# ------------------------------------------------------------- picked for you
# /api/picks is one shelf of up to 24 videos, built in this order:
#   1. "videos" in picks.json next to this script: his recommendations,
#      captured as they were by a refresh job outside this server, in file order,
#   2. the owner's YouTube Home feed, read live,
#   3. the newest from his subscriptions,
#   4. "searches" and "channels" in picks.json, for the places still open.
#        {"videos": [{"id": "...", "title": "...", "channel": "...", "thumb": "https://..."}, ...],
#         "searches": ["term", ...], "channels": ["UC... id" or "@handle", ...]}
# 2 and 3 need his cookies; when they are missing, stale or empty the shelf
# is filled from picks.json alone. A source is only asked while places are
# open. The file is read again whenever it changes. Nothing to show is an empty list, never an error, and one
# source failing does not affect the others.
PICKS_FILE = os.path.join(HERE, "picks.json")
PICKS_TTL = 600                 # the merged shelf is rebuilt this often
PICKS_MAX = 24                  # videos on the shelf
PICKS_SUBS = 8                  # places kept for subscriptions when the Home feed could fill the shelf
PICKS_PER_SOURCE = 6            # at most this many from one search or channel
PICKS_SOURCES = 16              # searches + channels read from the file
_picks = {"key": None, "at": 0.0, "ttl": 0, "payload": None, "building": False}
_picks_lock = threading.Lock()


def picks_config():
    """(videos, searches, channels, file stamp). Anything unusable is skipped."""
    d = None
    for attempt in (0, 1):          # the refresh job may be half-way through writing: look twice
        try:
            st = os.stat(PICKS_FILE)
            with open(PICKS_FILE, encoding="utf-8") as f:
                d = json.load(f)
            break
        except FileNotFoundError:
            return [], [], [], None
        except (OSError, ValueError):
            if attempt:
                return [], [], [], None
            time.sleep(0.3)
    if not isinstance(d, dict):
        return [], [], [], None
    videos, seen = [], set()
    for v in d.get("videos") if isinstance(d.get("videos"), list) else []:
        vid = v.get("id") if isinstance(v, dict) else None
        if not isinstance(vid, str) or not YT_ID.match(vid) or vid in seen:
            continue
        seen.add(vid)

        def text(k, n):
            return " ".join(v[k].split())[:n] if isinstance(v.get(k), str) else ""
        thumb, dur = v.get("thumb"), v.get("duration")
        videos.append({
            "date": None, "id": vid, "url": "https://www.youtube.com/watch?v=" + vid,
            "title": text("title", 300) or vid, "channel": text("channel", 120),
            "channel_id": text("channel_id", 60) if _CHAN_ID.match(text("channel_id", 60)) else "",
            "duration": float(dur) if isinstance(dur, (int, float)) and not isinstance(dur, bool) and dur > 0 else None,
            "live": False,
            "thumbnail": thumb if isinstance(thumb, str) and len(thumb) < 600 and re.match(r"^https://[^\s\"'<>]+$", thumb)
            else f"https://i.ytimg.com/vi/{vid}/hqdefault.jpg",
        })
        if len(videos) >= PICKS_MAX:
            break

    def clean(v, ok):
        out = []
        for x in v if isinstance(v, list) else []:
            x = " ".join(x.split())[:200] if isinstance(x, str) else ""
            if x and ok(x) and x.lower() not in [o.lower() for o in out]:
                out.append(x)
        return out
    searches = clean(d.get("searches"), lambda x: True)[:PICKS_SOURCES]
    channels = clean(d.get("channels"), lambda x: bool(_CHAN_ID.match(x) or _CHAN_HANDLE.match(x)))
    return videos, searches, channels[:max(0, PICKS_SOURCES - len(searches))], (st.st_mtime_ns, st.st_size)


def _picks_account(room, seen):
    """The owner's YouTube, read live: his Home feed first, then the newest
    from his subscriptions, both in YouTube's own order, for the `room`
    places still open. Returns (videos, sources tried, sources failed)."""
    if not (CFG.cookies or CFG.browser_cookies):
        return [], 0, 0
    got, failed = {}, []

    def one(feed):
        try:
            got[feed] = yt_feed(feed)[1]
            if not got[feed]:
                log(f"picks: account feed {feed} came back empty")
        except SourceError as e:
            failed.append(feed)
            log(f"picks: account feed {feed} failed: {e}")
        except Exception as e:      # one bad source must never sink the shelf
            failed.append(feed)
            log(f"picks: account feed {feed} failed: {type(e).__name__}: {e}")
    for feed in ("home", "subscriptions"):      # yt_feed runs one at a time anyway
        one(feed)
    home, subs, out = got.get("home") or [], got.get("subscriptions") or [], []

    def take(rows, room):
        left = []
        for r in rows:
            if r["id"] in seen:
                continue
            if room > 0:
                seen.add(r["id"])
                out.append(r)
                room -= 1
            else:
                left.append(r)
        return left
    # Home leads; a few places are kept for subscriptions when both answer
    new_subs = len([r for r in subs if r["id"] not in seen])
    more_home = take(home, room - min(PICKS_SUBS, new_subs, room))
    more_subs = take(subs, room - len(out))
    take(more_home, room - len(out))
    take(more_subs, room - len(out))
    return out, 2, len(failed)


def _picks_fallback(searches, channels, room, seen):
    """picks.json: its searches and channels fill the places still open."""
    jobs = [("search", t) for t in searches] + [("channel", c) for c in channels]
    lists, failed = [None] * len(jobs), []

    def one(i, kind, what):
        try:
            res = yt_search(what)[1] if kind == "search" else yt_channel(what, "videos")[0]["results"]
            lists[i] = [r for r in res if not r["live"]] or res
        except SourceError as e:
            failed.append(what)
            log(f"picks: {kind} {what!r} failed: {e}")
        except Exception as e:      # one bad source must never sink the shelf
            failed.append(what)
            log(f"picks: {kind} {what!r} failed: {type(e).__name__}: {e}")
    threads = [threading.Thread(target=one, args=(i, k, w), daemon=True) for i, (k, w) in enumerate(jobs)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    merged = []
    for rank in range(PICKS_PER_SOURCE):        # take turns, so every interest gets a place
        for lst in lists:
            fresh = [r for r in lst or [] if r["id"] not in seen]
            if fresh and len(merged) < room and rank < PICKS_PER_SOURCE:
                seen.add(fresh[0]["id"])
                merged.append(fresh[0])
    # newest first where a date is known; the rest keep their turn order
    merged = sorted([r for r in merged if r.get("date")], key=lambda r: -r["date"]) + \
        [r for r in merged if not r.get("date")]
    return merged, len(jobs), len(failed)


def _picks_build(videos, searches, channels):
    merged, sources, failed, account = list(videos), 0, 0, 0
    if len(merged) < PICKS_MAX:                 # the live account feeds, for the places still open
        more, sources, failed = _picks_account(PICKS_MAX - len(merged), {r["id"] for r in merged})
        merged, account = merged + more, len(more)
    if len(merged) < PICKS_MAX and (searches or channels):     # skipped when the account fills the shelf
        more, n, bad = _picks_fallback(searches, channels, PICKS_MAX - len(merged), {r["id"] for r in merged})
        merged, sources, failed = merged + more, sources + n, failed + bad
    log(f"picks: {len(merged)} videos ({len(videos)} listed in picks.json, {account} from the account, "
        f"{len(merged) - account - len(videos)} from searches and channels), {failed} of {sources} sources failed")
    return {"results": merged, "sources": sources, "failed": failed, "account": account, "listed": len(videos)}


def _picks_refresh(key, videos, searches, channels):
    try:
        payload = _picks_build(videos, searches, channels)
        with _picks_lock:
            # nothing came back: keep what was there, and look again soon
            if payload["results"] or _picks["key"] != key or not _picks["payload"]:
                _picks.update(key=key, payload=payload)
            _picks.update(at=time.time(), ttl=PICKS_TTL if payload["results"] else 60)
    except Exception as e:
        log(f"picks: {type(e).__name__}: {e}")
    finally:
        with _picks_lock:
            _picks["building"] = False


def picks_response():
    empty = {"configured": False, "results": [], "sources": 0, "failed": 0, "account": 0, "listed": 0, "cached": False}
    try:
        videos, searches, channels, stamp = picks_config()
        account = bool(CFG.cookies or CFG.browser_cookies)
        if not (videos or searches or channels or account) or not CFG.ytdlp:
            return dict(empty, configured=bool(videos or searches or channels))
        key = (stamp, tuple(searches), tuple(channels), account)
        with _picks_lock:
            have = _picks["payload"] if _picks["key"] == key else None
            fresh = have is not None and time.time() - _picks["at"] < _picks["ttl"]
            start = not fresh and not _picks["building"]
            if start:
                _picks["building"] = True
        if start and have is not None:      # show the older shelf now, rebuild behind it
            threading.Thread(target=_picks_refresh, args=(key, videos, searches, channels), daemon=True).start()
        elif start:
            _picks_refresh(key, videos, searches, channels)
        elif have is None:                  # another request is building the first one: wait for it
            for _ in range(240):
                time.sleep(0.25)
                with _picks_lock:
                    if not _picks["building"]:
                        break
        with _picks_lock:
            payload = _picks["payload"] if _picks["key"] == key else None
        if payload is None:
            return dict(empty, configured=True)
        out = []
        for r in payload["results"]:        # resume points are added fresh, not cached
            saved = POS.get(r["url"])
            out.append(dict(r, position=saved.get("position", 0.0) if not r["live"] else 0.0))
        return {"configured": True, "results": out, "sources": payload["sources"],
                "failed": payload["failed"], "account": payload["account"], "listed": payload["listed"],
                "cached": not start}
    except Exception as e:                  # the shelf is optional: never an error
        log(f"picks: {type(e).__name__}: {e}")
        return empty


# ------------------------------------------------------------- account feeds
# The owner's own YouTube, through his cookies file. Without the file the
# player gets a plain account_off answer instead of an error pile.
FEEDS = {
    "home": ("Home", "https://www.youtube.com/"),
    "subscriptions": ("Subscriptions", "https://www.youtube.com/feed/subscriptions"),
    "history": ("History", "https://www.youtube.com/feed/history"),
    "watchlater": ("Watch Later", "https://www.youtube.com/playlist?list=WL"),
    "liked": ("Liked", "https://www.youtube.com/playlist?list=LL"),
}
FEED_MAX = 30
FEED_TTL = 300
_feeds = {}                         # feed name -> (time, results)
_feeds_lock = threading.Lock()


def yt_feed(feed):
    if feed not in FEEDS:
        raise SourceError(400, "Unknown feed.", code="bad_feed")
    label, url = FEEDS[feed]
    if not CFG.ytdlp:
        raise SourceError(503, "Link support is unavailable: yt-dlp is not installed on the server. "
                               "Library titles and direct video URLs still work.", code="no_ytdlp")
    if not CFG.cookies and not CFG.browser_cookies:
        raise SourceError(403, "Your YouTube account is not connected yet. It takes one small "
                               "step on the Mac: ask Beans to finish the setup.",
                          code="account_off")
    with _feeds_lock:               # one feed fetch at a time; a repeat waits and hits the cache
        hit = _feeds.get(feed)
        if hit and time.time() - hit[0] < FEED_TTL:
            return label, hit[1], True
        cmd = [CFG.ytdlp, "--ignore-config", "--no-warnings", "--no-progress", "--flat-playlist",
               "-J", "--playlist-end", str(FEED_MAX + 10)] + _cookie_args() + ["--", url]
        try:
            r = subprocess.run(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, timeout=60)
        except subprocess.TimeoutExpired:
            raise SourceError(504, "YouTube took too long to answer. Try again.", code="feed_failed")
        except OSError as e:
            raise SourceError(503, f"Link support is unavailable: yt-dlp could not be run ({e}).",
                              code="no_ytdlp")
        if r.returncode != 0:
            lines = [l for l in r.stderr.decode("utf-8", "replace").splitlines() if l.strip()]
            msg = re.sub(r"^ERROR:\s*", "", lines[-1]) if lines else "yt-dlp failed"
            low = msg.lower()
            if "sign in" in low or "login" in low or "cookies" in low or "account" in low:
                raise SourceError(403, "YouTube did not accept the saved login. Fresh cookies are "
                                       "needed: ask Beans to renew them.", code="account_expired")
            raise SourceError(502, "The feed failed: " + msg[:300], code="feed_failed")
        try:
            info = json.loads(r.stdout)
        except ValueError:
            raise SourceError(502, "The feed failed: yt-dlp returned no results data.", code="feed_failed")
        results = _yt_results(info, FEED_MAX)
        if results:
            _feeds[feed] = (time.time(), results)
        log(f"youtube feed {feed}: {len(results)} videos")
        return label, results, False


def feed_response(feed):
    label, results, cached = yt_feed(feed)
    out = []
    for r in results:               # resume points are added fresh, not cached
        saved = POS.get(r["url"])
        out.append(dict(r, position=saved.get("position", 0.0) if not r["live"] else 0.0))
    return {"feed": feed, "label": label, "results": out, "cached": cached}
# ---------------------------------------------------------------- Twitch channels

TW_NAME = re.compile(r"^[A-Za-z0-9_]{2,25}$")
TW_MAX = 30                     # past broadcasts returned
TW_TTL = 300                    # a channel is answered from memory this long
_twitch = {}                    # channel login -> (time, feed dict or SourceError)
_twitch_lock = threading.Lock()


def _tw_ytdlp(args, timeout=45):
    """One yt-dlp metadata call. Returns (info or None, error text or None)."""
    cmd = [CFG.ytdlp, "--ignore-config", "--no-warnings", "--no-progress", "-J"] + args   # no cookies, no logins
    try:
        r = subprocess.run(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                           stderr=subprocess.PIPE, timeout=timeout)
    except subprocess.TimeoutExpired:
        return None, "timed out"
    except OSError as e:
        return None, f"yt-dlp could not be run ({e})"
    if r.returncode != 0:
        lines = [l for l in r.stderr.decode("utf-8", "replace").splitlines() if l.strip()]
        return None, (re.sub(r"^ERROR:\s*", "", lines[-1]) if lines else "yt-dlp failed")[:300]
    try:
        info = json.loads(r.stdout)
    except ValueError:
        return None, "yt-dlp returned no data"
    return (info, None) if isinstance(info, dict) else (None, "yt-dlp returned no data")


def _tw_thumb(url):
    if not is_url(url):
        return None
    return re.sub(r"%?\{width\}", "640", re.sub(r"%?\{height\}", "360", url))


def twitch_channel(name):
    """A Twitch channel's live state and past broadcasts, through yt-dlp.
    Public data only. Returns (feed, cached)."""
    c = (name or "").strip()
    c = re.sub(r"^(?:https?://)?(?:(?:www|m|go)\.)?twitch\.tv/", "", c, flags=re.I)
    c = c.lstrip("@").split("/")[0].split("?")[0].strip().lower()
    if not c:
        raise SourceError(400, "Type a Twitch channel name.", code="bad_channel")
    if not TW_NAME.match(c):
        raise SourceError(404, "That is not a Twitch channel name. Use the name from the channel's "
                               "address (letters, numbers and underscores).", code="no_channel")
    if not CFG.ytdlp:
        raise SourceError(503, "Link support is unavailable: yt-dlp is not installed on the server. "
                               "Library titles and direct video URLs still work.", code="no_ytdlp")
    missing = SourceError(404, f"No Twitch channel named “{c}” was found.", code="no_channel")
    with _twitch_lock:              # one channel at a time; a repeat waits and hits the cache
        hit = _twitch.get(c)
        if hit and time.time() - hit[0] < TW_TTL:
            if isinstance(hit[1], SourceError):
                raise hit[1]
            return hit[1], True
        page = f"https://www.twitch.tv/{c}"
        out = {}

        def ask(key, args):
            out[key] = _tw_ytdlp(args)
        calls = [threading.Thread(target=ask, daemon=True, args=("vods", [
                     "--flat-playlist", "--playlist-end", str(TW_MAX), "--",
                     page + "/videos?filter=archives&sort=time"])),
                 threading.Thread(target=ask, daemon=True, args=("live", ["--no-playlist", "--", page]))]
        for t in calls:
            t.start()
        for t in calls:
            t.join()
        (vods, vods_err), (live, live_err) = out["vods"], out["live"]
        gone = lambda e: bool(e) and ("not found" in e.lower() or "does not exist" in e.lower())
        if gone(vods_err) or gone(live_err):
            _twitch[c] = (time.time(), missing)
            log(f"twitch {c}: no such channel")
            raise missing
        offline = bool(live_err) and "not currently live" in live_err.lower()
        if vods is None and live is None and not offline:
            raise SourceError(502, "Twitch could not be reached: " + (vods_err or live_err or "unknown error"),
                              code="twitch_failed")
        videos, seen = [], set()
        for e in (vods or {}).get("entries") or []:
            if not isinstance(e, dict):
                continue
            m = re.match(r"^https://www\.twitch\.tv/videos/(\d+)$", str(e.get("url") or ""))
            if not m or m.group(1) in seen:
                continue
            seen.add(m.group(1))
            dur = e.get("duration")
            videos.append({"id": m.group(1), "url": m.group(0),
                           "title": (e.get("title") or "").strip() or "Past broadcast",
                           "duration": float(dur) if isinstance(dur, (int, float)) and dur > 0 else None,
                           "thumbnail": _tw_thumb(e.get("thumbnail"))})
            if len(videos) >= TW_MAX:
                break
        feed = {"channel": c, "name": c, "url": page, "live": live is not None, "stream": None, "videos": videos,
                # what could not be read this time, if anything (the rest is still shown)
                "live_checked": live is not None or offline, "videos_checked": vods is not None}
        if live is not None:
            thumbs = [t.get("url") for t in live.get("thumbnails") or [] if isinstance(t, dict)]
            viewers = live.get("concurrent_view_count")
            if viewers is None:
                viewers = live.get("view_count")
            feed["name"] = live.get("uploader") or c
            feed["stream"] = {"url": page,
                              "title": (live.get("description") or "").strip() or f"{feed['name']} is live",
                              "viewers": viewers if isinstance(viewers, int) else None,
                              "thumbnail": _tw_thumb(live.get("thumbnail") or (thumbs[-1] if thumbs else None))}
        if len(_twitch) >= 40:
            for k in sorted(_twitch, key=lambda k: _twitch[k][0])[:10]:
                del _twitch[k]
        if feed["live_checked"] and feed["videos_checked"]:     # a partial answer is asked again next time
            _twitch[c] = (time.time(), feed)
        log(f"twitch {c}: {'live' if feed['live'] else 'offline' if offline else 'live state unknown'}, "
            f"{len(videos)} past broadcasts" + ("" if vods is not None else f" (list failed: {vods_err})"))
        return feed, False


def twitch_response(name):
    feed, cached = twitch_channel(name)
    videos = []
    for v in feed["videos"]:        # resume points are added fresh, not cached
        videos.append(dict(v, position=POS.get(v["url"]).get("position", 0.0)))
    return dict(feed, videos=videos, cached=cached)


# ---------------------------------------------------------------- Twitch browse and login
# Who is live, top categories, channel search, and the owner's followed
# channels. Two sources:
#   helix  Twitch's official API. Used when twitch-app.json (the owner's
#          Twitch developer app: client id and secret) sits next to this
#          script. Needed for "Log in with Twitch".
#   web    Twitch's public web data (the same GraphQL service twitch.tv and
#          yt-dlp read, no account, no key). Used when there is no app file.
# Nothing here is sent to the page except the lists themselves: the app
# secret and the owner's login token stay in files next to this script.

TW_APP_FILE = os.path.join(HERE, "twitch-app.json")        # written by the owner, once
TW_TOKEN_FILE = os.path.join(HERE, "twitch-token.json")    # written here after "Log in with Twitch"
TW_GQL = "https://gql.twitch.tv/gql"
TW_WEB_CLIENT = "kimne78kx3ncx6brgo4mv6wki5h1ko"           # twitch.tv's own public web client id
TW_HELIX = "https://api.twitch.tv/helix"
TW_ID = "https://id.twitch.tv/oauth2"
TW_LIVE_TTL = 180               # live lists and categories are answered from memory this long
TW_TOP_GAMES = 8                # categories read to build the top list when Twitch gives none directly
TW_LIVE_MAX = 40
TW_SCOPE = "user:read:follows"
_tw_cache = {}                  # key -> (time, payload)
_tw_cache_lock = threading.Lock()
_tw_fetch_locks = {}
_tw_app_token = {"token": None, "until": 0, "for": None}
_tw_states = {}                 # login state -> (time, next)
_tw_token_lock = threading.Lock()


def _tw_http(method, url, headers=None, form=None, body=None, timeout=12):
    """One HTTPS call to Twitch. Returns (status, parsed JSON or {})."""
    data = None
    h = {"Accept": "application/json", "User-Agent": _UA}
    h.update(headers or {})
    if form is not None:
        data = urllib.parse.urlencode(form).encode()
        h["Content-Type"] = "application/x-www-form-urlencoded"
    elif body is not None:
        data = json.dumps(body).encode()
        h["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, method=method, headers=h)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw, status = r.read(), r.status
    except urllib.error.HTTPError as e:
        raw, status = e.read(), e.code
    except Exception as e:
        raise SourceError(502, f"Twitch could not be reached: {e}", code="twitch_failed")
    try:
        out = json.loads(raw.decode("utf-8", "replace") or "{}")
    except ValueError:
        out = {}
    return status, out


def tw_app():
    """The owner's Twitch developer app, or None. Read each time (it is a
    tiny file), so the features that need it switch on when it appears."""
    try:
        with open(TW_APP_FILE) as f:
            d = json.load(f)
    except (OSError, ValueError):
        return None
    cid, sec = str(d.get("client_id") or "").strip(), str(d.get("client_secret") or "").strip()
    if not cid or not sec or "PASTE" in cid.upper() or "PASTE" in sec.upper():
        return None
    return {"client_id": cid, "client_secret": sec, "redirect_uri": str(d.get("redirect_uri") or "").strip()}


def _tw_private_write(path, obj):
    tmp = path + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump(obj, f)
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)


def _tw_app_bearer(app):
    """App access token (client credentials), kept in memory until it expires."""
    t = _tw_app_token
    if t["token"] and t["for"] == app["client_id"] and time.time() < t["until"]:
        return t["token"]
    status, res = _tw_http("POST", TW_ID + "/token", form={
        "client_id": app["client_id"], "client_secret": app["client_secret"], "grant_type": "client_credentials"})
    if status != 200 or not res.get("access_token"):
        raise SourceError(502, "Twitch did not accept the app details in twitch-app.json "
                               f"(HTTP {status}: {str(res.get('message') or '')[:120]}).", code="twitch_app")
    t.update(token=res["access_token"], until=time.time() + max(60, int(res.get("expires_in") or 3600) - 300),
             **{"for": app["client_id"]})
    return t["token"]


def _helix(app, path, params, bearer=None):
    url = TW_HELIX + path + ("?" + urllib.parse.urlencode(params, doseq=True) if params else "")
    for attempt in (0, 1):
        tok = bearer or _tw_app_bearer(app)
        status, res = _tw_http("GET", url, headers={"Authorization": "Bearer " + tok, "Client-Id": app["client_id"]})
        if status == 401 and not bearer and attempt == 0:
            _tw_app_token["token"] = None       # expired early: get a new one, once
            continue
        break
    if status == 401:
        raise SourceError(401, "Twitch no longer accepts the saved login.", code="twitch_login")
    if status != 200:
        raise SourceError(502, f"Twitch answered HTTP {status}: {str(res.get('message') or '')[:160]}",
                          code="twitch_failed")
    return res


def _gql(query, variables=None):
    status, res = _tw_http("POST", TW_GQL, headers={"Client-ID": TW_WEB_CLIENT},
                           body={"query": query, "variables": variables or {}})
    errs = res.get("errors") if isinstance(res, dict) else None
    data = res.get("data") if isinstance(res, dict) else None
    if status != 200 or not isinstance(data, dict):
        why = (errs[0].get("message") if isinstance(errs, list) and errs and isinstance(errs[0], dict) else "") or f"HTTP {status}"
        log(f"twitch web data refused a request: {why}")
        raise SourceError(502, "Twitch's public data did not answer as expected (" + str(why)[:160] + ").",
                          code="twitch_failed")
    if errs:
        log(f"twitch web data: partial answer ({str(errs[0])[:200]})")
    return data


def _tw_size(url, w, h):
    if not is_url(url):
        return None
    return re.sub(r"%?\{width\}", str(w), re.sub(r"%?\{height\}", str(h), url))


def _tw_stream(login, name, title, game, game_id, viewers, thumb, avatar=None):
    login = str(login or "").lower()
    if not TW_NAME.match(login):
        return None
    return {"login": login, "name": name or login, "title": (title or "").strip() or f"{name or login} is live",
            "game": game or "", "game_id": str(game_id or ""),
            "viewers": viewers if isinstance(viewers, int) else None,
            "thumbnail": _tw_size(thumb, 640, 360) or f"https://static-cdn.jtvnw.net/previews-ttv/live_user_{login}-640x360.jpg",
            "avatar": avatar if is_url(avatar) else None, "url": "https://www.twitch.tv/" + login}


def _helix_streams(rows):
    out = []
    for s in rows or []:
        if isinstance(s, dict) and s.get("type", "live") == "live":
            st = _tw_stream(s.get("user_login"), s.get("user_name"), s.get("title"), s.get("game_name"),
                            s.get("game_id"), s.get("viewer_count"), s.get("thumbnail_url"))
            if st:
                out.append(st)
    return out


_GQL_STREAM = """id title viewersCount previewImageURL(width: 640, height: 360)
  broadcaster { login displayName profileImageURL(width: 150) }
  game { id name displayName }"""


def _gql_streams(edges):
    out = []
    for e in edges or []:
        n = e.get("node") if isinstance(e, dict) else None
        if not isinstance(n, dict):
            continue
        b, g = n.get("broadcaster") or {}, n.get("game") or {}
        st = _tw_stream(b.get("login"), b.get("displayName"), n.get("title"), g.get("displayName") or g.get("name"),
                        g.get("id"), n.get("viewersCount"), n.get("previewImageURL"), b.get("profileImageURL"))
        if st:
            out.append(st)
    return out


def _tw_cached(key, ttl, fetch):
    """Answer from memory while fresh; otherwise one fetch at a time per key."""
    with _tw_cache_lock:
        hit = _tw_cache.get(key)
        if hit and time.time() - hit[0] < ttl:
            return hit[1], True
        lock = _tw_fetch_locks.setdefault(key, threading.Lock())
    with lock:
        with _tw_cache_lock:
            hit = _tw_cache.get(key)
            if hit and time.time() - hit[0] < ttl:
                return hit[1], True
        payload = fetch()
        with _tw_cache_lock:
            if len(_tw_cache) >= 80:
                for k in sorted(_tw_cache, key=lambda k: _tw_cache[k][0])[:20]:
                    _tw_cache.pop(k, None)
                    _tw_fetch_locks.pop(k, None)
            _tw_cache[key] = (time.time(), payload)
        return payload, False


_tw_top = {"direct_off_until": 0.0}


def _gql_top_streams():
    """Top live streams across Twitch from the public web data.

    The plain streams(first:) list comes back empty on the public data, so
    the list is asked for sorted by viewers. If that is refused or empty as
    well, it is put together from the per-category lists, which are known to
    answer: the live streams of the top categories, merged and sorted."""
    if time.time() >= _tw_top["direct_off_until"]:
        try:
            d = _gql("query($n: Int!) { streams(first: $n, options: {sort: VIEWER_COUNT}) { edges { node { %s } } } }"
                     % _GQL_STREAM, {"n": TW_LIVE_MAX})
            streams = _gql_streams((d.get("streams") or {}).get("edges"))
            if streams:
                return streams
            log("twitch live: the direct top list came back empty; using the top categories instead")
        except SourceError as e:
            log(f"twitch live: the direct top list was refused ({e}); using the top categories instead")
        _tw_top["direct_off_until"] = time.time() + 3600      # do not ask for it again for a while
    games = [g["id"] for g in twitch_games()["games"] if re.match(r"^\d{1,12}$", g["id"])][:TW_TOP_GAMES]
    lists, errors = [None] * len(games), []

    def one(i, gid):
        try:
            lists[i] = twitch_live(gid)["streams"]
        except SourceError as e:
            errors.append(e)
        except Exception as e:
            errors.append(SourceError(502, f"Twitch's public data did not answer as expected ({type(e).__name__}).",
                                      code="twitch_failed"))
    threads = [threading.Thread(target=one, args=(i, g), daemon=True) for i, g in enumerate(games)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    if errors and not any(lists):
        raise errors[0]
    streams, seen = [], set()
    for lst in lists:
        for st in lst or []:
            if st["login"] not in seen:
                seen.add(st["login"])
                streams.append(st)
    streams.sort(key=lambda st: -(st["viewers"] or 0))
    return streams[:TW_LIVE_MAX]


def twitch_live(game_id=""):
    """Top live streams right now, or the top streams of one category."""
    game_id = (game_id or "").strip()
    if game_id and not re.match(r"^\d{1,12}$", game_id):
        raise SourceError(400, "That is not a Twitch category.", code="bad_game")
    app = tw_app()

    def fetch():
        game = None
        if app:
            params = {"first": TW_LIVE_MAX}
            if game_id:
                params["game_id"] = game_id
            streams = _helix_streams(_helix(app, "/streams", params).get("data"))
            if game_id:
                rows = _helix(app, "/games", {"id": game_id}).get("data") or []
                if rows:
                    game = {"id": game_id, "name": rows[0].get("name") or "", "box": _tw_size(rows[0].get("box_art_url"), 285, 380)}
        elif game_id:
            d = _gql("query($id: ID!, $n: Int!) { game(id: $id) { id name displayName boxArtURL(width: 285, height: 380) "
                     "streams(first: $n) { edges { node { %s } } } } }" % _GQL_STREAM, {"id": game_id, "n": TW_LIVE_MAX})
            g = d.get("game") or {}
            streams = _gql_streams((g.get("streams") or {}).get("edges"))
            if g:
                game = {"id": game_id, "name": g.get("displayName") or g.get("name") or "", "box": g.get("boxArtURL")}
        else:
            streams = _gql_top_streams()
        streams.sort(key=lambda s: -(s["viewers"] or 0))
        log(f"twitch live{' category ' + game_id if game_id else ''}: {len(streams)} streams ({'helix' if app else 'web'})")
        return {"source": "helix" if app else "web", "game": game, "streams": streams}

    payload, cached = _tw_cached(("live", game_id, bool(app)), TW_LIVE_TTL, fetch)
    return dict(payload, cached=cached)


def twitch_games():
    """Top categories by viewers right now."""
    app = tw_app()

    def fetch():
        games = []
        if app:
            for g in _helix(app, "/games/top", {"first": 30}).get("data") or []:
                if isinstance(g, dict) and g.get("id"):
                    games.append({"id": str(g["id"]), "name": g.get("name") or "", "viewers": None,
                                  "box": _tw_size(g.get("box_art_url"), 285, 380)})
        else:
            d = _gql("query { games(first: 30) { edges { node { id name displayName viewersCount "
                     "boxArtURL(width: 285, height: 380) } } } }")
            for e in (d.get("games") or {}).get("edges") or []:
                g = e.get("node") if isinstance(e, dict) else None
                if isinstance(g, dict) and g.get("id"):
                    games.append({"id": str(g["id"]), "name": g.get("displayName") or g.get("name") or "",
                                  "viewers": g.get("viewersCount") if isinstance(g.get("viewersCount"), int) else None,
                                  "box": g.get("boxArtURL") if is_url(g.get("boxArtURL")) else None})
        log(f"twitch categories: {len(games)} ({'helix' if app else 'web'})")
        return {"source": "helix" if app else "web", "games": games}

    payload, cached = _tw_cached(("games", bool(app)), TW_LIVE_TTL, fetch)
    return dict(payload, cached=cached)


def twitch_search(query):
    """Channels matching a search, live ones first with what they are streaming."""
    q = " ".join((query or "").split())[:100]
    if not q:
        raise SourceError(400, "Type something to search for.", code="bad_query")
    app = tw_app()

    def fetch():
        chans = []
        if app:
            for c in _helix(app, "/search/channels", {"query": q, "first": 20}).get("data") or []:
                login = str(c.get("broadcaster_login") or "").lower()
                if not TW_NAME.match(login):
                    continue
                live = bool(c.get("is_live"))
                chans.append({"login": login, "name": c.get("display_name") or login,
                              "avatar": c.get("thumbnail_url") if is_url(c.get("thumbnail_url")) else None,
                              "live": live, "followers": None,
                              "stream": _tw_stream(login, c.get("display_name"), c.get("title"), c.get("game_name"),
                                                   c.get("game_id"), None, None) if live else None})
        else:
            d = _gql("query($q: String!) { searchFor(userQuery: $q, platform: \"web\", options: {targets: [{index: CHANNEL}]}) "
                     "{ channels { edges { item { ... on User { id login displayName profileImageURL(width: 150) "
                     "followers { totalCount } stream { %s } } } } } } }" % _GQL_STREAM, {"q": q})
            for e in ((d.get("searchFor") or {}).get("channels") or {}).get("edges") or []:
                u = e.get("item") if isinstance(e, dict) else None
                login = str((u or {}).get("login") or "").lower()
                if not TW_NAME.match(login):
                    continue
                s = u.get("stream")
                st = None
                if isinstance(s, dict):
                    g = s.get("game") or {}
                    st = _tw_stream(login, u.get("displayName"), s.get("title"), g.get("displayName") or g.get("name"),
                                    g.get("id"), s.get("viewersCount"), s.get("previewImageURL"), u.get("profileImageURL"))
                fol = (u.get("followers") or {}).get("totalCount")
                chans.append({"login": login, "name": u.get("displayName") or login,
                              "avatar": u.get("profileImageURL") if is_url(u.get("profileImageURL")) else None,
                              "live": st is not None, "followers": fol if isinstance(fol, int) else None, "stream": st})
        exact = q.lower().replace(" ", "")
        chans.sort(key=lambda c: (c["login"] != exact, not c["live"]))      # stable: Twitch's own order otherwise
        log(f"twitch search {q!r}: {len(chans)} channels ({'helix' if app else 'web'})")
        return {"source": "helix" if app else "web", "channels": chans[:20]}

    payload, cached = _tw_cached(("search", q.lower(), bool(app)), TW_LIVE_TTL, fetch)
    return dict(payload, query=q, cached=cached)


# -- the owner's Twitch login (OAuth authorization code flow)

def _tw_token_read():
    try:
        with open(TW_TOKEN_FILE) as f:
            d = json.load(f)
        return d if isinstance(d, dict) and d.get("access_token") else None
    except (OSError, ValueError):
        return None


def twitch_me(host=""):
    """What the page may know about the Twitch setup: no secrets, no tokens."""
    app, tok = tw_app(), _tw_token_read()
    logged = bool(app and tok and tok.get("client_id") == app["client_id"])
    return {"configured": bool(app), "logged_in": logged, "source": "helix" if app else "web",
            "user": {"login": tok.get("login") or "", "name": tok.get("name") or tok.get("login") or ""} if logged else None,
            "redirect_uri": _tw_redirect(app, host) if app else None}


def _tw_redirect(app, host):
    return app.get("redirect_uri") or f"https://{host}/twitch/callback"


def twitch_login_url(host, nxt):
    app = tw_app()
    if not app:
        raise SourceError(503, "Twitch login is not set up yet: the file twitch-app.json is missing on the Mac.",
                          code="twitch_app")
    now = time.time()
    for k in [k for k, v in _tw_states.items() if now - v[0] > 900]:
        _tw_states.pop(k, None)
    if len(_tw_states) > 50:
        _tw_states.clear()
    state = hashlib.sha256(os.urandom(32)).hexdigest()
    _tw_states[state] = (now, nxt)
    return TW_ID + "/authorize?" + urllib.parse.urlencode({
        "response_type": "code", "client_id": app["client_id"], "redirect_uri": _tw_redirect(app, host),
        "scope": TW_SCOPE, "state": state})


def twitch_callback(host, q):
    """Twitch sends the browser back here. Returns (ok, message, next)."""
    state = q.get("state", [""])[0]
    ent = _tw_states.pop(state, None) if state else None
    if not ent or time.time() - ent[0] > 900:
        return False, "This login link has expired. Go back to the player and tap Log in with Twitch again.", "/player"
    nxt = ent[1]
    if "error" in q:
        return False, "Twitch login was cancelled.", nxt
    app, code = tw_app(), q.get("code", [""])[0]
    if not app or not code:
        return False, "Twitch login could not be completed (the app file or the code is missing).", nxt
    try:
        status, res = _tw_http("POST", TW_ID + "/token", form={
            "client_id": app["client_id"], "client_secret": app["client_secret"], "code": code,
            "grant_type": "authorization_code", "redirect_uri": _tw_redirect(app, host)})
        if status != 200 or not res.get("access_token"):
            log(f"twitch login: token exchange refused (HTTP {status}: {str(res.get('message') or '')[:120]})")
            return False, "Twitch did not complete the login (" + (str(res.get("message") or "") or f"HTTP {status}")[:120] + ").", nxt
        me = (_helix(app, "/users", None, bearer=res["access_token"]).get("data") or [{}])[0]
    except SourceError as e:
        return False, str(e), nxt
    if not me.get("id"):
        return False, "Twitch did not say whose login this is. Try again.", nxt
    with _tw_token_lock:
        _tw_private_write(TW_TOKEN_FILE, {
            "client_id": app["client_id"], "access_token": res["access_token"], "refresh_token": res.get("refresh_token"),
            "expires_at": time.time() + int(res.get("expires_in") or 3600),
            "user_id": str(me["id"]), "login": me.get("login") or "", "name": me.get("display_name") or ""})
    with _tw_cache_lock:
        _tw_cache.pop(("followed",), None)
    log(f"twitch login: connected as {me.get('login')}")
    return True, "", nxt


def _tw_user_bearer(app, force=False):
    """The owner's token, refreshed when it is about to expire."""
    with _tw_token_lock:
        tok = _tw_token_read()
        if not tok or tok.get("client_id") != app["client_id"]:
            raise SourceError(401, "Not logged in to Twitch.", code="twitch_login")
        if not force and time.time() < float(tok.get("expires_at") or 0) - 120:
            return tok
        if not tok.get("refresh_token"):
            raise SourceError(401, "The Twitch login has expired. Log in again.", code="twitch_login")
        status, res = _tw_http("POST", TW_ID + "/token", form={
            "client_id": app["client_id"], "client_secret": app["client_secret"],
            "grant_type": "refresh_token", "refresh_token": tok["refresh_token"]})
        if status != 200 or not res.get("access_token"):
            if status in (400, 401):            # revoked or expired for good: forget it
                try:
                    os.unlink(TW_TOKEN_FILE)
                except OSError:
                    pass
                raise SourceError(401, "The Twitch login has expired. Log in again.", code="twitch_login")
            raise SourceError(502, f"Twitch could not renew the login (HTTP {status}).", code="twitch_failed")
        tok.update(access_token=res["access_token"], refresh_token=res.get("refresh_token") or tok["refresh_token"],
                   expires_at=time.time() + int(res.get("expires_in") or 3600))
        _tw_private_write(TW_TOKEN_FILE, tok)
        return tok


def twitch_followed():
    """Live streams from the channels the owner follows."""
    app = tw_app()
    if not app:
        raise SourceError(401, "Twitch login is not set up yet.", code="twitch_app")

    def fetch():
        tok = _tw_user_bearer(app)
        try:
            res = _helix(app, "/streams/followed", {"user_id": tok["user_id"], "first": 100}, bearer=tok["access_token"])
        except SourceError as e:
            if e.extra.get("code") != "twitch_login":
                raise
            tok = _tw_user_bearer(app, force=True)      # the token died early: renew once
            res = _helix(app, "/streams/followed", {"user_id": tok["user_id"], "first": 100}, bearer=tok["access_token"])
        streams = _helix_streams(res.get("data"))
        streams.sort(key=lambda s: -(s["viewers"] or 0))
        log(f"twitch followed: {len(streams)} live")
        return {"streams": streams}

    payload, cached = _tw_cached(("followed",), 90, fetch)
    return dict(payload, cached=cached)


def twitch_logout():
    app, tok = tw_app(), _tw_token_read()
    if app and tok:
        try:
            _tw_http("POST", TW_ID + "/revoke", form={"client_id": app["client_id"], "token": tok["access_token"]}, timeout=8)
        except SourceError:
            pass
    with _tw_token_lock:
        try:
            os.unlink(TW_TOKEN_FILE)
        except OSError:
            pass
    with _tw_cache_lock:
        _tw_cache.pop(("followed",), None)
    log("twitch login: disconnected")
    return twitch_me()


def twitch_selfcheck():
    """--twitch-check: try each list once and say what came back."""
    app = tw_app()
    print("source: " + ("helix (twitch-app.json found)" if app else "web (no twitch-app.json; public data)"))
    for name, fn in (("live", lambda: len(twitch_live()["streams"])), ("categories", lambda: len(twitch_games()["games"])),
                     ("search 'music'", lambda: len(twitch_search("music")["channels"]))):
        try:
            print(f"  {name}: ok, {fn()} results")
        except SourceError as e:
            print(f"  {name}: FAILED: {e}")
    me = twitch_me()
    print("login: " + (("connected as " + me["user"]["login"]) if me["logged_in"] else "not logged in"))
    if me["logged_in"]:
        try:
            print(f"  followed live: ok, {len(twitch_followed()['streams'])} live")
        except SourceError as e:
            print(f"  followed live: FAILED: {e}")


# ---------------------------------------------------------------- positions

class Positions:
    """Saved position per source, persisted to positions.json."""

    def __init__(self, path):
        self.path = path
        self.lock = threading.Lock()
        self.data = {}
        self.dirty = False
        try:
            with open(path, "r", encoding="utf-8") as f:
                d = json.load(f)
            if isinstance(d, dict):
                self.data = {k: v for k, v in d.items() if isinstance(v, dict)}
        except (OSError, ValueError):
            pass

    def get(self, key):
        with self.lock:
            return dict(self.data.get(key or "test", {}))

    def links(self, limit=8):
        """Recently played page links / URLs, newest first."""
        with self.lock:
            rows = [(k, dict(v)) for k, v in self.data.items() if is_url(k)]
        rows.sort(key=lambda r: r[1].get("updated", 0), reverse=True)
        return rows[:limit]

    def set(self, key, position, duration=None):
        if key is None:
            return
        link = _links.get(key) if is_url(key) else None
        with self.lock:
            e = self.data.setdefault(key, {})
            if link and link.get("title"):
                e["title"] = link["title"]
                e["live"] = bool(link.get("live"))
            if link and link.get("thumb"):
                e["thumb"] = link["thumb"]
            e["position"] = round(max(0.0, float(position)), 2)
            if duration:
                e["duration"] = round(float(duration), 2)
            e["updated"] = int(time.time())
            self.dirty = True

    def save(self):
        with self.lock:
            if not self.dirty:
                return
            body = json.dumps(self.data, indent=1, sort_keys=True)
            self.dirty = False
        tmp = self.path + ".tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                f.write(body)
            os.replace(tmp, self.path)
        except OSError as e:
            log("could not save positions:", e)


POS = Positions(POSITIONS_FILE)


# ---------------------------------------------------------------- one session

def detect_encoder():
    try:
        r = subprocess.run(["ffmpeg", "-hide_banner", "-encoders"], stdout=subprocess.PIPE,
                           stderr=subprocess.DEVNULL, timeout=15)
        if b"h264_videotoolbox" in r.stdout:
            return "h264_videotoolbox"
    except (OSError, subprocess.TimeoutExpired):
        pass
    return "libx264"


def build_cmd(source, offset, segdir, encoder, with_audio, plan=None, quality="720", fps=None, live=False, pace=True,
              rends=None, pipe=False):
    fps = fps or CFG.fps
    re_flag = ["-re"] if pace else []       # buffered sessions read as fast as they can encode
    qw, qh, qbr = PROFILES.get(quality, PROFILES["720"])
    if quality == "720":
        qbr = CFG.bitrate           # the --bitrate flag still tunes the default rung
    # warnings too: a live input that ffmpeg keeps waiting on says so only at this level
    cmd = ["ffmpeg", "-v", "warning", "-nostdin"]
    amap = "0:a:0"
    if pipe:
        # the stream arrives on stdin from yt-dlp's own downloader (see Run._feeder_cmd)
        cmd += ["-i", "pipe:0"]
    elif plan and plan["kind"] == "link":
        # resolved page link: one input, or separate video + audio inputs,
        # all in this ONE process so both outputs still share a clock
        for inp in plan["inputs"]:
            cmd += ["-reconnect", "1", "-reconnect_streamed", "1", "-reconnect_delay_max", "5"]
            if inp.get("ua"):
                cmd += ["-user_agent", inp["ua"]]
            if inp.get("headers"):
                cmd += ["-headers", "".join(f"{k}: {v}\r\n" for k, v in inp["headers"].items())]
            if inp.get("hls") and CFG.hls_picky:
                cmd += ["-extension_picky", "0"]     # sites serve HLS parts without .ts names
            if plan.get("live"):
                cmd += ["-rw_timeout", str(int(LIVE_IO_TIMEOUT * 1e6))]
            if offset > 0:
                cmd += ["-ss", f"{offset:.3f}"]
            cmd += re_flag + ["-i", inp["url"]]
        if len(plan["inputs"]) > 1:
            amap = "1:a:0"
    elif source is None:
        # one lavfi input carrying both streams: a counter picture and a tone
        # that beeps once a second, which makes A/V sync easy to judge
        graph = (f"testsrc2=size={qw}x{qh}:rate={fps}[out0];"
                 "sine=frequency=440:beep_factor=4:sample_rate=44100,volume=0.25[out1]")
        cmd += ["-re", "-f", "lavfi", "-i", graph]
    else:
        if is_url(source):
            cmd += ["-reconnect", "1", "-reconnect_streamed", "1", "-reconnect_delay_max", "5"]
        elif CFG.loop:
            cmd += ["-stream_loop", "-1"]
        if offset > 0:
            cmd += ["-ss", f"{offset:.3f}"]
        cmd += re_flag + ["-i", source]
    def fit(w, h):
        return (f"scale={w}:{h}:force_original_aspect_ratio=decrease,"
                f"pad={w}:{h}:(ow-iw)/2:(oh-ih)/2,setsar=1,format=yuv420p")

    def video_out(rate, pattern):
        """Encoder + segment muxer for one video output. Every output gets the
        same GOP and forced keyframes, so renditions cut at the same frames."""
        if encoder == "h264_videotoolbox":
            # live: keep up with the source. Files and VOD links: quality first.
            out = ["-c:v", "h264_videotoolbox", "-realtime", "1" if live else "0", "-allow_sw", "1",
                   "-profile:v", "main", "-bf", "0", "-b:v", rate]
        else:
            out = ["-c:v", "libx264", "-preset", "veryfast", "-tune", "zerolatency",
                   "-profile:v", "main", "-bf", "0", "-crf", "23",
                   "-maxrate", rate, "-bufsize", scale_rate(rate, 2),
                   "-keyint_min", str(fps), "-sc_threshold", "0"]
        return out + ["-g", str(fps), "-force_key_frames", "expr:gte(t,n_forced*1)",
                      "-bsf:v", "dump_extra=freq=keyframe,h264_metadata=aud=insert",
                      "-f", "segment", "-segment_time", "1", "-segment_time_delta", f"{0.5 / fps:.4f}",
                      "-segment_format", "h264", os.path.join(segdir, pattern)]

    rends = [h for h in (rends or [PRIMARY]) if h in RENDS]
    if len(rends) < 2:
        # one rendition only: the session's chosen quality profile
        vf = (f"fps={fps}:start_time=0,scale={qw}:{qh}:force_original_aspect_ratio=decrease,"
              f"pad={qw}:{qh}:(ow-iw)/2:(oh-ih)/2,setsar=1,format=yuv420p")
        cmd += ["-map", "0:v:0", "-vf", vf]
        cmd += video_out(qbr, "seg%06d.264")
    else:
        # one decode, one frame-rate conversion, then a branch per rendition
        graph = f"[0:v:0]fps={fps}:start_time=0,split={len(rends)}" + "".join(f"[s{h}]" for h in rends)
        for h in rends:
            graph += f";[s{h}]{fit(RENDS[h][0], RENDS[h][1])}[v{h}]"
        cmd += ["-filter_complex", graph]
        for h in rends:
            cmd += ["-map", f"[v{h}]"]
            cmd += video_out(scale_rate(CFG.bitrate, RENDS[h][2]),
                             "seg%06d.264" if h == PRIMARY else f"r{h}_%06d.264")
    if with_audio:
        cmd += ["-map", amap, "-vn", "-af", "aresample=async=1:first_pts=0",
                "-ar", str(AUDIO_RATE), "-ac", "1", "-c:a", "pcm_s16le",
                "-f", "s16le", "-flush_packets", "1", "pipe:1"]
    return cmd


_ingest_pref = {}       # live link -> the way in ("direct" / "yt-dlp") that last delivered video for it


def is_twitch_live(key, plan):
    host = (urllib.parse.urlsplit(key).hostname or "").lower() if is_url(key) else ""
    return bool(plan.get("live")) and (str(plan.get("site") or "").lower().startswith("twitch")
                                       or host == "twitch.tv" or host.endswith(".twitch.tv"))


class Run:
    """One decode session: one ffmpeg process, its segments and its PCM."""

    def __init__(self, sid, source, offset, quality="720", buffered=False, rends=None):
        self.rends = session_rends(source, rends)   # heights encoded side by side
        self.sid = sid
        self.source = source
        self.offset = offset
        self.quality = quality if quality in PROFILES else "720"
        self.fps = session_fps(source)  # fixed for the whole session: every time
                                        # derived from a frame count divides by it
        self.cond = threading.Condition()
        self.segdir = tempfile.mkdtemp(prefix="bbseg_")
        self.segs = {}              # index -> (path, first_frame, nframes)
        self.latest = -1
        self.frames = 0
        self.t_first = None         # wall time the first segment file appeared
        self.abuf = bytearray()     # recent PCM; abuf[0] is stream byte abase
        self.abase = 0
        self.atotal = 0
        self.aeof = False
        self.proc = None
        self.encoder = CFG.encoder
        self.has_audio = True
        self.duration = None
        self.live = False
        self.plan = None
        self.stopped = False        # killed on purpose (restart, idle, pause)
        self.exited = False         # ffmpeg is gone, scanner may take the last file
        self.finished = False       # exited and fully scanned
        self.exit_code = None
        self.error = None
        self.mjpeg = None
        self._scanner = None
        self.started = time.time()
        self.errtail = deque(maxlen=60)     # last lines ffmpeg (and yt-dlp, when it feeds) wrote to stderr
        self.ingest = "direct"      # "direct": ffmpeg opens the source; "yt-dlp": yt-dlp downloads, ffmpeg reads the pipe
        self.stalled = None         # "start" / "stream": ended by the watchdog
        self.t_seg = None           # wall time the newest complete segment was seen
        # -- buffer-ahead (see ENC_AHEAD): the encoder runs ahead of the viewer
        self.buffered = bool(buffered) and session_buffered(source)
        self.seg_keep = BUF_SEG_KEEP if self.buffered else SEG_KEEP
        self.akeep = float(BUF_SEG_KEEP + ENC_AHEAD + 5) if self.buffered else AUDIO_KEEP
        self.max_req = -1           # newest segment a client has asked for
        self.view = 0.0             # media seconds the viewer has reached (client-reported)
        self.held = False           # encoder currently paused by the throttle
        threading.Thread(target=self._supervise, daemon=True).start()
        if self.buffered:
            threading.Thread(target=self._throttle_loop, daemon=True).start()

    # -- lifecycle
    def _supervise(self):
        try:
            plan = source_plan(self.source)
        except SourceError as e:
            self._finish(1, str(e))
            return
        fresh = plan["kind"] != "link" or time.time() - plan["resolved_at"] < 30
        code, err = self._attempts(plan)
        if (code != 0 and not self.stopped and self.latest < 0 and not fresh and not self.stalled):
            # the cached media URL has gone stale: resolve once more and retry
            log(f"session {self.sid}: cached link failed ({err}); resolving again")
            try:
                plan = source_plan(self.source, force=True)
                code, err = self._attempts(plan)
            except SourceError as e:
                code, err = 1, str(e)
        if code != 0 and self.latest < 0 and plan["kind"] == "link" and not self.stalled:
            last = (err or "").strip().splitlines()[-1:] or ["no details"]
            err = "Could not play that link: the site did not deliver the stream (" + last[0][:200] + ")"
        self.exited = True
        if self._scanner:
            self._scanner.join(timeout=10)
        self._finish(code, err if code != 0 else None)

    def _attempts(self, plan):
        """Run ffmpeg for this plan, falling back through encoder/audio variants.
        Returns (exit code, error text)."""
        self.plan = plan
        if plan["kind"] == "link":
            info = {"duration": plan["duration"], "audio": plan["audio"], "video": True}
            self.live = plan["live"]
        else:
            info = probe(self.source)
        self.duration = info["duration"]
        if self.duration and not CFG.loop and self.offset >= self.duration:
            self.offset = 0.0
        if self.duration is None and is_url(self.source):
            self.offset = 0.0       # live stream: there is nothing to seek into
        if info["video"] is False:
            return 1, "source has no video stream"
        audio = info["audio"] is not False
        variants = [(self.encoder, audio)]
        if self.encoder != "libx264":
            variants.append(("libx264", audio))
        if audio and info["audio"] is None:
            variants.append(("libx264", False))
        if self._scanner is None:
            self._scanner = threading.Thread(target=self._scan_loop, daemon=True)
            self._scanner.start()
        # A live page link with one HLS input can be read two ways: by ffmpeg's own HLS
        # reader ("direct"), or by yt-dlp's downloader piped into ffmpeg ("yt-dlp").
        # Whichever goes first, the other is the second try when no video comes out.
        can_pipe = bool(plan["kind"] == "link" and plan.get("live") and CFG.ytdlp and len(plan["inputs"]) == 1
                        and plan["inputs"][0].get("hls"))
        first = "direct"
        if can_pipe:
            # Twitch's live CDN closes every segment read ffmpeg makes on its own (an
            # endless "Will reconnect ... End of file"), so Twitch live starts with yt-dlp.
            first = _ingest_pref.get(self.source) or ("yt-dlp" if is_twitch_live(self.source, plan) else "direct")
        live = self.live or (is_url(self.source) and not self.duration) or self.source is None
        code, err = 1, None
        for encoder, with_audio in variants:
            if self.stopped:
                break
            self.encoder, self.has_audio = encoder, with_audio
            self.ingest = first
            code, err = self._run_once(plan, live, pipe=first == "yt-dlp",
                                       limit=START_TIMEOUT if not can_pipe else START_TIMEOUT_FIRST[first])
            time.sleep(0.15)        # let the scanner catch up before judging
            if can_pipe and self.latest < 0 and not self.stopped and (self.stalled == "start" or code != 0):
                second = "direct" if first == "yt-dlp" else "yt-dlp"
                if not self.stalled:
                    self._log_tail(f"ffmpeg ({encoder}, audio={with_audio}, input {first}) failed with code {code}")
                log(f"session {self.sid}: retrying with " + ("yt-dlp's downloader feeding ffmpeg" if second == "yt-dlp"
                                                              else "ffmpeg reading the stream itself (input direct)"))
                self.ingest, self.stalled = second, None
                code, err = self._run_once(plan, live, pipe=second == "yt-dlp", limit=START_TIMEOUT)
            if self.stalled:
                last = (err or "").strip().splitlines()[-1:] or ["ffmpeg printed nothing"]
                waited = START_TIMEOUT if self.stalled == "start" else STALL_TIMEOUT
                err = (f"The stream did not start: no video arrived within {waited:.0f} seconds"
                       if self.stalled == "start" else
                       f"The stream stalled: no new video for {waited:.0f} seconds") + f" ({last[0][:200]})"
                code = code or 1
                break
            if self.stopped or code == 0:
                break
            time.sleep(0.15)        # let the scanner catch up before judging
            if self.latest >= 0:
                self._log_tail(f"ffmpeg exited with code {code} mid-stream")
                break
            self._log_tail(f"ffmpeg ({encoder}, audio={with_audio}, input {self.ingest}) failed with code {code}")
        return code, err

    def _feeder_cmd(self):
        return ([CFG.ytdlp, "--ignore-config", "--no-playlist", "--no-warnings", "--no-progress", "-q",
                 "-f", YTDLP_FORMAT] + _cookie_args() + ["-o", "-", "--", self.source])

    def _err_reader(self, stream, prefix=""):
        try:
            for raw in iter(stream.readline, b""):
                line = raw.decode("utf-8", "replace").rstrip()
                if line:
                    self.errtail.append(prefix + line[:400])
        except (OSError, ValueError):
            pass

    def _tail(self, n=12):
        return list(self.errtail)[-n:]

    def _log_tail(self, what, n=12):
        """One prominent block in server.log: what happened and what ffmpeg last said."""
        tail = self._tail(n)
        log(f"session {self.sid}: *** {what} ***" + ("".join("\n    | " + l for l in tail) if tail
                                                    else "\n    | (ffmpeg printed nothing)"))

    def _watch(self, proc, live, limit):
        """Start watchdog, then (live only) the stall watchdog. Ends the process; _attempts reports."""
        t0 = time.time()
        noted = False
        while proc.poll() is None and not self.stopped:
            now = time.time()
            if self.latest < 0:
                if not noted and now - t0 >= 5:
                    noted = True
                    self._log_tail(f"no segment yet, {now - t0:.0f}s after ffmpeg started ({self.encoder}, input {self.ingest})", 6)
                if now - t0 >= limit and not self.held:
                    self.stalled = "start"
                    self._log_tail(f"START WATCHDOG: no first segment after {now - t0:.0f}s "
                                   f"({self.encoder}, input {self.ingest}); ending ffmpeg")
                    break
            else:
                if noted != "first":
                    noted = "first"
                    tail = self._tail(4)
                    log(f"session {self.sid}: first segment {now - t0:.1f}s after ffmpeg started "
                        f"({self.encoder}, input {self.ingest})"
                        + ("; ffmpeg said: " + " / ".join(tail) if tail else ""))
                if live and not self.held and self.t_seg and now - self.t_seg >= STALL_TIMEOUT:
                    self.stalled = "stream"
                    self._log_tail(f"STALL WATCHDOG: no new segment for {now - self.t_seg:.0f}s; ending ffmpeg")
                    break
            time.sleep(0.25)
        if self.stalled:
            try:
                proc.kill()
            except OSError:
                pass

    def _run_once(self, plan, live, pipe, limit):
        """One ffmpeg process from start to exit. Returns (exit code, stderr tail)."""
        self.errtail.clear()
        cmd = build_cmd(self.source, self.offset, self.segdir, self.encoder, self.has_audio, plan,
                        self.quality, fps=self.fps, live=live, pace=not self.buffered and not pipe,
                        rends=self.rends, pipe=pipe)
        feeder = None
        try:
            if pipe:
                feeder = subprocess.Popen(self._feeder_cmd(), stdin=subprocess.DEVNULL,
                                          stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                threading.Thread(target=self._err_reader, args=(feeder.stderr, "yt-dlp: "), daemon=True).start()
            proc = subprocess.Popen(cmd, stdin=feeder.stdout if feeder else subprocess.DEVNULL, stderr=subprocess.PIPE,
                                    stdout=subprocess.PIPE if self.has_audio else subprocess.DEVNULL)
            if feeder:
                feeder.stdout.close()       # ffmpeg holds the read end now
        except OSError as e:
            if feeder:
                feeder.kill()
            return 1, f"cannot start ffmpeg: {e}"
        et = threading.Thread(target=self._err_reader, args=(proc.stderr,), daemon=True)
        et.start()
        with self.cond:
            self.proc = proc
            self.held = False
            self.abuf = bytearray()
            self.abase = self.atotal = 0
            self.aeof = False
            if self.stopped:
                proc.kill()
        pump = self._audio_loop if self.has_audio else self._silence_loop
        at = threading.Thread(target=pump, args=(proc,), daemon=True)
        at.start()
        wt = threading.Thread(target=self._watch, args=(proc, live, limit), daemon=True)
        wt.start()
        code = proc.wait()
        if feeder:
            try:
                feeder.kill()
            except OSError:
                pass
            feeder.wait()
        at.join(timeout=5)
        et.join(timeout=2)
        wt.join(timeout=2)
        return code, "\n".join(self._tail(8))[-500:].strip() or None

    def _finish(self, code, err):
        with self.cond:
            self.exit_code = code
            self.error = err
            self.exited = self.finished = True
            self.aeof = True
            self.cond.notify_all()
        if self.stopped:
            shutil.rmtree(self.segdir, ignore_errors=True)
        else:
            CTL.on_run_finished(self)

    def stop(self):
        with self.cond:
            if self.stopped:
                return
            self.stopped = True
            proc = self.proc
            finished = self.finished
            self.cond.notify_all()
        if self.mjpeg:
            self.mjpeg.stop()
        if proc:
            try:
                proc.kill()
            except OSError:
                pass
        if finished:
            shutil.rmtree(self.segdir, ignore_errors=True)

    # -- video segments
    def _scan_loop(self):
        seen = set()
        while True:
            final = self.exited
            try:
                names = sorted(n for n in os.listdir(self.segdir)
                               if n.startswith("seg") and n.endswith(".264"))
            except OSError:
                return
            if names and self.t_first is None:
                self.t_first = time.time()
            # a segment is complete once ffmpeg has opened the next one
            for n in (names if final else names[:-1]):
                if n in seen:
                    continue
                seen.add(n)
                path = os.path.join(self.segdir, n)
                try:
                    with open(path, "rb") as f:
                        data = f.read()
                    idx = int(n[3:-4])
                except (OSError, ValueError):
                    continue
                nframes = data.count(b"\x00\x00\x01\x09")   # access unit delimiters
                if not data:
                    continue
                with self.cond:
                    self.segs[idx] = (path, self.frames, nframes)
                    self.frames += nframes
                    if self.latest < 0 and self.plan and self.plan.get("kind") == "link" and self.plan.get("live"):
                        _ingest_pref[self.source] = self.ingest  # restarts of this stream go straight to what worked
                    self.latest = max(self.latest, idx)
                    self.t_seg = time.time()
                    old = [i for i in self.segs if i < self.latest - self.seg_keep]
                    for i in old:
                        for h in self.rends:
                            try:
                                os.unlink(rend_path(self.segdir, h, i))
                            except OSError:
                                pass
                        del self.segs[i]
                    self.cond.notify_all()
            if final or self.stopped:
                return
            time.sleep(0.05)

    def get_seg(self, idx, wait=0.0, rend=None):
        """(bytes, first_frame, nframes) or None. Waits for the next segment.
        With rend (a height in self.rends) the bytes are that rendition's;
        frame numbers always come from the primary one, which cuts at the
        same frames. self.served says which rendition a call returned."""
        with self.cond:
            if wait and idx not in self.segs and self.latest < idx <= self.latest + 2:
                self.cond.wait_for(lambda: idx in self.segs or self.stopped or self.finished, timeout=wait)
            ent = self.segs.get(idx)
        if not ent:
            return None
        path, served = ent[0], PRIMARY
        if rend in self.rends and rend != PRIMARY:
            alt, nxt = rend_path(self.segdir, rend, idx), rend_path(self.segdir, rend, idx + 1)
            for _ in range(10):         # complete once ffmpeg has opened the next one
                if self.exited or os.path.exists(nxt):
                    break
                time.sleep(0.05)
            if (self.exited or os.path.exists(nxt)) and os.path.exists(alt):
                path, served = alt, rend
        try:
            with open(path, "rb") as f:
                data = f.read()
        except OSError:
            return None
        if not data and served != PRIMARY:
            return self.get_seg(idx)
        threading.current_thread().bb_served = served
        return data, ent[1], ent[2]

    # -- audio
    def _audio_push(self, chunk):
        with self.cond:
            self.abuf += chunk
            self.atotal += len(chunk)
            excess = (len(self.abuf) - int(self.akeep * BPS)) & ~1
            if excess > 65536:
                del self.abuf[:excess]
                self.abase += excess
            self.cond.notify_all()

    def _audio_loop(self, proc):
        try:
            while True:
                chunk = proc.stdout.read1(16384)
                if not chunk:
                    break
                self._audio_push(chunk)
        except (OSError, ValueError):
            pass
        with self.cond:
            self.aeof = True
            self.cond.notify_all()

    def _silence_loop(self, proc):
        """Source without audio: publish silence so clients keep a clock."""
        while proc.poll() is None and not self.stopped:
            if self.t_first:
                want = int((time.time() - self.t_first) * AUDIO_RATE) * 2 - self.atotal
                if want > 0:
                    self._audio_push(bytes(min(want, BPS)))
            time.sleep(0.05)
        with self.cond:
            self.aeof = True
            self.cond.notify_all()

    def audio_limit(self, delay):
        """Bytes releasable to a client that wants `delay` s behind the encoder. Call with cond held."""
        if self.aeof:
            return self.atotal & ~1
        return max(0, self.atotal - int(delay * AUDIO_RATE) * 2)

    def audio_start(self, delay):
        lim = self.audio_limit(delay)
        return max(self.abase, lim - int(AUDIO_PREROLL * AUDIO_RATE) * 2, 0)

    def audio_read(self, cursor, delay, wait, min_bytes=2048, max_bytes=BPS * 2):
        """Return (bytes, new_cursor); bytes is None if the cursor fell out of the buffer."""
        with self.cond:
            self.cond.wait_for(lambda: self.stopped or self.audio_limit(delay) - cursor >= min_bytes
                               or (self.aeof and self.audio_limit(delay) > cursor), timeout=wait)
            if cursor < self.abase:
                return None, cursor
            lim = min(self.audio_limit(delay), cursor + max_bytes)
            if lim <= cursor:
                return b"", cursor
            return bytes(self.abuf[cursor - self.abase:lim - self.abase]), lim

    # -- buffer-ahead
    def _throttle_loop(self):
        """Pause ffmpeg (SIGSTOP) once it is ENC_AHEAD segments past the newest
        segment a client has fetched, continue it (SIGCONT) when that lead
        shrinks. The player's own buffer sits on top of this lead."""
        while not self.stopped and not self.finished:
            proc = self.proc
            if proc is not None and proc.poll() is None:
                lead = self.latest - self.max_req
                try:
                    if not self.held and lead >= ENC_AHEAD:
                        proc.send_signal(signal.SIGSTOP)
                        self.held = True
                    elif self.held and lead <= ENC_RESUME:
                        proc.send_signal(signal.SIGCONT)
                        self.held = False
                except OSError:
                    pass
            time.sleep(0.1)

    def note_client(self, idx=None, view=None):
        """A client asked for segment idx and/or reports its playback time."""
        with self.cond:
            if idx is not None and self.max_req < idx <= self.latest + 2:
                self.max_req = idx
            if view is not None:
                self.view = max(0.0, min(view, self.elapsed()))

    def av_audio(self, first, n, wait=4.0):
        """The PCM that belongs to frames [first, first+n): the same media
        time span as that video segment, so the player needs no audio delay."""
        a = int(round(first / self.fps * AUDIO_RATE)) * 2
        b = int(round((first + n) / self.fps * AUDIO_RATE)) * 2
        if not self.has_audio:
            return bytes(b - a)                 # silent source: silence keeps the clock
        with self.cond:
            self.cond.wait_for(lambda: self.atotal >= b or self.aeof or self.stopped, timeout=wait)
            lo, hi = max(a, self.abase), min(b, self.atotal)
            data = bytes(self.abuf[lo - self.abase:hi - self.abase]) if hi > lo else b""
        lead = min(b - a, max(0, lo - a))
        return bytes(lead) + data + bytes(max(0, b - a - lead - len(data)))   # gaps become silence

    # -- clock
    def elapsed(self):
        return max(self.atotal / BPS, self.frames / self.fps)

    def enc_position(self):
        """How far the encoder has got."""
        p = self.offset + self.elapsed()
        if self.duration:
            p = p % self.duration if CFG.loop else min(p, self.duration)
        return p

    def position(self):
        """How far the viewer has got. The same thing, unless buffered."""
        if not self.buffered:
            return self.enc_position()
        p = self.offset + min(self.view, self.elapsed())
        return min(p, self.duration) if self.duration else p


class Mjpeg:
    """JPEG fallback: re-encodes the session's own H.264 segments, so JPEG
    frames carry the same timestamps as the segments. Lives only while
    /frame.jpg (or /frames) is being requested."""

    def __init__(self, run):
        self.run = run
        self.cond = threading.Condition()
        self.fps = run.fps
        self.frames = deque(maxlen=self.fps * 6)    # (ts_seconds, jpeg)
        self.ledger = deque()                        # (first_frame, nframes) per fed segment
        self.last_req = time.time()
        self.dead = False
        self.proc = subprocess.Popen(
            ["ffmpeg", "-v", "error", "-nostdin", "-probesize", "32768", "-analyzeduration", "0",
             "-flags", "low_delay", "-threads", "1", "-f", "h264", "-framerate", str(self.fps),
             "-i", "pipe:0", "-r", str(self.fps), "-f", "image2pipe", "-c:v", "mjpeg", "-q:v", "5",
             "-threads", "1", "pipe:1"],     # single-threaded: no frame-delay, no reordering
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        threading.Thread(target=self._feed, daemon=True).start()
        threading.Thread(target=self._read, daemon=True).start()
        log(f"session {run.sid}: mjpeg pipeline started")

    def stop(self):
        if self.dead:
            return
        self.dead = True
        try:
            self.proc.kill()
        except OSError:
            pass
        with self.cond:
            self.cond.notify_all()
        log(f"session {self.run.sid}: mjpeg pipeline stopped")

    def _feed(self):
        run = self.run
        nxt = max(0, run.latest - 2)
        try:
            while not self.dead and not run.stopped:
                got = run.get_seg(nxt, wait=1.0)
                if got is None:
                    if run.latest > nxt:          # pruned or skipped
                        nxt = run.latest
                    elif run.finished:
                        break
                    else:
                        time.sleep(0.05)
                    continue
                data, first, n = got
                self.ledger.append((first, n))
                # a trailing delimiter lets the parser release the segment's last frame
                self.proc.stdin.write(data + b"\x00\x00\x00\x01\x09\xf0")
                self.proc.stdin.flush()
                nxt += 1
            self.proc.stdin.close()
        except (OSError, ValueError):
            pass

    def _read(self):
        buf = b""
        cur, left = 0, 0
        out = self.proc.stdout
        try:
            while not self.dead:
                chunk = out.read1(262144)
                if not chunk:
                    break
                buf += chunk
                while True:
                    a = buf.find(b"\xff\xd8")
                    b = buf.find(b"\xff\xd9", a + 2) if a >= 0 else -1
                    if a < 0 or b < 0:
                        if len(buf) > 8_000_000:
                            buf = buf[-1024:]
                        break
                    jpeg, buf = buf[a:b + 2], buf[b + 2:]
                    while left <= 0 and self.ledger:
                        cur, left = self.ledger.popleft()
                    with self.cond:
                        self.frames.append((cur / self.fps, jpeg))
                        self.cond.notify_all()
                    cur += 1
                    left -= 1
        except (OSError, ValueError):
            pass
        self.dead = True

    def pick(self, t):
        """Newest frame at or before media time t (or the oldest we have)."""
        with self.cond:
            best = None
            for f in self.frames:
                if f[0] <= t:
                    best = f
                else:
                    break
            if best is None and self.frames:
                best = self.frames[0]
            return best


# ---------------------------------------------------------------- controller

class Controller:
    def __init__(self):
        self.lock = threading.RLock()
        self.run = None
        self.sid = 0
        self.source = None
        self.offset = 0.0
        self.rest_state = "idle"    # state while no ffmpeg is running
        self.quality = "720"        # current rung of the quality ladder
        self.error = None
        self.duration = None
        self.last_activity = 0.0
        self.hold_until = 0.0
        self.clients = {}
        self.fps = CFG.fps          # frame rate of the latest session
        self.want_buffer = False    # the player that started this title asked for buf=1
        self.want_rends = None      # ... and for these renditions (rends=480,720,1080)
        self.end_pending = False    # buffered: encoder finished, the viewer has not yet
        self.restarts = deque(maxlen=4)

    # -- state
    def state(self):
        run = self.run
        if run is None or run.finished:
            return self.rest_state
        return "playing" if run.latest >= 0 else "starting"

    def decoding(self):
        run = self.run
        return bool(run and not run.finished)

    def position(self):
        run = self.run
        if run and not run.stopped and (run.latest >= 0 or run.atotal):
            if run.finished and self.rest_state == "ended" and not self.end_pending:
                return 0.0
            return run.position()
        return self.offset

    def is_live(self):
        ent = _links.get(self.source) if is_url(self.source) else None
        return bool(ent and ent.get("live"))

    def viewers(self):
        now = time.time()
        with self.lock:
            return sum(1 for t in self.clients.values() if now - t < 5.0)

    def status(self):
        with self.lock:
            run = self.run
            dur = (run.duration if run else None) or self.duration
            return {
                "version": 3, "session": self.sid, "state": self.state(),
                "decoding": self.decoding(), "viewers": self.viewers(),
                "source": public_src(self.source), "title": title_of(self.source),
                "position": round(self.position(), 2),
                "offset": round(run.offset if run else self.offset, 3),
                "duration": round(dur, 2) if dur else None,
                "seekable": bool(dur) and self.source is not None and not self.is_live(),
                "live": self.is_live(),
                "loop": bool(CFG.loop and self.source is not None and not is_url(self.source)),
                "fps": run.fps if run else self.fps, "width": PROFILES[self.quality][0], "height": PROFILES[self.quality][1],
                "quality": self.quality,
                "seg_latest": run.latest if run else -1,
                "audio_rate": AUDIO_RATE, "audio_delay": AUDIO_DELAY,
                "has_audio": run.has_audio if run else None,
                "account": bool(CFG.cookies or CFG.browser_cookies),
                "ytdlp": bool(CFG.ytdlp),
                "picks": bool(CFG.ytdlp) and bool(CFG.cookies or CFG.browser_cookies or os.path.isfile(PICKS_FILE)),
                "encoder": run.encoder if run else CFG.encoder,
                "ingest": run.ingest if run else None,
                "mjpeg": bool(run and run.mjpeg and not run.mjpeg.dead),
                "rends": run.rends if run else [PRIMARY],
                "buffered": bool(run and run.buffered),
                "buf_seg": int(run.view) if run and run.buffered else None,
                "error": self.error,
            }

    # -- transitions
    def _start(self):
        """Start a new session at self.source/self.offset. Lock held."""
        if self.run:
            self.run.stop()
        self.sid += 1
        self.error = None
        self.rest_state = "idle"
        self.last_activity = time.time()
        self.end_pending = False
        self.run = Run(self.sid, self.source, self.offset, self.quality, buffered=self.want_buffer, rends=self.want_rends)
        self.fps = self.run.fps
        log(f"session {self.sid}: start {public_src(self.source)!r} at {self.offset:.1f}s, {self.fps} fps"
            + (", buffered" if self.run.buffered else "")
            + (f", renditions {self.run.rends}" if len(self.run.rends) > 1 else ""))

    @staticmethod
    def _near_end(pos, dur):
        return bool(dur) and (pos >= dur - END_SLACK or pos >= dur * END_FRACTION)

    def play(self, key, t, quality=None, buffer=False, rends=None):
        # local files probe in milliseconds (and are cached): know the duration
        # up front so the very first status already says "seekable"
        # Page links are resolved here too (cached afterwards), so /play can
        # answer with the real title or a plain error. Raises SourceError.
        plan = source_plan(key)
        if plan["kind"] == "link":
            duration = plan["duration"]
            if plan["live"]:
                t = 0.0
        else:
            # direct URLs are probed here as well: the session's frame rate is
            # fixed when it starts, so it has to be known by then
            duration = probe(key)["duration"] if key is not None else None
        with self.lock:
            self._remember()
            self.want_buffer = bool(buffer)
            self.want_rends = rends
            if t is None:
                saved = POS.get(key).get("position", 0.0) if key is not None else 0.0
                t = max(0.0, saved - RESUME_REWIND) if saved > RESUME_REWIND else 0.0
            self.source = key
            self.offset = 0.0 if key is None else max(0.0, t)
            if quality in PROFILES:
                self.quality = quality
            self.duration = duration
            self.hold_until = 0.0
            self.restarts.clear()
            self._start()

    def _remember(self):
        """Fold the running session's progress into offset + positions. Lock held."""
        run = self.run
        if run and not run.stopped and not run.finished and run.latest >= 0:
            self.offset = run.position()
            self.duration = run.duration or self.duration
            POS.set(self.source, self.offset, run.duration)
        elif run and not run.stopped and self.end_pending:
            # buffered: the encoder is done, the viewer was still watching
            vp = run.position()
            self.offset = 0.0 if self._near_end(vp, run.duration) else vp
            POS.set(self.source, self.offset, run.duration)

    def stop(self, t=None, reason="stopped"):
        with self.lock:
            self._remember()
            pend, self.end_pending = self.end_pending, False
            run, self.run = self.run, None
            if run:
                self.duration = run.duration or self.duration
                run.stop()
                log(f"session {run.sid}: {reason} at {self.offset:.1f}s")
            if pend:
                # paused or left inside the buffered tail: that is not "finished"
                if t is not None:
                    self.offset = 0.0 if self._near_end(t, self.duration) else max(0.0, t)
                    POS.set(self.source, self.offset, self.duration)
                if self.offset > 0:
                    self.rest_state = "idle"
            elif t is not None and self.source is not None and self.rest_state != "ended":
                self.offset = max(0.0, t)
                POS.set(self.source, self.offset, self.duration)
        POS.save()

    def touch(self, cid, autostart=True):
        """Record viewer activity; start decoding if a viewer shows up while idle."""
        now = time.time()
        with self.lock:
            self.last_activity = now
            if cid:
                self.clients[cid] = now
                if len(self.clients) > 200:
                    self.clients = {c: t for c, t in self.clients.items() if now - t < 60}
            if (autostart and self.run is None and self.rest_state == "idle"
                    and now >= self.hold_until):
                self._start()
            return self.run

    def on_run_finished(self, run):
        with self.lock:
            if run is not self.run or run.stopped:
                return
            dur = run.duration
            pos = run.enc_position() if run.latest >= 0 else run.offset     # the encoder's position
            view = run.position() if run.latest >= 0 else run.offset        # the viewer's (same unless buffered)
            # ffmpeg also exits 0 when a network source simply stops sending.
            # It is the end only when the position says so (last 5 s or 2 %),
            # when no length is known (live), or when a (re)start of a local
            # file past the real end of its data produced nothing at all.
            at_end = (not dur or pos >= dur - END_SLACK or pos >= dur * END_FRACTION
                      or (run.latest < 0 and run.offset > 0 and not is_url(self.source)))
            if run.exit_code == 0 and at_end:
                self.rest_state = "ended"
                self.duration = run.duration
                if run.buffered and dur and not self._near_end(view, dur):
                    # everything is encoded, but the viewer still has the buffer to
                    # watch: the title is finished only when they get there
                    self.end_pending = True
                    self.offset = view
                    POS.set(self.source, view, dur)
                    log(f"session {run.sid}: encoder reached the end (viewer at {view:.0f}s)")
                else:
                    self.offset = 0.0
                    POS.set(self.source, 0.0, run.duration)
                    log(f"session {run.sid}: reached the end")
            else:
                early = run.exit_code == 0
                why = (f"the source stopped early, at {pos:.0f}s of {dur:.0f}s" if early
                       else run.error or f"ffmpeg exited with code {run.exit_code}")
                now = time.time()
                recent = [x for x in self.restarts if now - x < 60]
                if run.latest >= 0 and now - run.started > 10 and len(recent) < 3:
                    # died mid-stream (network source dropped?): pick up where it was
                    self.restarts.append(now)
                    self.offset = view
                    POS.set(self.source, view, dur)     # exact, not the last periodic save
                    log(f"session {run.sid}: ffmpeg stopped ({why}); restarting")
                    self._start()
                    return
                self.rest_state = "error"
                self.error = ("The stream stopped before the end. Try again to continue from where it stopped."
                              if early else why)
                if run.latest >= 0:
                    self.offset = view
                    POS.set(self.source, view, dur)     # keep the resume point
                log(f"session {run.sid}: error: {why}")
        POS.save()

    def housekeeping(self):
        last_save = 0.0
        while True:
            time.sleep(1.0)
            now = time.time()
            with self.lock:
                run = self.run
                idle = now - self.last_activity > IDLE_GRACE
                mj = run.mjpeg if run else None
                if mj and (mj.dead or now - mj.last_req > IDLE_GRACE):
                    mj.stop()
                    run.mjpeg = None
            if run and idle:
                self.stop(reason="idle stop (no viewers)")
            elif run and not run.finished and run.latest >= 0 and now - last_save >= SAVE_EVERY:
                last_save = now
                POS.set(self.source, run.position(), run.duration)
                POS.save()
            elif run and self.end_pending and now - last_save >= SAVE_EVERY:
                last_save = now
                with self.lock:                 # buffered tail: follow the viewer to the end
                    if run is self.run and self.end_pending:
                        vp = run.position()
                        if self._near_end(vp, run.duration):
                            self.end_pending = False
                            vp = 0.0
                        self.offset = vp
                        POS.set(self.source, vp, run.duration)
                POS.save()

    def mjpeg_for(self, run):
        with self.lock:
            if run.stopped:
                return None
            if run.mjpeg is None or run.mjpeg.dead:
                try:
                    run.mjpeg = Mjpeg(run)
                except OSError:
                    return None
            run.mjpeg.last_req = time.time()
            return run.mjpeg

    def shutdown(self):
        run = self.run
        try:
            self.stop(reason="server shutdown")
        except Exception:
            pass
        if run:                     # daemon threads may not get to it before exit
            try:
                if run.proc:
                    run.proc.wait(timeout=3)
            except Exception:
                pass
            shutil.rmtree(run.segdir, ignore_errors=True)


CTL = Controller()


# ---------------------------------------------------------------- library

def list_library():
    items = []
    if CFG.media:
        for root, dirs, files in os.walk(CFG.media):
            rel_root = os.path.relpath(root, CFG.media)
            depth = 0 if rel_root == "." else rel_root.count(os.sep) + 1
            dirs[:] = sorted(d for d in dirs if not d.startswith(".")) if depth < 4 else []
            for fn in sorted(files, key=str.lower):
                if fn.startswith(".") or os.path.splitext(fn)[1].lower() not in VIDEO_EXT:
                    continue
                path = os.path.realpath(os.path.join(root, fn))
                try:
                    st = os.stat(path)
                except OSError:
                    continue
                saved = POS.get(path)
                items.append({
                    "name": title_of(path),
                    "src": os.path.relpath(os.path.join(root, fn), CFG.media),
                    "folder": "" if rel_root == "." else rel_root,
                    "size": st.st_size, "mtime": int(st.st_mtime),
                    "position": saved.get("position", 0.0),
                    "duration": saved.get("duration") or cached_duration(path),
                    "updated": saved.get("updated", 0),
                })
        missing = [os.path.join(CFG.media, i["src"]) for i in items if not i["duration"]]
        if missing:
            _probe_in_background(missing)
    links = [{"name": v.get("title") or title_of(k), "src": k, "position": v.get("position", 0.0),
              "duration": v.get("duration"), "live": bool(v.get("live")), "updated": v.get("updated", 0),
              "host": urlparse(k).hostname or "", "thumb": v.get("thumb")} for k, v in POS.links()]
    return {"media": bool(CFG.media), "items": items, "links": links,
            "link_support": bool(CFG.ytdlp), "now": CTL.status()}


_bg_probe = {"busy": False}


def _probe_in_background(paths):
    """Fill in durations so the next library listing can show them."""
    if _bg_probe["busy"]:
        return
    _bg_probe["busy"] = True

    def work():
        try:
            for p in paths[:500]:
                probe(os.path.realpath(p))
        finally:
            _bg_probe["busy"] = False
    threading.Thread(target=work, daemon=True).start()


_thumb_sem = threading.Semaphore(2)


def make_thumb(path):
    try:
        st = os.stat(path)
    except OSError:
        return None
    name = hashlib.sha1(f"{path}|{st.st_mtime_ns}|{st.st_size}".encode()).hexdigest() + ".jpg"
    cached = os.path.join(THUMB_DIR, name)
    try:
        with open(cached, "rb") as f:
            return f.read()
    except OSError:
        pass
    with _thumb_sem:
        dur = probe(path)["duration"]
        for ss in ([dur * 0.1] if dur else [10.0]) + [0.0]:
            try:
                r = subprocess.run(
                    ["ffmpeg", "-v", "error", "-nostdin", "-ss", f"{ss:.2f}", "-i", path,
                     "-frames:v", "1", "-vf", "scale=480:-2", "-q:v", "5", "-f", "mjpeg", "pipe:1"],
                    stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=20)
            except (OSError, subprocess.TimeoutExpired):
                return None
            if r.returncode == 0 and r.stdout.startswith(b"\xff\xd8"):
                try:
                    os.makedirs(THUMB_DIR, exist_ok=True)
                    with open(cached + ".tmp", "wb") as f:
                        f.write(r.stdout)
                    os.replace(cached + ".tmp", cached)
                except OSError:
                    pass
                return r.stdout
    return None


# ---------------------------------------------------------------- HTTP

LOGIN_PAGE = """<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>BeansBuild Stream</title>
<body style="margin:0;background:#0b0b0c;color:#f5f5f4;font-family:-apple-system,Segoe UI,Roboto,sans-serif;display:flex;align-items:center;justify-content:center;height:100vh">
<form action="/login" method="get" style="display:flex;flex-direction:column;gap:16px;width:min(520px,90vw)">
<div style="font-size:28px;font-weight:600">BeansBuild Stream</div>
<div style="color:#a1a1aa;font-size:17px">__MSG__</div>
<input name="k" type="password" placeholder="Access token" autocomplete="off" autocapitalize="off" style="font-size:22px;padding:16px;border-radius:12px;border:1px solid #3f3f46;background:#18181b;color:#fff">
<button style="font-size:22px;font-weight:600;padding:16px;border-radius:12px;border:0;background:#e11d48;color:#fff">Unlock</button>
</form></body>"""

_auth_fails = deque(maxlen=64)
_auth_lock = threading.Lock()


def _auth_failed():
    with _auth_lock:
        _auth_fails.append(time.time())


def _auth_throttled():
    now = time.time()
    with _auth_lock:
        return sum(1 for t in _auth_fails if now - t < 60) >= 30


def _qfloat(q, name, default=None):
    try:
        v = float(q[name][0])
        return v if v == v and abs(v) != float("inf") else default
    except (KeyError, ValueError, IndexError):
        return default


def _qint(q, name, default=None):
    try:
        return int(q[name][0])
    except (KeyError, ValueError, IndexError):
        return default


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "BeansStream/3"
    timeout = 30                 # socket timeout: dead peers and stuck writes end here

    def log_message(self, *args):
        pass

    def do_GET(self):
        try:
            self._route()
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, socket.timeout, TimeoutError):
            self.close_connection = True

    def do_OPTIONS(self):
        """CORS preflight for the X-BB-Req header, from --allow-origin origins only."""
        headers = {}
        origin = self.headers.get("Origin")
        if origin and origin in CFG.origins:
            headers = {"Access-Control-Allow-Methods": "GET", "Access-Control-Allow-Headers": "X-BB-Req",
                       "Access-Control-Max-Age": "600"}
        try:
            self._send(204, headers=headers)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, socket.timeout, TimeoutError):
            self.close_connection = True

    # -- helpers
    def _send(self, code, body=b"", ctype="text/plain; charset=utf-8", headers=None, cache="no-store"):
        """Every response carries Content-Length, so errors never break keep-alive."""
        if isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(code)
        if code != 204:
            self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", cache)
        self._cors()
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        if body:
            self.wfile.write(body)

    def _json(self, code, obj, headers=None):
        self._send(code, json.dumps(obj), "application/json", headers)

    def _cors(self):
        origin = self.headers.get("Origin")
        if origin and origin in CFG.origins:
            self.send_header("Access-Control-Allow-Origin", origin)
            self.send_header("Access-Control-Allow-Credentials", "true")
            self.send_header("Access-Control-Expose-Headers", EXPOSED)
            self.send_header("Vary", "Origin")

    def _wants_html(self):
        return "text/html" in (self.headers.get("Accept") or "")

    def _authed(self, q):
        """True, False, or None when throttled. While throttled nothing is
        compared at all, so a guess learns nothing (same rule as /login). A
        wrong cookie counts as a failed attempt too: the cookie is derived
        from the token, so it would otherwise be a way to guess unthrottled."""
        if not CFG.token:
            return True
        if _auth_throttled():
            return None
        tried = False
        for part in (self.headers.get("Cookie") or "").split(";"):
            name, _, val = part.strip().partition("=")
            if name == "bb_auth":
                if hmac.compare_digest(val.encode(), CFG.cookie.encode()):
                    return True
                tried = True
        k = q.get("k", [None])[0]
        if k is not None:
            if hmac.compare_digest(k.encode(), CFG.token.encode()):
                return True
            tried = True
        if tried:
            _auth_failed()
        return False

    def _own_request(self, q):
        """/play and /stop change state, and a cookie alone is sent on any
        cross-site navigation. They also need proof the request was built on
        purpose: the X-BB-Req header (a page on another site cannot add a
        header without a CORS preflight, which only --allow-origin origins
        pass) or the token itself in the URL."""
        if self.headers.get("X-BB-Req") == "1":
            return True
        k = q.get("k", [None])[0]
        return bool(CFG.token and k is not None and hmac.compare_digest(k.encode(), CFG.token.encode()))

    def _state_headers(self, run):
        return {"X-Session": str(CTL.sid), "X-Seg-Latest": str(run.latest if run else -1),
                "X-Stream-State": CTL.state()}

    def _stale(self, q):
        """True (and a 409 sent) when the client talks about an old session."""
        s = _qint(q, "s")
        if s is not None and s != CTL.sid:
            self._send(409, "stale session", headers=self._state_headers(CTL.run))
            return True
        return False

    # -- routing
    def _route(self):
        parsed = urlparse(self.path)
        path = parsed.path
        q = parse_qs(parsed.query)
        if path == "/login":
            return self._login(q)
        if path == "/twitch/callback":
            # Twitch sends the browser back here. The request is accepted on its
            # one-time state value (made by /twitch/login, which needs the token),
            # so it works even where the browser holds back the cookie.
            if _auth_throttled():
                return self._send(429, "too many attempts, wait a minute")
            host = self.headers.get("X-Forwarded-Host") or self.headers.get("Host") or ""
            ok, msg, nxt = twitch_callback(host, q)
            if ok:
                return self._send(302, headers={"Location": nxt})
            _auth_failed()
            return self._send(400, self._tw_page(msg, nxt), "text/html; charset=utf-8")
        ok = self._authed(q)
        if ok is None:
            return self._send(429, "too many attempts, wait a minute")
        if not ok:
            if self._wants_html():
                return self._send(401, LOGIN_PAGE.replace("__MSG__", "Enter the access token to continue."),
                                  "text/html; charset=utf-8")
            return self._send(401, "unauthorized: open /login?k=TOKEN first")
        cid = (q.get("c", [""])[0] or self.client_address[0])[:32]
        if path == "/seg":
            self._seg(q, cid)
        elif path == "/audio":
            self._audio(q, cid)
        elif path == "/frame.jpg":
            self._frame_jpg(q, cid)
        elif path == "/status.json":
            if "alive" in q:        # a buffered player fetches nothing while its buffer is full
                run = CTL.touch(cid, autostart=False)
                if run and _qint(q, "s") == run.sid:
                    run.note_client(view=_qfloat(q, "p"))
            self._json(200, CTL.status())
        elif path in ("/play", "/stop") and not self._own_request(q):
            self._json(403, {"error": "This request needs the X-BB-Req: 1 header (or k=TOKEN).",
                             "code": "need_header"})
        elif path == "/play":
            self._play(q, cid)
        elif path == "/send":
            self._send_to_truck(q)
        elif path == "/stop":
            self._stop(q)
        elif path == "/api/library":
            self._json(200, list_library())
        elif path == "/api/ytsearch":
            try:
                self._json(200, search_response(q.get("q", [""])[0]))
            except SourceError as e:
                self._json(e.code, e.as_json())
        elif path == "/api/ytfeed":
            try:
                self._json(200, feed_response(q.get("feed", [""])[0]))
            except SourceError as e:
                self._json(e.code, e.as_json())
        elif path == "/api/services":
            self._json(200, {"services": service_shelf()})
        elif path == "/api/picks":
            self._json(200, picks_response())
        elif path == "/api/ytchannels":
            try:
                self._json(200, channels_response(q.get("q", [""])[0]))
            except SourceError as e:
                self._json(e.code, e.as_json())
        elif path == "/api/ytchannel":
            try:
                # the player sends its viewer id as c= on every request, which used
                # to replace the channel here; it now names the channel with channel=
                self._json(200, channel_response((q.get("channel") or q.get("c") or [""])[0],
                                                 q.get("tab", ["videos"])[0]))
            except SourceError as e:
                self._json(e.code, e.as_json())
        elif path == "/api/twitch":
            try:
                # the player sends its viewer id as c= on every request, so it names
                # the channel with channel=; a direct call may use c=
                self._json(200, twitch_response((q.get("channel") or q.get("c") or [""])[0]))
            except SourceError as e:
                self._json(e.code, e.as_json())
        elif path in ("/api/twitch/live", "/api/twitch/games", "/api/twitch/search", "/api/twitch/followed",
                      "/api/twitch/me", "/api/twitch/logout"):
            host = self.headers.get("X-Forwarded-Host") or self.headers.get("Host") or ""
            try:
                if path == "/api/twitch/live":
                    out = twitch_live(q.get("game", [""])[0])
                elif path == "/api/twitch/games":
                    out = twitch_games()
                elif path == "/api/twitch/search":
                    out = twitch_search(q.get("q", [""])[0])
                elif path == "/api/twitch/followed":
                    out = twitch_followed()
                elif path == "/api/twitch/logout":
                    if not self._own_request(q):
                        return self._json(403, {"error": "This request needs the X-BB-Req: 1 header (or k=TOKEN).",
                                                "code": "need_header"})
                    out = twitch_logout()
                else:
                    out = twitch_me(host)
                self._json(200, out)
            except SourceError as e:
                self._json(e.code, e.as_json())
        elif path == "/twitch/login":
            host = self.headers.get("X-Forwarded-Host") or self.headers.get("Host") or ""
            nxt = q.get("next", ["/player#twitch"])[0]
            if not nxt.startswith("/") or nxt.startswith("//") or "\\" in nxt or "\r" in nxt or "\n" in nxt:
                nxt = "/player#twitch"
            try:
                self._send(302, headers={"Location": twitch_login_url(host, nxt)})
            except SourceError as e:
                self._send(e.code, self._tw_page(str(e), "/player#twitch"), "text/html; charset=utf-8")
        elif path == "/thumb":
            self._thumb(q)
        elif path in ("/player", "/launcher/player.html"):
            self._file(PLAYER_HTML)
        elif path in ("/launcher", "/launcher/", "/launcher/index.html"):
            self._file(os.path.join(LAUNCHER_DIR, "index.html"))
        elif path == "/frames":
            self._frames(cid)
        elif path == "/":
            if self._wants_html():
                return self._send(302, headers={"Location": "/player"})
            s = CTL.status()
            self._send(200, (
                "beansbuild stream server v3\n"
                f"source: {s['source']}\nstate: {s['state']}\nsession: {s['session']}\n"
                f"position: {s['position']}\nduration: {s['duration']}\n"
                f"decoding: {'on' if s['decoding'] else 'idle (starts when a viewer connects)'}\n"
                f"viewers: {s['viewers']}\nencoder: {s['encoder']}\n"
                "endpoints: /player /status.json /play /stop /api/library /api/ytsearch /api/ytfeed /api/ytchannels /api/ytchannel /api/picks /api/services /api/twitch /api/twitch/live /api/twitch/games /api/twitch/search /api/twitch/followed /api/twitch/me /thumb /seg /frame.jpg /frames /audio /login\n"))
        else:
            self._send(404, "not found")

    @staticmethod
    def _tw_page(msg, nxt):
        esc = msg.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
        return ("<!doctype html><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">"
                "<title>Twitch login</title><body style=\"margin:0;background:#0b0b0c;color:#f5f5f4;font-family:-apple-system,"
                "Segoe UI,Roboto,sans-serif;display:flex;flex-direction:column;gap:24px;align-items:center;justify-content:center;"
                "height:100vh;padding:30px;text-align:center\"><div style=\"font-size:26px;font-weight:600;max-width:900px\">"
                + esc + "</div><a href=\"" + nxt.replace("\"", "%22") + "\" style=\"font-size:22px;font-weight:600;padding:18px 34px;"
                "border-radius:14px;background:#e11d48;color:#fff;text-decoration:none\">Back to the player</a></body>")

    def _login(self, q):
        k = q.get("k", [""])[0]
        if CFG.token:
            if _auth_throttled():
                return self._send(429, "too many attempts, wait a minute")
            if not hmac.compare_digest(k.encode(), CFG.token.encode()):
                if k:
                    _auth_failed()
                msg = "That token is not right. Try again." if k else "Enter the access token to continue."
                return self._send(401, LOGIN_PAGE.replace("__MSG__", msg), "text/html; charset=utf-8")
        nxt = q.get("next", ["/player"])[0]
        if not nxt.startswith("/") or nxt.startswith("//") or "\\" in nxt or "\r" in nxt or "\n" in nxt:
            nxt = "/player"
        headers = {"Location": nxt}
        if CFG.token:
            secure = "; Secure" if self.headers.get("X-Forwarded-Proto", "").lower() == "https" else ""
            headers["Set-Cookie"] = (f"bb_auth={CFG.cookie}; Path=/; Max-Age=315360000; "
                                     f"HttpOnly; SameSite=Lax{secure}")
        self._send(302, headers=headers)

    def _file(self, path):
        try:
            with open(path, "rb") as f:
                body = f.read()
        except OSError:
            return self._send(404, "not found")
        self._send(200, body, "text/html; charset=utf-8", cache="no-cache")

    # -- control
    def _play(self, q, cid):
        t = _qfloat(q, "t")
        try:
            key = resolve_source(q["src"][0].strip()) if "src" in q else CTL.source
            rends = [int(x) for x in q.get("rends", [""])[0].split(",") if x.isdigit() and int(x) in RENDS]
            CTL.play(key, t, q.get("quality", [None])[0], buffer=q.get("buf", [""])[0] == "1", rends=rends or None)
        except SourceError as e:
            return self._json(e.code, e.as_json())
        CTL.touch(cid, autostart=False)
        self._json(200, CTL.status())

    def _send_to_truck(self, q):
        """The phone's "Send to Truck" shortcut: one URL carrying the token.
        The token appears in no page; it lives only inside the shortcut on
        the owner's phone. Play starts in the background (a link can take a
        few seconds to resolve) and any screen watching the session follows."""
        k = q.get("k", [None])[0]
        if not CFG.token or not k or not hmac.compare_digest(k, CFG.token):
            return self._send(401, "bad token\n")
        src = (q.get("src", [""])[0] or "").strip()
        if not src:
            return self._send(400, "missing src\n")

        def go():
            try:
                CTL.play(resolve_source(src), _qfloat(q, "t"))
                log(f"send-to-truck: playing {src!r}")
            except SourceError as e:
                log(f"send-to-truck refused {src!r}: {e}")
            except Exception as e:      # never take the handler thread down
                log(f"send-to-truck failed {src!r}: {e}")

        threading.Thread(target=go, daemon=True).start()
        self._send(200, "<!doctype html><title>Sent</title>"
                        "<p style=\"font:20px sans-serif\">Sent to the truck.</p>",
                   "text/html; charset=utf-8")

    def _stop(self, q):
        t = _qfloat(q, "t")
        if CTL.viewers() <= 1:
            with CTL.lock:
                CTL.hold_until = time.time() + 3.0   # in-flight polls must not restart it
                if CTL.rest_state != "ended":
                    CTL.rest_state = "idle"
            CTL.stop(t, reason="paused")
        self._json(200, CTL.status())

    def _thumb(self, q):
        try:
            key = resolve_source(q.get("src", [""])[0])
        except SourceError as e:
            return self._send(e.code, str(e))
        data = make_thumb(key) if key and not is_url(key) else None
        if not data:
            return self._send(404, "no thumbnail")
        self._send(200, data, "image/jpeg", cache="private, max-age=86400")

    # -- media
    def _seg(self, q, cid):
        idx = _qint(q, "i")
        if idx is None:
            return self._send(400, "bad index")
        run = CTL.touch(cid)
        if self._stale(q):
            return
        if run:
            run.note_client(idx, _qfloat(q, "p"))
        got = run.get_seg(idx, wait=2.0, rend=_qint(q, "q")) if run else None
        if run and run.stopped:
            return self._send(409, "stale session", headers=self._state_headers(CTL.run))
        headers = self._state_headers(run)
        if got is None:
            return self._send(404, "no such segment (yet)", headers=headers)
        data, first, n = got
        headers["X-Seg-Start"] = f"{first / run.fps:.6f}"
        headers["X-Seg-Frames"] = str(n)
        headers["X-Seg-Rend"] = str(getattr(threading.current_thread(), "bb_served", PRIMARY))
        if "av" in q and run.buffered:
            # buffered sessions: this segment's audio rides along, after the video bytes
            headers["X-Seg-Video"] = str(len(data))
            return self._send(200, data + run.av_audio(first, n), "application/octet-stream", headers)
        self._send(200, data, "video/h264", headers)

    def _audio(self, q, cid):
        run = CTL.touch(cid)
        if self._stale(q):
            return
        if run is None:
            return self._send(404, "not playing", headers=self._state_headers(None))
        delay = min(8.0, max(0.3, _qfloat(q, "d", AUDIO_DELAY)))
        if "poll" in q:
            return self._audio_poll(q, cid, run, delay)
        with run.cond:
            cursor = run.audio_start(delay)
        self.send_response(200)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Transfer-Encoding", "chunked")
        self.send_header("X-Accel-Buffering", "no")
        self.send_header("X-Audio-T", f"{cursor / BPS:.6f}")
        self.send_header("X-Session", str(run.sid))
        self._cors()
        self.end_headers()
        self.wfile.flush()
        while True:
            chunk, cursor = run.audio_read(cursor, delay, wait=1.0)
            CTL.touch(cid, autostart=False)
            if chunk is None:
                break                       # client fell too far behind: let it reconnect
            if chunk:
                self.wfile.write(b"%x\r\n" % len(chunk) + chunk + b"\r\n")
                self.wfile.flush()
            elif run.stopped or (run.aeof and cursor >= run.atotal & ~1):
                break
        self.wfile.write(b"0\r\n\r\n")      # clean end, the connection stays usable

    def _audio_poll(self, q, cid, run, delay):
        cursor = _qint(q, "from")
        with run.cond:
            if cursor is None or cursor < run.abase or cursor > run.atotal or cursor & 1:
                cursor = run.audio_start(delay)
        start = cursor
        chunk, cursor = run.audio_read(cursor, delay, wait=1.0, min_bytes=4096)
        headers = self._state_headers(run)
        if run.stopped:
            return self._send(409, "stale session", headers=self._state_headers(CTL.run))
        headers["X-Audio-T"] = f"{start / BPS:.6f}"
        headers["X-Audio-Next"] = str(cursor)
        if run.aeof and cursor >= run.atotal & ~1 and not chunk:
            headers["X-Stream-State"] = "ended" if run.finished else headers["X-Stream-State"]
        if not chunk:
            return self._send(204, headers=headers)
        self._send(200, chunk, "application/octet-stream", headers)

    def _default_clock(self, run):
        return run.elapsed() - AUDIO_DELAY - AUDIO_PREROLL

    def _frame_jpg(self, q, cid):
        run = CTL.touch(cid)
        if self._stale(q):
            return
        mj = CTL.mjpeg_for(run) if run else None
        if mj is None:
            return self._send(503, "not playing", headers=self._state_headers(run))
        t = _qfloat(q, "t")
        after = _qfloat(q, "after", -1.0)
        t0 = time.time()
        deadline = t0 + (3.0 if after < 0 else 1.0)
        while True:
            now = time.time()
            clock = (t + now - t0) if t is not None else self._default_clock(run)
            frame = mj.pick(clock)
            if frame and frame[0] > after + 1e-6:
                break
            if now >= deadline or run.stopped or mj.dead:
                frame = None
                break
            with mj.cond:
                mj.cond.wait(0.015)
        headers = self._state_headers(run)
        if frame is None:
            if after < 0:
                return self._send(503, "no frame yet", headers=headers)
            return self._send(204, headers=headers)     # nothing newer is due yet
        headers["X-Frame-T"] = f"{frame[0]:.6f}"
        self._send(200, frame[1], "image/jpeg", headers)

    def _frames(self, cid):
        run = CTL.touch(cid)
        if run is None:
            return self._send(503, "not playing")
        self.send_response(200)
        self.send_header("Content-Type", "multipart/x-mixed-replace; boundary=frame")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "close")
        self.end_headers()
        self.close_connection = True
        last = -1.0
        while not run.stopped and not run.finished:
            mj = CTL.mjpeg_for(run)
            if mj is None:
                break
            CTL.touch(cid, autostart=False)
            frame = mj.pick(self._default_clock(run))
            if frame and frame[0] > last:
                last = frame[0]
                self.wfile.write(b"--frame\r\nContent-Type: image/jpeg\r\nContent-Length: "
                                 + str(len(frame[1])).encode() + b"\r\n\r\n" + frame[1] + b"\r\n")
                self.wfile.flush()
            time.sleep(0.5 / run.fps)


class Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 64

    def handle_error(self, request, client_address):
        exc = sys.exc_info()[1]
        if isinstance(exc, (ConnectionError, socket.timeout, TimeoutError)):
            return                  # dropped connections are routine here
        super().handle_error(request, client_address)


def main():
    ap = argparse.ArgumentParser(description="BeansBuild truck stream server v3")
    ap.add_argument("source", nargs="?", default=None,
                    help="video file path or URL to start with (default: generated test pattern)")
    ap.add_argument("--port", type=int, default=8377)
    ap.add_argument("--fps", type=int, default=24,
                    help="frame rate of the test pattern, and of sources whose own rate is unknown "
                         "(default 24). Files and links play at their own rate, at most 30")
    ap.add_argument("--token", default=None,
                    help="shared access token; /login?k=TOKEN sets the cookie. Omit for no auth.")
    ap.add_argument("--token-file", default=None,
                    help="read the access token from this file instead of the command line "
                         "(keeps it out of process lists and service configs)")
    ap.add_argument("--media", default=None, metavar="DIR", help="folder of video files shown in the library")
    ap.add_argument("--cookies", default=None, metavar="FILE",
                    help="YouTube cookies file for account feeds (default: youtube-cookies.txt next to this script)")
    ap.add_argument("--cookies-browser", default=None, metavar="NAME",
                    help="read the owner's YouTube login from this browser profile instead (e.g. chrome)")
    ap.add_argument("--bind", default="127.0.0.1",
                    help="address to listen on (default 127.0.0.1, which is what Tailscale Funnel proxies to; "
                         "use 0.0.0.0 to open it to the LAN)")
    ap.add_argument("--bitrate", default="4M", help="video bitrate cap (default 4M)")
    ap.add_argument("--loop", action="store_true", help="loop file sources forever (v2 behaviour)")
    ap.add_argument("--no-buffer", action="store_true",
                    help="never run buffer-ahead sessions, even when the player asks (buf=1)")
    ap.add_argument("--allow-origin", action="append", default=[], metavar="ORIGIN",
                    help="allow a player page hosted on another origin (exact origin, repeatable)")
    ap.add_argument("--twitch-check", action="store_true",
                    help="try the Twitch lists once, print what came back, and exit")
    args = ap.parse_args()
    if args.twitch_check:
        twitch_selfcheck()
        return
    if shutil.which("ffmpeg") is None:
        sys.exit("ffmpeg not found on PATH")
    if not 1 <= args.fps <= 60:
        sys.exit("--fps must be between 1 and 60")
    CFG.fps = args.fps
    CFG.bitrate = args.bitrate
    CFG.loop = args.loop
    CFG.buffer = not args.no_buffer
    CFG.origins = tuple(o.rstrip("/") for o in args.allow_origin)
    token = args.token
    if token is None and args.token_file:
        try:
            with open(args.token_file) as f:
                token = f.read().strip()
        except OSError as e:
            sys.exit(f"cannot read --token-file: {e}")
    if token is not None:
        if not token:
            sys.exit("the access token must not be empty")
        CFG.token = token
        CFG.cookie = hmac.new(token.encode(), b"bb_auth cookie v3", hashlib.sha256).hexdigest()
    if args.media:
        CFG.media = os.path.realpath(args.media)
        if not os.path.isdir(CFG.media):
            sys.exit(f"--media: not a folder: {args.media}")
    if args.source:
        if is_url(args.source):
            CFG.default_source = args.source
        else:
            CFG.default_source = os.path.realpath(args.source)
            if not os.path.isfile(CFG.default_source):
                sys.exit(f"source not found: {args.source}")
    # Static ffmpeg builds ship no CA store, so every HTTPS input dies with
    # "certificate verify failed". Point OpenSSL at the system bundle; all
    # ffmpeg/yt-dlp subprocesses inherit this environment.
    if not os.environ.get("SSL_CERT_FILE"):
        for ca in ("/etc/ssl/cert.pem", "/etc/pki/tls/certs/ca-bundle.crt",
                   "/etc/ssl/certs/ca-certificates.crt"):
            if os.path.isfile(ca):
                os.environ["SSL_CERT_FILE"] = ca
                break
    CFG.encoder = detect_encoder()
    CFG.ytdlp = find_tool("yt-dlp", "yt-dlp_macos")
    cookies = args.cookies or os.path.join(HERE, "youtube-cookies.txt")
    if cookies and os.path.isfile(cookies) and os.path.getsize(cookies) > 0:
        CFG.cookies = cookies
    CFG.browser_cookies = args.cookies_browser or None
    try:
        h = subprocess.run(["ffmpeg", "-hide_banner", "-h", "demuxer=hls"], stdout=subprocess.PIPE,
                           stderr=subprocess.DEVNULL, timeout=15).stdout
        CFG.hls_picky = b"extension_picky" in h
    except (OSError, subprocess.TimeoutExpired):
        pass
    CTL.source = CFG.default_source
    if CTL.source is not None:
        saved = POS.get(CTL.source).get("position", 0.0)
        CTL.offset = max(0.0, saved - RESUME_REWIND)
    threading.Thread(target=CTL.housekeeping, daemon=True).start()
    atexit.register(CTL.shutdown)
    signal.signal(signal.SIGTERM, lambda *a: sys.exit(0))
    try:
        server = Server((args.bind, args.port), Handler)
    except OSError:
        sys.exit(f"port {args.port} is already in use: the stream server is probably already running")
    log(f"stream server v3 on {args.bind}:{args.port}  source: {public_src(CTL.source)}  "
        f"encoder: {CFG.encoder}  auth: {'token' if CFG.token else 'none'}  "
        f"media: {CFG.media or '-'}  (decoding starts on first viewer)")
    if CFG.ytdlp:
        try:
            ver = subprocess.run([CFG.ytdlp, "--ignore-config", "--version"], stdout=subprocess.PIPE,
                                 stderr=subprocess.DEVNULL, timeout=30).stdout.decode().strip()
        except (OSError, subprocess.TimeoutExpired):
            ver = "version unknown"
        log(f"yt-dlp: found at {CFG.ytdlp} ({ver}); page links (YouTube, Twitch, Vimeo ...) are enabled")
    else:
        log("yt-dlp: NOT found on PATH or next to this script; page links are disabled "
            "(library titles and direct video URLs still work)")
    if CFG.cookies:
        log("account feeds: ON (owner's YouTube cookies file found); "
            "home, subscriptions, history, watch later and liked are enabled")
    elif CFG.browser_cookies:
        log(f"account feeds: ON (reading the owner's YouTube login from the {CFG.browser_cookies} profile); "
            "home, subscriptions, history, watch later and liked are enabled")
    else:
        log("account feeds: off (no cookies file or browser login configured); "
            "search and public videos only")
    _me = twitch_me()
    log("twitch: " + ("official API (twitch-app.json found); " + ("logged in as " + _me["user"]["login"] if _me["logged_in"]
                                                                   else "owner not logged in yet")
                      if _me["configured"] else "public web data (no twitch-app.json; Log in with Twitch is off)"))
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
