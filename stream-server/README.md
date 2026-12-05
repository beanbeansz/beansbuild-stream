# BeansBuild stream server (v3)

A Python server on the Mac mini decodes video with ffmpeg. A page in the
Cybertruck browser draws the frames on a canvas (H.264 through WebCodecs,
JPEG polling as fallback) and plays the sound from a separate raw-PCM path.
One bookmarked address, a tile-grid home, tap a title, full-screen player
with pause, seek and resume. No installs, no accounts: one shared token.

## Design (2026-12-03, Aaron's)

The server decodes the video (ffmpeg), the truck page draws the picture on a
canvas, audio travels on a completely separate path.

## Research findings

- TeslaPlay's own llms.txt says video uses WebCodecs and canvas rendering
  instead of a hidden video element; streams are relayed through their servers.
- The Tesla browser does NOT support multipart/x-mixed-replace and WebSocket
  is unreliable on older firmware, so plain HTTP polling of segments/frames
  is the proven pattern.
- The Tesla browser refuses private LAN IPs (192.168.x); mirroring apps use
  virtual IPs in 100.64.0.0/10 (Tailscale's range).
- DRM phone apps mirror black; not applicable since the server decodes
  files/streams itself.
- WebCodecs only exists in a secure context, so the truck must reach the
  server over HTTPS. Tailscale Funnel provides that; the token protects it.

## Run it

On the Mac (ffmpeg on PATH, Python 3 standard library only):

    cd ~/beansbuild-stream/stream-server
    PATH="$PWD:$PATH" nohup python3 stream_server.py \
        --media ~/Movies --token "$(cat ~/.beans_token)" > server.log 2>&1 &

Expose it over HTTPS (Funnel proxies to 127.0.0.1, where the server listens):

    tailscale funnel --bg 8377

In the truck, open this once and bookmark it:

    https://<mac-name>.<tailnet>.ts.net/login?k=<token>

It sets a long-lived cookie and lands on the library. `/player` is the same
page without the login step. `/launcher/` serves the launcher from this
server too, so its Mac Stream tile works from the same address.

Make a token with `openssl rand -hex 16`. It is the only thing between the
public internet and the server, so keep it long.

### Options

| Option | Meaning |
| --- | --- |
| `SOURCE` | file path or http(s) URL to start with; omitted = built-in test pattern (counter picture, tone that beeps once a second) |
| `--port 8377` | listen port |
| `--fps 24` | output frame rate |
| `--token T` | shared access token. Without it there is no auth at all |
| `--media DIR` | folder of video files shown as tiles (sub-folders included) |
| `--bind 127.0.0.1` | listen address. `0.0.0.0` opens it to the LAN |
| `--bitrate 4M` | video bitrate cap |
| `--loop` | loop file sources forever (v2 behaviour) |
| `--allow-origin ORIGIN` | let a player page hosted on another origin call this server |

On the Mac itself: http://127.0.0.1:8377/player

## How v3 works

**One ffmpeg per session.** The source is decoded once and written to two
outputs: 1-second H.264 Annex B segments (`h264_videotoolbox` when the build
has it, `libx264` otherwise, and automatically if videotoolbox fails to
start; access unit delimiters from the `h264_metadata` filter; 1 s GOP;
SPS/PPS in every segment) and `s16le` 22050 Hz mono PCM
(`aresample=async=1:first_pts=0`). Both start at media time 0, so a PCM byte
offset and a video frame number are on the same clock.

**Sessions.** Every (re)start increments the session id. Segment indexes
restart at 0 with each session, so clients send `s=<session>` and get `409`
when it is stale. `/seg` answers carry `X-Session`, `X-Seg-Latest`,
`X-Seg-Start` (media time of the first frame) and `X-Stream-State`.
`/seg?i=N` for the segment being written waits up to 2 s for it instead of
answering 404.

**Audio is held back.** A video segment can only be served once it is
complete, so its first frame is over a second old by then. The server
releases audio 1.5 s behind the encoder (`d=` on `/audio` changes it, the
player raises it by itself on slow links) so sound never runs ahead of the
picture. `/audio` streams chunked PCM; `/audio?poll=1&from=<byte>` is the
same data as ordinary request/response for browsers or proxies that do not
stream.

**Player clock.** The player schedules PCM on an AudioContext and records
anchor pairs (audio hardware time, media time). The picture follows that
clock: decoded frames wait in a timestamp-ordered queue and each animation
frame draws the newest one that is due. Audio lead is capped at 0.8 s; an
underrun re-anchors 0.25 s ahead. If audio never starts, a `performance.now`
clock takes over.

**JPEG fallback.** A small second ffmpeg re-encodes the session's own H.264
segments to JPEG, only while `/frame.jpg` is being requested (15 s idle
stop). `/frame.jpg?t=<clock>&after=<last>` returns the frame for the
player's clock and holds the reply until a new one is due.

**Idle.** Decoding runs only while a viewer is polling and stops 15 s after
the last request. A returning viewer resumes where it stopped.

**Position.** Position = start offset + elapsed media time. It is written
to `positions.json` next to the script every 5 s, on pause and on stop.
`/play` without `t` resumes 2 s before the saved position. Reaching the end
resets it to 0.

## Endpoints

All need the cookie (or `?k=<token>`) when `--token` is set; otherwise `401`.

| Endpoint | Purpose |
| --- | --- |
| `/login?k=T` | set the HttpOnly cookie, redirect to `/player`. Browsers without it get a small token form |
| `/player` | library + player page |
| `/status.json` | `session`, `state` (`idle` `starting` `playing` `ended` `error`), `decoding`, `viewers`, `source`, `title`, `position`, `offset`, `duration`, `seekable`, `seg_latest`, `fps`, `encoder`, `has_audio`, `mjpeg`, `error` |
| `/play?src=S&t=SEC` | restart the session at source S and position SEC (input-side `-ss`). `src`: a title path relative to `--media`, an http(s) URL, or `test`. No `src` = current source; no `t` = saved position |
| `/stop?t=SEC` | pause: stop decoding now, remember SEC |
| `/api/library` | `{media, items: [{name, src, folder, size, mtime, position, duration, updated}], now}` |
| `/thumb?src=S` | JPEG poster for a title (cached in `.thumbs/`) |
| `/seg?i=N&s=SESSION` | H.264 segment N |
| `/audio?s=SESSION&d=DELAY` | PCM stream; add `poll=1&from=BYTE` for polling |
| `/frame.jpg?t=&after=` | JPEG frame (starts the JPEG pipeline) |
| `/frames` | multipart JPEG stream, desktop browsers only |
| `/` | plain-text status (browsers are redirected to `/player`) |

`/play` only accepts files inside `--media` (or the CLI SOURCE) and http(s)
URLs. With a URL, ffmpeg on the Mac fetches whatever address the token
holder supplies, including addresses on the Mac's own network.

## Player page

- `?server=https://host` points the page at a server on another origin;
  that needs `--allow-origin <page origin>` on the server and `&k=<token>` in
  the page address, because the cookie is not sent across sites.
- `?mode=jpeg` forces the JPEG fallback.
- `?av=<ms>` shifts the picture against the sound (positive = picture later)
  and is remembered on that device. Use it if the truck's audio path adds a
  delay the browser does not report.
- The small grey line at the top of the player shows mode, drawn fps, queue
  sizes, frame lag and audio lead.

## Measured

- v2: H.264 segments ~4 Mbps on the worst-case test pattern vs ~11 Mbps
  MJPEG at 720p.
- v3 on Linux with libx264 and desktop Chromium: 24 fps drawn, frames within
  ~15 ms of the audio clock, audio lead ~0.3 s, picture and sound about 2 s
  behind the encoder, about 3 s from tap to picture after a seek.

## Known limits

- Not yet run on the Mac: the `h264_videotoolbox` branch (falls back to
  libx264 if it fails) and Tailscale Funnel in front of the chunked `/audio`
  stream (the player switches to polling if no audio bytes arrive).
- WebCodecs and AudioContext behaviour in the actual truck browser are
  unverified. JPEG frames and the `performance.now` clock cover failure.
- Seeking restarts ffmpeg, so every pause/seek costs about 3 s.
- One shared session: a second viewer sees the same title, and their seek
  moves everybody.
- 720p, mono 22 kHz audio, first audio track only, no subtitles, HDR
  sources are not tone-mapped, audio-only files are refused.
