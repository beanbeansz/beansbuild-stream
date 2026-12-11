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

On the Mac (ffmpeg on PATH, Python 3 standard library only; yt-dlp on PATH
or next to the script if you want page links and YouTube browsing):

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
| `--fps 24` | frame rate of the test pattern, and of sources whose own rate cannot be read. Files and links play at their own rate, at most 30 |
| `--token T` | shared access token. Without it there is no auth at all |
| `--media DIR` | folder of video files shown as tiles (sub-folders included) |
| `--bind 127.0.0.1` | listen address. `0.0.0.0` opens it to the LAN |
| `--bitrate 4M` | video bitrate cap |
| `--loop` | loop file sources forever (v2 behaviour) |
| `--no-buffer` | never run buffer-ahead sessions, even when the player asks |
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

**Frame rate.** A session plays at the source's own frame rate, rounded to
a whole number and capped at 30; faster sources are halved (60 becomes 30,
50 becomes 25) so the remaining frames are evenly spaced. The rate is fixed
when the session starts and reported as `fps` in `/status.json`; segment
start times, the JPEG fallback and the position all divide frame counts by
it. With videotoolbox, files and VOD links are encoded with `-realtime 0`
(quality first), live sources with `-realtime 1`.

**Buffer-ahead (files and VOD links).** When the player asks for it
(`/play?...&buf=1`) and the source has a known length, the session is
*buffered*: ffmpeg runs without `-re`, as fast as it can encode, and is
paused (SIGSTOP) once it is 10 segments past the newest segment a client has
fetched and continued (SIGCONT) when that lead drops to 7. `/seg?i=N&av=1`
then answers with the segment's video followed by the PCM for exactly the
same media time (`X-Seg-Video` is the length of the video part), so there is
no separate audio stream and no audio delay on this path. The player keeps
20 s fetched ahead of its clock, schedules audio 2 s ahead, and starts or
restarts once 1.5 s is in hand: a network stall drains the buffer instead of
freezing the picture, and nothing is skipped afterwards. The viewer's
position comes from the player (`p=` on `/seg`, and `/status.json?alive=1`
every 3 s, which also keeps the session alive while the buffer is full). A
title counts as finished when the viewer, not the encoder, reaches the end.
Live streams, the test pattern, `--loop`, the JPEG fallback and any player
that does not send `buf=1` keep the real-time path below. `--no-buffer`
turns the feature off; `?buf=0` on the player page does the same for one
device.

**Renditions (seamless quality changes).** When the player asks for them
(`/play?...&rends=480,720,1080`), the one ffmpeg splits the picture after
the frame-rate filter and encodes each height as its own segment output,
all with the same GOP and forced keyframes, so segment N of every rendition
holds the same frames. 720 is always there and is the reference (its files
are the usual `seg%06d.264`); 1080 is only encoded when the source is about
that tall. Bitrates are 0.4x / 1x / 2x of `--bitrate`. `/seg?i=N&q=H`
returns that rendition (`X-Seg-Rend` says which one was served; a rendition
that is missing falls back to 720). The player changes quality by fetching
the next segments with another `q`: no new session, no pause. Its decoder is
flushed and given the new parameters when it reaches the first picture of
the new rendition. In a buffered session the pictures already fetched more
than two segments ahead are dropped and fetched again, video only, so the
change shows after about 2 s instead of after the whole buffer. Encoding
several renditions costs that much more CPU; a player that does not send
`rends` gets the single 720 output as before, and `?rends=0` on the player
page turns it off for one device.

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
resets it to 0. "The end" means ffmpeg exited cleanly within the last 5 s
or 2 % of the known length; a source that stops earlier (a dropped network
stream also exits cleanly) is restarted where it stopped, or reported as an
error, and keeps its resume point.

## Page links (yt-dlp)

The library view has a "Paste a link" box. Paste a page address from
YouTube, Twitch, Vimeo or any other site yt-dlp supports (or call
`/play?src=<page-url>`) and the server resolves it to a media stream and
plays it through the same pipeline. A scheme is optional (`youtu.be/xyz`
works).

- **Install.** yt-dlp is an external binary like ffmpeg. Put `yt-dlp` (or
  the macOS standalone `yt-dlp_macos`) next to `stream_server.py` or on
  PATH. The startup log says whether it was found and which version. Sites
  change often, so keep it current (`yt-dlp -U`).
- **Without it** page links answer `503` "Link support is unavailable" and
  the library shows a note; library titles and direct video URLs are
  unaffected.
- **What gets picked.** One combined file of 480-720p when the site has one
  (Twitch, Vimeo); otherwise separate video (up to 720p) and audio, both
  opened as inputs of the one session ffmpeg (YouTube, whose only combined
  file is 360p); otherwise whatever single file exists.
- **Title, duration, live.** Taken from yt-dlp's metadata. `/play` waits for
  the resolution (a few seconds the first time) so its answer already has
  the real title, or a plain error.
- **Cache.** A resolution is kept per page URL for as long as the server
  runs (refreshed after 3 hours), so pause and seek, which send the original
  page URL again, restart instantly. If ffmpeg cannot open a cached media
  URL the server resolves once more and retries.
- **Live streams** (Twitch live, YouTube live): no duration, not seekable,
  position counts from when you joined, the player hides the scrub bar and
  the seek buttons and shows LIVE.
- **Recent links** appear as tiles under the box, with their resume point.
- **Copy-protected services.** Netflix, Disney+, Hulu, Max, Prime Video,
  Apple TV+, YouTube TV, Paramount+, Peacock, discovery+, Crunchyroll, ESPN,
  STARZ, Showtime, Spotify and Apple Music are recognised by domain and
  refused before yt-dlp runs: `/play` answers `422` with
  `{"error": "... its copy protection (DRM) prevents restreaming ...",
  "code": "drm", "service": "Netflix", "open_url": "https://www.netflix.com"}`.
  The player shows that text and a button that opens the service's own
  player. The server never attempts to get around DRM, never reads browser
  cookies and never uses account credentials: yt-dlp is always run with
  `--ignore-config`.
- **Other errors** from `/play` carry a `code`: `no_ytdlp`, `unsupported`
  (no video found at the link), `resolve_failed` (yt-dlp's own message is
  included).

Limits: anything that needs a login, a purchase or an age check will not
resolve. YouTube and others sometimes block or throttle server-side
requests; an outdated yt-dlp is the usual cause of sudden failures. Seeking
in a link is done by ffmpeg over HTTP and can take a few seconds longer than
in a local file. Playlists play their first entry only.

## YouTube browsing

The library has a **YouTube** button. It opens a search view: one large
field and a grid of result tiles (thumbnail, title, channel, duration, a
LIVE badge on live streams). Tap a tile and it plays through the same
pipeline as a pasted link, decoded on the Mac and drawn on the canvas, with
the same controls, resume point and live handling. The player's back button
reads "Results" and returns to the same results, query and scroll position.
`/player#youtube` opens the view directly.

- **How it searches.** `/api/ytsearch?q=<query>` runs yt-dlp in
  flat-playlist mode over YouTube search and returns up to 20 results.
  Videos only: channels, playlists and not-yet-started premieres are
  dropped. A search takes a few seconds; the same query is answered from
  memory for 5 minutes.
- **Public content only.** There is no Google sign-in and no account
  feature: no subscriptions, history, recommendations or private videos.
  yt-dlp runs with `--ignore-config`, without cookies or credentials.
  Videos that need a login, a purchase or an age check appear in results
  but will not play (the player shows yt-dlp's reason).
- **Same DRM limits as page links.** Rented or purchased movies and YouTube
  TV are copy-protected and are not played; nothing here tries to get
  around that.
- **Thumbnails** are loaded by the truck's browser straight from
  `i.ytimg.com` (no referrer is sent); everything else goes through the
  Mac.
- **Without yt-dlp** the search answers `503` with the same "Link support
  is unavailable" error as page links, shown in the view.
- **Errors** carry a `code`: `no_ytdlp`, `bad_query` (empty), or
  `search_failed` (yt-dlp's message included, for example when YouTube
  rate-limits the Mac).


## Twitch

The home screen has a **Twitch** section (the **Twitch** button at the top
jumps to it; `/player#twitch` does the same). yt-dlp has no Twitch search,
so a channel is opened by its name: type it (or paste the channel's
address) and tap **Go**. The channel's view shows a tile with a LIVE badge
first when the channel is live, then its past broadcasts (thumbnail, title,
duration, resume point). A tile plays through the same pipeline as a pasted
link: the live stream in real time without seeking, a past broadcast with
the buffer and the scrub bar.

- **Your channels.** Every channel opened successfully is kept as a chip
  under the field, newest first, in this browser's storage. Tap a chip to
  reopen the channel, tap its × to remove it. The list starts empty.
- **How it lists.** `/api/twitch?c=<name>` (the player sends
  `channel=<name>`, because it already uses `c` for its viewer id) makes two yt-dlp calls at once:
  flat-playlist mode over the channel's past broadcasts
  (`twitch.tv/<name>/videos?filter=archives`) and a metadata call on the
  channel page, which succeeds only while the channel is live. The answer
  is kept in memory for 5 minutes per channel, so a channel that goes live
  can take up to 5 minutes to show the LIVE tile. If one of the two calls
  fails, the other half is still shown and nothing is cached.
- **Unknown channel.** A name Twitch does not know, or one that cannot be a
  Twitch name, gets a `404` with a plain message, shown under the field.
- **Public content only**, as with YouTube: no Twitch sign-in, no cookies.
  Subscriber-only broadcasts are listed but will not play, and live streams
  carry whatever ads Twitch inserts for signed-out viewers.

## Endpoints

All need the cookie (or `?k=<token>`) when `--token` is set; otherwise `401`.
After 30 failed attempts in a minute every request gets `429` until the
minute has passed, valid cookies included: nothing is compared while
throttled.

`/play` and `/stop` change what is playing, so they also need the header
`X-BB-Req: 1` (the player sends it) or the token in the URL; without either
they answer `403`. A link on another site can make a logged-in browser open
an address, but it cannot add that header.

| Endpoint | Purpose |
| --- | --- |
| `/login?k=T` | set the HttpOnly cookie, redirect to `/player`. Browsers without it get a small token form |
| `/player` | library + player page |
| `/status.json` | `session`, `state` (`idle` `starting` `playing` `ended` `error`), `decoding`, `viewers`, `source`, `title`, `position`, `offset`, `duration`, `seekable`, `live`, `seg_latest`, `fps`, `encoder`, `has_audio`, `mjpeg`, `error` |
| `/play?src=S&t=SEC` | optional `&buf=1` (buffer-ahead) and `&rends=480,720,1080` (renditions). Restart the session at source S and position SEC (input-side `-ss`). `src`: a title path relative to `--media`, a direct media URL, a page link (see Page links), or `test`. No `src` = current source; no `t` = saved position |
| `/stop?t=SEC` | pause: stop decoding now, remember SEC |
| `/api/library` | `{media, items: [{name, src, folder, size, mtime, position, duration, updated}], links: [{name, src, host, position, duration, live, updated, thumb}], link_support, now}` |
| `/api/ytsearch?q=Q` | `{query, results: [{id, url, title, channel, duration, live, thumbnail, position}], cached}`. `duration` is `null` for live results; `position` is the saved resume point |
| `/api/twitch?c=NAME` | `{channel, name, url, live, stream: {url, title, viewers, thumbnail} or null, videos: [{id, url, title, duration, thumbnail, position}], live_checked, videos_checked, cached}`. Up to 30 past broadcasts, newest first. Unknown channel: `404 {error, code: "no_channel"}` |
| `/thumb?src=S` | JPEG poster for a title (cached in `.thumbs/`) |
| `/seg?i=N&s=SESSION` | H.264 segment N. `&q=H` picks a rendition. In a buffered session `&av=1` appends that segment's PCM and `&p=SEC` reports the viewer's time |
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

## Library tools

Above the library grid: a **filter** box (matches title and folder), a
**sort** toggle (Name, or Recently played: played titles newest first, then
the rest by file date) and an **Autoplay next** toggle (off by default).
In Name order titles are grouped under a header per folder and sorted
naturally ("Episode 2" before "Episode 10"); Recently played is one flat
list. With Autoplay next on, a library title that finishes shows "Finished.
Next: ..." for 6 s (Play now / Cancel) and then starts the next title in the
order currently on screen, from its beginning. Sort and autoplay are
remembered on the device. Recent links show the poster yt-dlp reports for
the page; library titles keep the `/thumb` frame poster.

## Known limits

- Page links were tested with the real yt-dlp only against a local test
  page, and with a stand-in emitting YouTube-style (separate video + audio)
  and Twitch-style (live) metadata. Real YouTube, Twitch and Vimeo were not
  reachable from the development sandbox and are unverified.
- YouTube search was tested only with a stand-in yt-dlp that emits
  flat-playlist search output (videos, a live result, a channel, a playlist,
  an upcoming premiere, a duplicate). The real search could not be reached
  from the development sandbox, so the exact fields real results carry
  (`live_status`, `channel`, `duration`) are unverified against YouTube.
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
