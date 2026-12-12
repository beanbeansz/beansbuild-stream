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
server too, so its Aaron's Cybertruck Stream banner works from the same address.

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
- **Copy-protected services.** Netflix, Disney+, Hulu, HBO Max, Prime Video,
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

### When a session does not start (watchdog, ffmpeg's output in the log)

ffmpeg's stderr (warnings and errors) is kept for each session, with yt-dlp's when it feeds the stream.

- **Start watchdog.** If no first segment exists 20 s after ffmpeg started, ffmpeg is ended, `/status.json` goes to `"state": "error"` with `"error": "The stream did not start: no video arrived within 20 seconds (...)"`, and the player shows that text instead of buffering forever.
- **Two ways into a live page link.** A live HLS link can be read by ffmpeg's own HLS reader (`"ingest": "direct"` in `/status.json`) or by yt-dlp's downloader piped into ffmpeg (`yt-dlp -o - ... | ffmpeg -i pipe:0`, `"ingest": "yt-dlp"`). Whichever goes first, the other is tried in the same session when no video comes out, with the full 20 s.
  - **Twitch live starts with yt-dlp.** Verified on the Mac on 2026-12-12: Twitch's live CDN closes every segment read ffmpeg makes on its own (`Will reconnect at N in 0 second(s), error=End of file`, forever), while yt-dlp's downloader plays cleanly. yt-dlp gets 15 s as the first try, then direct is tried.
  - **Other live sites start with direct**, which gets 10 s, then yt-dlp is tried.
  - The way that delivered video for a stream is remembered, so restarts of that stream go straight to it until the server restarts.
- **Stall watchdog (live only).** No new segment for 30 s mid-stream ends ffmpeg; the usual restart-where-it-was logic then applies, and after repeated failures the session ends in an error.
- **Live network reads** that hang for 15 s are an error (`-rw_timeout`) instead of a silent wait.

What `server.log` shows:

| Line | Meaning |
| --- | --- |
| `session N: first segment 1.2s after ffmpeg started (h264_videotoolbox, input direct)` | healthy start; anything ffmpeg said so far follows after `ffmpeg said:` |
| `session N: *** no segment yet, 5s after ffmpeg started ... ***` | early note, followed by ffmpeg's last lines (each starts with `    | `) |
| `session N: *** START WATCHDOG: no first segment after 15s (..., input yt-dlp); ending ffmpeg ***` | first try gave nothing; the last lines of ffmpeg and yt-dlp follow |
| `session N: retrying with ffmpeg reading the stream itself (input direct)` / `retrying with yt-dlp's downloader feeding ffmpeg` | the second way in |
| `session N: *** ffmpeg (...) failed with code C ***` | ffmpeg exited before any video; its last lines follow |
| `session N: *** STALL WATCHDOG ... ***` / `*** ffmpeg exited with code C mid-stream ***` | died or stalled while playing |

## Browsing (Home, YouTube, Twitch, search)

The player page browses like a website. A bar stays at the top with Back,
the title (tap it for Home), one search field and the tabs **Home**,
**YouTube**, **Twitch** and **Library**. Every page opened goes on a stack:
Back (the button, or the browser's own Back) returns to the page before
it exactly as it was left, at the same scroll position, and the line under
the bar (`Home › Twitch › Category › Channel`) jumps to any earlier page.
Leaving the player returns to the page the video was picked from.

- **Home** is never blank. In order, when they have content: Now playing,
  Picked for you (first, see below), Continue watching, Live from channels you follow (Twitch login), the
  YouTube account Home feed (with cookies), Live on Twitch, the public
  shelves Trending, Music, Gaming and News, the Library and saved links.
  If the account feed is off, empty or failing, the public shelves carry
  the page; if nothing at all loads, a "Ready to play" block with the test
  pattern and a Try again button is shown.
- **Search** covers both sites: YouTube channels, Twitch channels, Live on
  Twitch and YouTube videos. A pasted `http(s)` link plays directly.
- **Channel pages**: a YouTube channel has Videos and Live tabs; a Twitch
  channel has Live and Videos (past broadcasts). Channel names and avatars
  on every tile open them.
- **Twitch** shows the top categories and the top live streams; a
  category opens its live streams. No Twitch account is needed for this.

### Picked for you

The first shelf on Home, from `/api/picks`: up to 24 videos, built in this
order and without repeats:

1. `"videos"` in `picks.json` next to `stream_server.py`: the owner's
   recommendations as captured by a refresh job outside this server, in
   file order;
2. his YouTube Home feed, read live (needs the cookies file), in
   YouTube's own order;
3. the newest from his subscriptions (8 places are kept for them when the
   Home feed alone could fill what is left);
4. `"searches"` and `"channels"` in `picks.json`, only for the places still
   open: each takes turns, dated videos newest first.

```json
{"videos": [{"id": "dQw4w9WgXcQ", "title": "…", "channel": "…", "thumb": "https://…"}],
 "searches": ["Cybertruck", "Marvel Rivals"],
 "channels": ["@handle", "UC…"]}
```

A video entry needs a valid 11-character `id`; `title`, `channel` and
`thumb` (an `https` picture address, else YouTube's own picture is used)
are shown as given, and `channel_id` and `duration` (seconds) are used
when present. Entries that are unusable or repeated are skipped.

A source is only asked while places are open: 24 listed videos mean no
feed or search call at all. When the cookies are missing, stale or the
feeds come back empty, the rest of the shelf comes from the searches and
channels. A source that fails is skipped. With no cookies and no
`picks.json` (or an unreadable one) the answer is an empty list and the
player hides the shelf.

`picks.json` is read again whenever it changes (no restart), and a change
is served on the next request. The refresh job should write a temporary
file and rename it over `picks.json`, so the server never reads half a
file. Otherwise the merged shelf is kept 10 minutes, and an older shelf is
shown while a new one is built. Home shows the first 12; the shelf title
opens all 24.

### Twitch data and login

Two sources, chosen automatically each time:

1. No setup: Twitch's public web data (the same the twitch.tv site uses).
2. With a file `twitch-app.json` next to `stream_server.py`: the official
   Twitch API, and the **Log in with Twitch** button appears. The file is
   read on each use, so no restart is needed when it is created.

```json
{"client_id": "…", "client_secret": "…",
 "redirect_uri": "https://beanss-mac-mini.tailaa0dc8.ts.net/twitch/callback"}
```

Create the app at dev.twitch.tv/console (the account needs two-factor
authentication): Register Your Application, OAuth Redirect URL exactly the
`redirect_uri` above, Category "Website Integration", Client Type
"Confidential". `chmod 600 twitch-app.json`. It is in `.gitignore`.

Login is the standard redirect: `/twitch/login` sends the browser to
Twitch (scope `user:read:follows` only), Twitch returns to
`/twitch/callback`, the server swaps the code for a token and saves it in
`twitch-token.json` (mode 600) next to the script. The token never reaches
the page. It is refreshed when needed; Log out revokes and deletes it.
`/twitch/callback` is the one address that answers without the `--token`
cookie; it only accepts a one-time state the server issued minutes earlier.

On the public web data the top-streams list is asked for sorted by
viewers; if Twitch gives nothing for that, it is built from the live
streams of the top 8 categories, merged and sorted by viewers (the log
says which was used).

Lists are cached (live and categories 3 minutes, followed 90 seconds), so
the page can be refreshed freely without many requests to Twitch.

`python3 stream_server.py --twitch-check` prints which source is in use
and tries live, categories, search (and followed, when logged in), then
exits. Run it once after installing to confirm Twitch answers.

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

## Endpoints

All need the cookie (or `?k=<token>`) when `--token` is set; otherwise `401`.

| Endpoint | Purpose |
| --- | --- |
| `/login?k=T` | set the HttpOnly cookie, redirect to `/player`. Browsers without it get a small token form |
| `/player` | library + player page |
| `/status.json` | `session`, `state` (`idle` `starting` `playing` `ended` `error`), `decoding`, `viewers`, `source`, `title`, `position`, `offset`, `duration`, `seekable`, `live`, `seg_latest`, `fps`, `encoder`, `has_audio`, `mjpeg`, `error` |
| `/play?src=S&t=SEC` | restart the session at source S and position SEC (input-side `-ss`). `src`: a title path relative to `--media`, a direct media URL, a page link (see Page links), or `test`. No `src` = current source; no `t` = saved position |
| `/stop?t=SEC` | pause: stop decoding now, remember SEC |
| `/api/library` | `{media, items: [{name, src, folder, size, mtime, position, duration, updated}], links: [{name, src, host, position, duration, live, updated}], link_support, now}` |
| `/api/ytsearch?q=Q` | `{query, results: [{id, url, title, channel, duration, live, thumbnail, position}], cached}`. `duration` is `null` for live results; `position` is the saved resume point |
| `/api/ytchannel?channel=C&tab=videos\|streams` | a YouTube channel's uploads or live streams. `C` is `@handle` or a `UC…` id (`c=` still works for other callers; the player's own `c` is its viewer id) |
| `/api/picks` | the Picked for you shelf: `{configured, results: [video…], listed, account, sources, failed, cached}`; `listed` is how many came from `videos` in `picks.json`, `account` how many from the live account feeds. Always `200` |
| `/api/twitch/live` `?game=ID` | top live streams, or those of one category: `{source, streams: [{login, name, title, game, game_id, viewers, thumbnail, avatar, url}], game}` |
| `/api/twitch/games` | top categories `{source, games: [{id, name, box}]}` |
| `/api/twitch/search?q=Q` | Twitch channels, live ones with their stream |
| `/api/twitch/followed` | live channels the logged-in account follows; `401` with code `twitch_app` or `twitch_login` otherwise |
| `/api/twitch/me` | `{configured, logged_in, source, user, redirect_uri}`, never a secret |
| `/api/twitch/logout` | forget and revoke the Twitch login (needs the `X-BB-Req: 1` header) |
| `/twitch/login`, `/twitch/callback` | the Twitch login redirect, see Twitch data and login |
| `/api/services` | the Services row: `{services: [{name, url}]}`, each the service's own website. Nothing from these is ever fetched, proxied or played by this server |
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
- The ⓘ button at the top of the player shows the technical line: mode,
  drawn fps, queue sizes, frame lag, buffer, audio lead and measured link
  speed. It is off until tapped and the choice is remembered.

### Controls

Every button is an icon button of at least 64 px, sized for a car screen. The
controls fade while a title plays; a tap on the picture brings them back.

| Control | What it does |
| --- | --- |
| Back (top left) | leaves the player for the page it was opened from, at the same scroll position |
| Home (top right) | leaves the player for Home |
| Play / pause, −30 s, +30 s (centre) | transport. The skip buttons and Start over are greyed out on live streams |
| Seek bar | played part in the accent colour, buffered part lighter behind it; drag or tap to seek, with the target time shown above the finger |
| Time | elapsed on the left; on the right the time left (`-12:34`), or the total length after a tap. Live streams show LIVE |
| Speaker + volume bar | mute and level. Applied in the page (the truck's own volume is untouched) and remembered. Keys: ↑ ↓ M |
| Start over | back to 0:00 |
| Quality | shows the rung being played (`Auto 720p`, or `1080p` when pinned). Opens a menu with Auto and each rung the title has |

Loading shelves show skeleton cards. A failed start or a dropped stream shows a
message over the picture with an icon, **Try again** and **Back**.

### Quality and Auto

Where the server encodes renditions side by side, changing rung only changes
which rendition the next segments come from: no restart, no gap in the picture,
and the sound is never touched. Auto works from three signals:

- **Measured speed** of segment downloads. The clock starts when the response
  headers arrive, not when the request is sent, because `/seg` may wait on the
  server for a segment that does not exist yet (long-poll) and that wait says
  nothing about the link. A download too quick to time counts only as a lower
  bound and never lowers the estimate. A download that drags is reported
  while it drags. The estimate believes bad news quickly and good news slowly.
- **Stalls and skips**: a buffered title running dry, or a live stream that
  had to skip ahead, steps down at once whatever the measurement says.
- **The buffer**: a buffered title with more than 12 s in hand is left alone.

Auto steps down as soon as the link cannot carry the current rung, and steps
up only after ten seconds of clear room for the next rung, at least 15 s after
the last change and a minute after the last trouble. The first rung of a
session is chosen from the speed the previous session measured.

Sound comes first: audio is the master clock, the picture follows it, and the
player holds up to 2.5 s of audio scheduled ahead. After a stall the buffered
path waits for a growing reserve (1.5, then 3, then 6 s) before it resumes, so
a weak link produces one longer pause rather than a stutter. Sessions fade in
and out over 60 ms instead of cutting.

### Services row

Home has a Services row: Netflix, Disney+, HBO Max, Hulu, Prime Video, Apple TV+,
Peacock, Paramount+. These are DRM services. A tile shows a short hand-off
screen and then opens the service's own website in the same tab; the browser's
Back returns to Home. The server never fetches, proxies or restreams them.
Whether a given service plays in the truck's browser is up to that service.
If the server is older and has no `/api/services`, or the list comes back empty
or malformed, the row is simply not shown.

## Measured

- v2: H.264 segments ~4 Mbps on the worst-case test pattern vs ~11 Mbps
  MJPEG at 720p.
- v3 on Linux with libx264 and desktop Chromium: 24 fps drawn, frames within
  ~15 ms of the audio clock, audio lead ~0.3 s, picture and sound about 2 s
  behind the encoder, about 3 s from tap to picture after a seek.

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
