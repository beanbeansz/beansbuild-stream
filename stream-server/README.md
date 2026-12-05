# BeansBuild stream server (v2 state)

Project notes carried over as supplied.

## Design (2026-12-03, Aaron's)

The server decodes the video (ffmpeg), the truck page draws the picture on a canvas, audio travels on a completely separate path.

## Research findings

- TeslaPlay's own llms.txt says video uses WebCodecs and canvas rendering instead of a hidden video element; streams are relayed through their servers.
- The Tesla browser does NOT support multipart/x-mixed-replace and WebSocket is unreliable on older firmware, so plain HTTP polling of segments/frames is the proven pattern.
- The Tesla browser refuses private LAN IPs (192.168.x); mirroring apps use virtual IPs in 100.64.0.0/10 (Tailscale's range).
- DRM phone apps mirror black; not applicable since the server decodes files/streams itself.

## v2 facts

- H.264 segments measured ~4 Mbps worst-case test pattern vs ~11 Mbps MJPEG at 720p.
- Decode runs only while a viewer is connected (15 s idle stop).
- Run command on the Mac:

      cd ~/beansbuild-stream && PATH="$PWD:$PATH" nohup python3 stream_server.py [SOURCE] > server.log 2>&1 &

  SOURCE is a file path or URL, omitted means the built-in test pattern; options `--port 8377`, `--fps 24`.
- Player URL on the Mac itself: http://127.0.0.1:8377/player

## Known limits before v3

- 1-2 s latency in H.264 mode; A/V drift possible.
- No auth, binds 0.0.0.0.
- WebCodecs in the actual truck browser unverified (JPEG fallback covers failure).
