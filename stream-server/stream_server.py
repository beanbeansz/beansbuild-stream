#!/usr/bin/env python3
"""BeansBuild launcher stream server.
Implements Aaron's streaming design (2026-12-03): the video is decoded HERE, on the server (ffmpeg), never in the truck browser, and the truck page draws the picture onto a <canvas>. Audio travels on a completely separate path as raw PCM.
Two video modes, both using plain HTTP polling, because field reports say the Tesla browser does not support multipart/x-mixed-replace or reliable WebSocket streaming:
  H.264 mode (primary, what TeslaPlay does): the server transcodes to H.264 and serves 1-second Annex B segments; the player decodes them with WebCodecs and paints frames on the canvas. A real codec, so roughly 2-4 Mbps at 720p instead of MJPEG's ~11 Mbps.
  JPEG mode (fallback): the player polls single JPEG frames from /frame.jpg and draws each one. Works everywhere, costs bandwidth.
Endpoints:
  /player     the canvas player page (also served from the launcher folder)
  /status.json  {fps, width, height, seg_latest, decoding, viewers}
  /seg?i=N    H.264 segment N (Annex B, starts with SPS/PPS + IDR)
  /frame.jpg  latest JPEG frame
  /frames     multipart frame stream (desktop browsers only)
  /audio      chunked stream of raw PCM audio (s16le, 22050 Hz, mono)
  /           plain-text status
Usage:
  python3 stream_server.py [SOURCE] [--port 8377] [--fps 24]
SOURCE is a video file path or an http(s) URL. With no SOURCE, a built-in test pattern with a tone is generated so the pipeline can be verified end to end. In production this runs on the Mac mini, decoding whatever source it is given (a file, a capture device, or a screen-grab feed).
Requires: ffmpeg on PATH. Python standard library only.
"""
import argparse
import glob
import json
import os
import queue
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs
HERE = os.path.dirname(os.path.abspath(__file__))
_local = os.path.join(HERE, "player.html")
PLAYER_HTML = _local if os.path.exists(_local) else os.path.join(HERE, "..", "launcher", "player.html")
WIDTH, HEIGHT = 1280, 720
AUDIO_RATE = 22050
class FrameHub:
    def __init__(self):
        self.cond = threading.Condition()
        self.frame = None
        self.seq = 0
    def publish(self, jpeg):
        with self.cond:
            self.frame = jpeg
            self.seq += 1
            self.cond.notify_all()
    def wait_next(self, last_seq, timeout=10.0):
        with self.cond:
            self.cond.wait_for(lambda: self.seq != last_seq, timeout=timeout)
            return self.frame, self.seq
class AudioHub:
    def __init__(self):
        self.lock = threading.Lock()
        self.clients = set()
    def register(self):
        q = queue.Queue(maxsize=64)
        with self.lock:
            self.clients.add(q)
        return q
    def unregister(self, q):
        with self.lock:
            self.clients.discard(q)
    def publish(self, chunk):
        with self.lock:
            clients = list(self.clients)
        for q in clients:
            try:
                q.put_nowait(chunk)
            except queue.Full:
                pass
FRAMES = FrameHub()
AUDIO = AudioHub()
SOURCE_DESC = "test pattern"
class SegmentHub:
    def __init__(self):
        self.lock = threading.Lock()
        self.dir = None
        self.paths = {}
        self.seen = set()
        self.next_index = 0
    def reset(self):
        with self.lock:
            self.dir = tempfile.mkdtemp(prefix="bbseg_")
            self.paths = {}
            self.seen = set()
            self.next_index = 0
        return self.dir
    def scan(self):
        with self.lock:
            if not self.dir:
                return -1
            files = sorted(glob.glob(os.path.join(self.dir, "seg*.264")))
            for f in files[:-1]:
                if f not in self.seen:
                    self.seen.add(f)
                    self.paths[self.next_index] = f
                    self.next_index += 1
            if self.paths:
                latest = max(self.paths)
                for i in [i for i in self.paths if i < latest - 60]:
                    try:
                        os.unlink(self.paths[i])
                    except OSError:
                        pass
                    del self.paths[i]
                return latest
            return -1
    def latest(self):
        with self.lock:
            return max(self.paths) if self.paths else -1
    def get(self, idx):
        with self.lock:
            path = self.paths.get(idx)
        if not path:
            return None
        try:
            with open(path, "rb") as f:
                return f.read()
        except OSError:
            return None
SEGMENTS = SegmentHub()
IDLE_GRACE = 15.0
class PumpSet:
    def __init__(self):
        self.lock = threading.Lock()
        self.running = False
        self.stop_event = threading.Event()
        self.procs = []
        self.frame_src = None
        self.audio_src = None
        self.fps = 24
    def configure(self, frame_src, audio_src, fps):
        self.frame_src, self.audio_src, self.fps = frame_src, audio_src, fps
    def start(self):
        with self.lock:
            if self.running:
                return
            self.running = True
            self.stop_event = threading.Event()
            self.procs = []
            ev = self.stop_event
            threading.Thread(target=frame_pump, args=(self.frame_src, self.fps, ev, self.procs), daemon=True).start()
            threading.Thread(target=audio_pump, args=(self.audio_src, ev, self.procs), daemon=True).start()
            threading.Thread(target=h264_pump, args=(self.frame_src, self.fps, ev, self.procs), daemon=True).start()
        print("pumps started (a viewer connected)", flush=True)
    def stop(self):
        with self.lock:
            if not self.running:
                return
            self.running = False
            self.stop_event.set()
            procs = list(self.procs)
        for p in procs:
            try:
                p.kill()
            except OSError:
                pass
        print("pumps stopped (no viewers)", flush=True)
PUMPS = PumpSet()
_viewers = {"count": 0, "last_change": time.time()}
_viewers_lock = threading.Lock()
def viewer_joined():
    with _viewers_lock:
        _viewers["count"] += 1
        _viewers["last_change"] = time.time()
        first = _viewers["count"] == 1
    if first:
        PUMPS.start()
def viewer_left():
    with _viewers_lock:
        _viewers["count"] = max(0, _viewers["count"] - 1)
        _viewers["last_change"] = time.time()
def watchdog():
    while True:
        time.sleep(2.0)
        with _viewers_lock:
            idle_for = time.time() - _viewers["last_change"]
            count = _viewers["count"]
        if count == 0 and idle_for > IDLE_GRACE:
            PUMPS.stop()
def frame_pump(source_args, fps, stop_event, procs):
    cmd = (["ffmpeg", "-v", "error", "-nostdin"] + source_args + ["-vf", f"fps={fps},scale={WIDTH}:{HEIGHT}:force_original_aspect_ratio=decrease,pad={WIDTH}:{HEIGHT}:(ow-iw)/2:(oh-ih)/2", "-f", "image2pipe", "-vcodec", "mjpeg", "-q:v", "4", "pipe:1"])
    while not stop_event.is_set():
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        procs.append(proc)
        buf = b""
        try:
            while not stop_event.is_set():
                chunk = proc.stdout.read(65536)
                if not chunk:
                    break
                buf += chunk
                while True:
                    start = buf.find(b"\xff\xd8")
                    end = buf.find(b"\xff\xd9", start + 2) if start >= 0 else -1
                    if start < 0 or end < 0:
                        if len(buf) > 4_000_000:
                            buf = buf[-1024:]
                        break
                    FRAMES.publish(buf[start:end + 2])
                    buf = buf[end + 2:]
        finally:
            try:
                proc.kill()
            except OSError:
                pass
        if not stop_event.is_set():
            time.sleep(1.0)
def h264_pump(source_args, fps, stop_event, procs):
    segdir = SEGMENTS.reset()
    pattern = os.path.join(segdir, "seg%06d.264")
    cmd = (["ffmpeg", "-v", "error", "-nostdin"] + source_args + ["-vf", f"fps={fps},scale={WIDTH}:{HEIGHT}:force_original_aspect_ratio=decrease,pad={WIDTH}:{HEIGHT}:(ow-iw)/2:(oh-ih)/2", "-c:v", "libx264", "-preset", "veryfast", "-tune", "zerolatency", "-pix_fmt", "yuv420p", "-g", str(fps), "-keyint_min", str(fps), "-sc_threshold", "0", "-x264-params", "aud=1", "-bsf:v", "dump_extra=freq=keyframe", "-f", "segment", "-segment_time", "1", "-segment_format", "h264", pattern])
    while not stop_event.is_set():
        proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        procs.append(proc)
        try:
            while not stop_event.is_set():
                if proc.poll() is not None:
                    break
                SEGMENTS.scan()
                time.sleep(0.3)
        finally:
            try:
                proc.kill()
            except OSError:
                pass
        if not stop_event.is_set():
            segdir = SEGMENTS.reset()
            pattern = os.path.join(segdir, "seg%06d.264")
            cmd[-1] = pattern
            time.sleep(1.0)
def audio_pump(source_args, stop_event, procs):
    cmd = (["ffmpeg", "-v", "error", "-nostdin"] + source_args + ["-vn", "-f", "s16le", "-acodec", "pcm_s16le", "-ar", str(AUDIO_RATE), "-ac", "1", "pipe:1"])
    while not stop_event.is_set():
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        procs.append(proc)
        try:
            while not stop_event.is_set():
                chunk = proc.stdout.read(4096)
                if not chunk:
                    break
                AUDIO.publish(chunk)
        finally:
            try:
                proc.kill()
            except OSError:
                pass
        if not stop_event.is_set():
            time.sleep(1.0)
class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, *args):
        pass
    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        if path == "/frames":
            self._frames()
        elif path == "/audio":
            self._audio()
        elif path == "/player":
            self._file(PLAYER_HTML, "text/html; charset=utf-8")
        elif path == "/frame.jpg":
            self._frame_jpg()
        elif path == "/seg":
            self._seg(parse_qs(parsed.query))
        elif path == "/status.json":
            self._status_json()
        elif path == "/":
            body = (f"beansbuild stream server\nsource: {SOURCE_DESC}\nframe seq: {FRAMES.seq}\ndecoding: {'on' if PUMPS.running else 'idle (starts when a viewer connects)'}\nviewers: {_viewers['count']}\nendpoints: /player /status.json /seg /frame.jpg /frames /audio\n").encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        else:
            self.send_error(404)
    def _frame_jpg(self):
        viewer_joined()
        try:
            frame = FRAMES.frame
            if frame is None:
                _, _ = FRAMES.wait_next(FRAMES.seq, timeout=3.0)
                frame = FRAMES.frame
            if frame is None:
                self.send_error(503)
                return
            self.send_response(200)
            self.send_header("Content-Type", "image/jpeg")
            self.send_header("Content-Length", str(len(frame)))
            self.send_header("Cache-Control", "no-cache, no-store, must-revalidate")
            self.send_header("Pragma", "no-cache")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(frame)
        finally:
            viewer_left()
    def _seg(self, query):
        viewer_joined()
        try:
            try:
                idx = int(query.get("i", ["-1"])[0])
            except ValueError:
                self.send_error(400)
                return
            SEGMENTS.scan()
            data = SEGMENTS.get(idx)
            if data is None:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", "video/h264")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-cache, no-store, must-revalidate")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(data)
        finally:
            viewer_left()
    def _status_json(self):
        SEGMENTS.scan()
        body = json.dumps({"fps": PUMPS.fps, "width": WIDTH, "height": HEIGHT, "seg_latest": SEGMENTS.latest(), "decoding": PUMPS.running, "viewers": _viewers["count"], "source": SOURCE_DESC}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(body)
    def _file(self, path, ctype):
        try:
            with open(path, "rb") as f:
                body = f.read()
        except OSError:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def _frames(self):
        viewer_joined()
        try:
            self.send_response(200)
            self.send_header("Content-Type", "multipart/x-mixed-replace; boundary=frame")
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            last = 0
            while True:
                frame, last = FRAMES.wait_next(last)
                if frame is None:
                    continue
                self.wfile.write(b"--frame\r\nContent-Type: image/jpeg\r\nContent-Length: " + str(len(frame)).encode() + b"\r\n\r\n")
                self.wfile.write(frame)
                self.wfile.write(b"\r\n")
        except (BrokenPipeError, ConnectionResetError):
            pass
        finally:
            viewer_left()
    def _audio(self):
        viewer_joined()
        q = AUDIO.register()
        try:
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            while True:
                try:
                    chunk = q.get(timeout=15)
                except queue.Empty:
                    chunk = b"\x00" * 4096
                self.wfile.write(b"%x\r\n" % len(chunk))
                self.wfile.write(chunk)
                self.wfile.write(b"\r\n")
        except (BrokenPipeError, ConnectionResetError):
            pass
        finally:
            AUDIO.unregister(q)
            viewer_left()
def main():
    global SOURCE_DESC
    ap = argparse.ArgumentParser()
    ap.add_argument("source", nargs="?", default=None, help="video file path or URL (default: generated test pattern)")
    ap.add_argument("--port", type=int, default=8377)
    ap.add_argument("--fps", type=int, default=24)
    args = ap.parse_args()
    if args.source is None:
        frame_src = ["-re", "-f", "lavfi", "-i", f"testsrc2=size={WIDTH}x{HEIGHT}:rate=30"]
        audio_src = ["-re", "-f", "lavfi", "-i", "sine=frequency=440:sample_rate=44100"]
        SOURCE_DESC = "built-in test pattern + 440 Hz tone"
    elif args.source.startswith(("http://", "https://")):
        frame_src = audio_src = ["-reconnect", "1", "-i", args.source]
        SOURCE_DESC = args.source
    else:
        frame_src = audio_src = ["-re", "-stream_loop", "-1", "-i", args.source]
        SOURCE_DESC = args.source
    PUMPS.configure(frame_src, audio_src, args.fps)
    threading.Thread(target=watchdog, daemon=True).start()
    server = ThreadingHTTPServer(("0.0.0.0", args.port), Handler)
    print(f"stream server on :{args.port}  source: {SOURCE_DESC}  (decoding starts on first viewer)", flush=True)
    server.serve_forever()
if __name__ == "__main__":
    main()
