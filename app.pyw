import os
import re
import sys
import time
import json
import mimetypes
import sqlite3
import socket
import threading
import webbrowser
import subprocess
import urllib.request
import urllib.error
from http.server import ThreadingHTTPServer, SimpleHTTPRequestHandler
from urllib.parse import urlparse, parse_qs

try:
    import yt_dlp
    HAS_YTDLP = True
except ImportError:
    HAS_YTDLP = False

# Directory containing this script
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
os.chdir(BASE_DIR)

DB_PATH = os.path.join(BASE_DIR, "wavetube.db")
CACHE_DIR = os.path.join(BASE_DIR, "offline_cache")
AUDIO_CACHE_DIR = os.path.join(CACHE_DIR, "audio")
THUMB_CACHE_DIR = os.path.join(CACHE_DIR, "thumbs")
os.makedirs(AUDIO_CACHE_DIR, exist_ok=True)
os.makedirs(THUMB_CACHE_DIR, exist_ok=True)

PORT = 8765
last_heartbeat = time.time()
server_instance = None
shutdown_requested = False
stream_cache = {}
video_stream_cache = {}
active_streams_count = 0
streams_lock = threading.Lock()
close_timer = None
close_lock = threading.Lock()
download_jobs = {}
download_lock = threading.Lock()
download_semaphore = threading.Semaphore(2)

SAFE_YT_ID_RE = re.compile(r'^[A-Za-z0-9_-]{11}$')

def schedule_close(delay=2.5):
    """Schedules clean server shutdown when window closes, cancellable by next heartbeat."""
    global close_timer
    with close_lock:
        if close_timer:
            close_timer.cancel()
        close_timer = threading.Timer(delay, do_shutdown)
        close_timer.daemon = True
        close_timer.start()

def cancel_close():
    """Cancels scheduled close when client heartbeat arrives (e.g. on page refresh)."""
    global close_timer
    with close_lock:
        if close_timer:
            close_timer.cancel()
            close_timer = None

def do_shutdown():
    """Immediate, clean server shutdown."""
    global shutdown_requested
    shutdown_requested = True
    if server_instance:
        try:
            server_instance.server_close()
        except Exception:
            pass
    os._exit(0)

def proxy_audio_stream(handler, stream_url, youtube_id=None, headers=None):
    """Proxy audio stream with HTTP Range support and CORS headers to enable full Web Audio API FFT."""
    _proxy_stream(handler, stream_url, content_type_fallback='audio/webm', youtube_id=youtube_id, headers_override=headers)

def proxy_video_stream(handler, stream_url, youtube_id=None, headers=None):
    """Proxy video stream with HTTP Range support, proper MIME type for HTML5 video element."""
    _proxy_stream(handler, stream_url, content_type_fallback='video/mp4', youtube_id=youtube_id, headers_override=headers)

def guess_audio_mime(file_path):
    ext = os.path.splitext(file_path)[1].lower()
    mapping = {
        '.m4a': 'audio/mp4',
        '.mp4': 'audio/mp4',
        '.webm': 'audio/webm',
        '.opus': 'audio/ogg',
        '.ogg': 'audio/ogg',
        '.mp3': 'audio/mpeg',
        '.wav': 'audio/wav',
        '.aac': 'audio/aac',
    }
    if ext in mapping:
        return mapping[ext]
    guessed, _ = mimetypes.guess_type(file_path)
    return guessed or 'audio/mp4'

def serve_local_file_with_range(handler, file_path, content_type=None, source_label='offline-cache'):
    """Serve a local cached audio/media file with full HTTP 206 Range support for instant offline seeking."""
    global active_streams_count, last_heartbeat
    if not file_path or not os.path.isfile(file_path):
        handler.send_error(404, "Cached file not found")
        return

    with streams_lock:
        active_streams_count += 1

    try:
        file_size = os.path.getsize(file_path)
        ctype = content_type or guess_audio_mime(file_path)
        range_header = handler.headers.get('Range')
        start = 0
        end = file_size - 1
        status_code = 200

        if range_header and range_header.startswith('bytes='):
            try:
                range_spec = range_header.replace('bytes=', '').split(',')[0].strip()
                parts = range_spec.split('-')
                if parts[0]:
                    start = int(parts[0])
                if len(parts) > 1 and parts[1]:
                    end = int(parts[1])
                if not parts[0] and len(parts) > 1 and parts[1]:
                    # Suffix range: bytes=-500
                    suffix = int(parts[1])
                    start = max(0, file_size - suffix)
                    end = file_size - 1
                start = max(0, min(start, file_size - 1))
                end = max(start, min(end, file_size - 1))
                status_code = 206
            except Exception:
                start = 0
                end = file_size - 1
                status_code = 200

        content_length = (end - start) + 1
        handler.send_response(status_code)
        handler.send_header('Content-Type', ctype)
        handler.send_header('Accept-Ranges', 'bytes')
        handler.send_header('Content-Length', str(content_length))
        if status_code == 206:
            handler.send_header('Content-Range', f'bytes {start}-{end}/{file_size}')
        handler.send_header('Access-Control-Allow-Origin', '*')
        handler.send_header('Access-Control-Allow-Methods', 'GET, HEAD, OPTIONS')
        handler.send_header('Access-Control-Allow-Headers', 'Range, Accept-Encoding, Origin')
        handler.send_header('X-WaveTube-Source', source_label)
        handler.end_headers()

        last_heartbeat = time.time()
        bytes_remaining = content_length
        with open(file_path, 'rb') as f:
            f.seek(start)
            while bytes_remaining > 0:
                chunk = f.read(min(65536, bytes_remaining))
                if not chunk:
                    break
                try:
                    handler.wfile.write(chunk)
                    bytes_remaining -= len(chunk)
                except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError):
                    break
    except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError):
        pass
    except Exception as e:
        print("Local cache stream notice:", e)
    finally:
        with streams_lock:
            active_streams_count = max(0, active_streams_count - 1)

def _proxy_stream(handler, stream_url, content_type_fallback='audio/webm', youtube_id=None, headers_override=None):
    """Generic streaming proxy with Range support, error recovery and active stream tracking."""
    global active_streams_count, last_heartbeat
    with streams_lock:
        active_streams_count += 1
    
    headers_sent = False
    try:
        headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'
        }
        if headers_override and isinstance(headers_override, dict):
            headers.update(headers_override)
        
        # Forward Range header if browser requested a specific range (for seeking)
        range_header = handler.headers.get('Range')
        if range_header:
            headers['Range'] = range_header

        req = urllib.request.Request(stream_url, headers=headers)
        with urllib.request.urlopen(req, timeout=15) as upstream:
            status_code = upstream.status or 200
            handler.send_response(status_code)
            
            # Forward headers — override Content-Type to correct type
            content_type = upstream.headers.get('Content-Type') or content_type_fallback
            if content_type_fallback.startswith('video') and 'audio' in content_type:
                content_type = content_type_fallback
            handler.send_header('Content-Type', content_type)
            handler.send_header('Accept-Ranges', 'bytes')
            handler.send_header('Access-Control-Allow-Origin', '*')
            handler.send_header('Access-Control-Allow-Methods', 'GET, HEAD, OPTIONS')
            handler.send_header('Access-Control-Allow-Headers', 'Range, Accept-Encoding, Origin')
            
            if 'Content-Length' in upstream.headers:
                handler.send_header('Content-Length', upstream.headers['Content-Length'])
            if 'Content-Range' in upstream.headers:
                handler.send_header('Content-Range', upstream.headers['Content-Range'])
                
            handler.end_headers()
            headers_sent = True
            
            # Keep heartbeat refreshed while streaming
            last_heartbeat = time.time()
            
            # Stream in 64KB chunks
            bytes_written = 0
            while True:
                chunk = upstream.read(65536)
                if not chunk:
                    break
                try:
                    handler.wfile.write(chunk)
                    handler.wfile.flush()
                    bytes_written += len(chunk)
                    if bytes_written % (1024 * 1024) == 0:
                        last_heartbeat = time.time()
                except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError):
                    break
    except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError):
        pass
    except Exception as e:
        print("Stream proxy notice:", e)
        # Only clear cache if upstream genuinely returned 403 Forbidden or 410 Gone
        if youtube_id and isinstance(e, urllib.error.HTTPError) and getattr(e, 'code', None) in (403, 410):
            stream_cache.pop(youtube_id, None)
            video_stream_cache.pop(youtube_id, None)
        if not headers_sent:
            try:
                handler.send_error(502, f"Upstream stream error: {e}")
            except Exception:
                pass
    finally:
        with streams_lock:
            active_streams_count = max(0, active_streams_count - 1)

def extract_direct_audio(youtube_id):
    """Extract direct audio stream URL using yt-dlp to bypass embedding restrictions."""
    if not HAS_YTDLP or not youtube_id:
        return None
    
    # Check cache (15 minute TTL)
    cached = stream_cache.get(youtube_id)
    if cached and time.time() - cached.get('timestamp', 0) < 900:
        return cached

    url = f"https://www.youtube.com/watch?v={youtube_id}"
    ydl_opts = {
        'format': 'bestaudio/best',
        'quiet': True,
        'no_warnings': True,
        'noplaylist': True,
        'extract_flat': False,
        'skip_download': True,
        'socket_timeout': 12
    }
    
    try:
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(url, download=False)
            stream_url = info.get('url')
            
            # If no top-level URL, search formats list for the best audio stream
            if not stream_url and info.get('formats'):
                # 1. Search for audio-only stream
                audio_formats = [
                    f for f in info['formats']
                    if f.get('url') and (f.get('acodec') != 'none' or 'audio' in str(f.get('mimeType', '')))
                ]
                if audio_formats:
                    audio_formats.sort(key=lambda f: f.get('abr') or f.get('tbr') or 0, reverse=True)
                    stream_url = audio_formats[0]['url']
                else:
                    # 2. Fallback to any valid stream URL
                    for f in reversed(info['formats']):
                        if f.get('url'):
                            stream_url = f['url']
                            break

            # 3. Fallback to HLS manifest URL if live stream
            if not stream_url and info.get('manifest_url'):
                stream_url = info['manifest_url']

            if stream_url:
                result = {
                    'stream_url': stream_url,
                    'headers': info.get('http_headers') or {},
                    'title': info.get('title', f"Track ({youtube_id})"),
                    'author': info.get('uploader') or info.get('channel') or "YouTube",
                    'duration': info.get('duration', 0),
                    'timestamp': time.time()
                }
                stream_cache[youtube_id] = result
                return result
    except Exception as e:
        print(f"Direct stream extraction error for {youtube_id}:", e)
    
    return None

def extract_direct_video(youtube_id):
    """Extract direct video stream URL using yt-dlp to bypass embedding restrictions."""
    if not HAS_YTDLP or not youtube_id:
        return None
    
    cached = video_stream_cache.get(youtube_id)
    if cached and time.time() - cached.get('timestamp', 0) < 900:
        return cached

    url = f"https://www.youtube.com/watch?v={youtube_id}"
    ydl_opts = {
        'quiet': True,
        'no_warnings': True,
        'noplaylist': True,
        'extract_flat': False,
        'skip_download': True,
        'socket_timeout': 12
    }
    
    try:
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(url, download=False)
            formats = info.get('formats', [])
            video_url = None
            
            # 1. Prefer H.264 (avc1/mp4v) stream up to 1080p (universally decoded by all browsers)
            h264_formats = [
                f for f in formats 
                if f.get('url') and f.get('vcodec') != 'none' 
                and ('avc1' in f.get('vcodec', '') or 'mp4v' in f.get('vcodec', ''))
                and (f.get('height') or 0) <= 1080
            ]
            if h264_formats:
                h264_formats.sort(key=lambda f: f.get('height') or 0, reverse=True)
                video_url = h264_formats[0]['url']
            
            # 2. Fallback to progressive MP4
            if not video_url:
                for f in reversed(formats):
                    if f.get('url') and f.get('vcodec') != 'none' and f.get('acodec') != 'none':
                        video_url = f['url']
                        break
            
            # 3. Fallback to any high-res video stream
            if not video_url:
                for f in reversed(formats):
                    if f.get('url') and f.get('vcodec') != 'none':
                        video_url = f['url']
                        break
            
            if not video_url and info.get('url'):
                video_url = info['url']

            if video_url:
                result = {
                    'stream_url': video_url,
                    'headers': info.get('http_headers') or {},
                    'title': info.get('title', f"Video ({youtube_id})"),
                    'author': info.get('uploader') or info.get('channel') or "YouTube",
                    'duration': info.get('duration', 0),
                    'timestamp': time.time()
                }
                video_stream_cache[youtube_id] = result
                return result
    except Exception as e:
        print(f"Direct video stream extraction error for {youtube_id}:", e)
    return None

# ==============================================================================
# SQLite Database Setup & Migrations
# ==============================================================================
def get_db():
    conn = sqlite3.connect(DB_PATH, timeout=10.0)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    with get_db() as conn:
        cursor = conn.cursor()
        
        # 1. Playlist Table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS playlist (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                youtube_id TEXT UNIQUE NOT NULL,
                url TEXT NOT NULL,
                title TEXT NOT NULL,
                author TEXT NOT NULL,
                thumbnail TEXT NOT NULL,
                position INTEGER NOT NULL DEFAULT 0,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)

        # 2. Profiles Table (Custom & Default Presets)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS profiles (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT UNIQUE NOT NULL,
                speed REAL NOT NULL DEFAULT 1.0,
                bass_boost REAL NOT NULL DEFAULT 0.0,
                visualizer_style TEXT NOT NULL DEFAULT 'bars',
                ambient_intensity REAL NOT NULL DEFAULT 0.7,
                is_default INTEGER NOT NULL DEFAULT 0,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)

        # 3. Settings Key-Value Store
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )
        """)

        # 4. Offline Cache Table (Local Audio & Thumbnail Vault)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS offline_cache (
                youtube_id TEXT PRIMARY KEY,
                audio_file TEXT,
                thumb_file TEXT,
                mime_type TEXT,
                file_size INTEGER NOT NULL DEFAULT 0,
                duration REAL NOT NULL DEFAULT 0,
                cached_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Seed default profiles if none exist
        cursor.execute("SELECT COUNT(*) FROM profiles")
        if cursor.fetchone()[0] == 0:
            default_profiles = [
                ("Studio Flat", 1.0, 0.0, "bars", 0.6, 1),
                ("Bass Boosted", 1.0, 6.0, "bars", 0.9, 1),
                ("Nightcore Energy", 1.35, 2.0, "wave", 0.8, 1),
                ("Slowed & Reverb", 0.8, 4.0, "radial", 0.5, 1),
                ("Analog Matrix VU", 1.0, 3.0, "vu", 0.7, 1)
            ]
            cursor.executemany("""
                INSERT OR IGNORE INTO profiles (name, speed, bass_boost, visualizer_style, ambient_intensity, is_default)
                VALUES (?, ?, ?, ?, ?, ?)
            """, default_profiles)

        # Seed initial curated demo playlist if empty
        cursor.execute("SELECT COUNT(*) FROM playlist")
        if cursor.fetchone()[0] == 0:
            demo_tracks = [
                ("dQw4w9WgXcQ", "https://www.youtube.com/watch?v=dQw4w9WgXcQ", "Rick Astley - Never Gonna Give You Up (Official Music Video)", "Rick Astley", "https://img.youtube.com/vi/dQw4w9WgXcQ/mqdefault.jpg", 0),
                ("kJQP7kiw5Fk", "https://www.youtube.com/watch?v=kJQP7kiw5Fk", "Luis Fonsi - Despacito ft. Daddy Yankee", "Luis Fonsi", "https://img.youtube.com/vi/kJQP7kiw5Fk/mqdefault.jpg", 1),
                ("4xDzrJKXOOY", "https://www.youtube.com/watch?v=4xDzrJKXOOY", "synthwave radio - chill synth / retro / electro beats", "Lofi Girl", "https://img.youtube.com/vi/4xDzrJKXOOY/mqdefault.jpg", 2),
                ("9bZkp7q19f0", "https://www.youtube.com/watch?v=9bZkp7q19f0", "PSY - GANGNAM STYLE(강남스타일) M/V", "officialpsy", "https://img.youtube.com/vi/9bZkp7q19f0/mqdefault.jpg", 3)
            ]
            cursor.executemany("""
                INSERT OR IGNORE INTO playlist (youtube_id, url, title, author, thumbnail, position)
                VALUES (?, ?, ?, ?, ?, ?)
            """, demo_tracks)

        # Default Settings
        default_settings = [
            ("volume", "80"),
            ("muted", "false"),
            ("loop_mode", "playlist"),
            ("shuffle", "false"),
            ("active_profile", "Studio Flat"),
            ("active_index", "0"),
            ("offline_mode", "false"),
            ("auto_cache", "true")
        ]
        cursor.executemany("INSERT OR IGNORE INTO settings (key, value) VALUES (?, ?)", default_settings)

        conn.commit()

# ==============================================================================
# Offline Media Cache Engine (One-Time Online -> Play Offline Anytime)
# ==============================================================================
def get_setting(key, default=""):
    try:
        with get_db() as conn:
            row = conn.execute("SELECT value FROM settings WHERE key = ?", (key,)).fetchone()
            return row["value"] if row else default
    except Exception:
        return default

def get_cached_audio_info(youtube_id):
    """Return (full_path, mime_type, file_size) if cached audio exists on disk, else None."""
    if not youtube_id or not SAFE_YT_ID_RE.match(youtube_id):
        return None
    try:
        with get_db() as conn:
            row = conn.execute(
                "SELECT audio_file, mime_type, file_size FROM offline_cache WHERE youtube_id = ?",
                (youtube_id,)
            ).fetchone()
            if row and row["audio_file"]:
                full_path = os.path.join(AUDIO_CACHE_DIR, row["audio_file"])
                if os.path.isfile(full_path) and os.path.getsize(full_path) > 0:
                    return (full_path, row["mime_type"] or guess_audio_mime(full_path), os.path.getsize(full_path))
                # File missing on disk — clean stale row
                conn.execute("DELETE FROM offline_cache WHERE youtube_id = ?", (youtube_id,))
                conn.commit()
    except Exception:
        pass

    # Fallback scan in case file exists on disk without DB entry
    for fname in os.listdir(AUDIO_CACHE_DIR):
        if fname.startswith(f"{youtube_id}.") and not fname.endswith(".part") and not fname.endswith(".tmp"):
            full_path = os.path.join(AUDIO_CACHE_DIR, fname)
            if os.path.isfile(full_path) and os.path.getsize(full_path) > 0:
                mime = guess_audio_mime(full_path)
                fsize = os.path.getsize(full_path)
                try:
                    with get_db() as conn:
                        conn.execute("""
                            INSERT INTO offline_cache (youtube_id, audio_file, mime_type, file_size)
                            VALUES (?, ?, ?, ?)
                            ON CONFLICT(youtube_id) DO UPDATE SET
                                audio_file = excluded.audio_file,
                                mime_type = excluded.mime_type,
                                file_size = excluded.file_size
                        """, (youtube_id, fname, mime, fsize))
                        conn.commit()
                except Exception:
                    pass
                return (full_path, mime, fsize)
    return None

def get_cached_thumb_path(youtube_id):
    if not youtube_id or not SAFE_YT_ID_RE.match(youtube_id):
        return None
    p = os.path.join(THUMB_CACHE_DIR, f"{youtube_id}.jpg")
    if os.path.isfile(p) and os.path.getsize(p) > 0:
        return p
    return None

def cache_thumbnail(youtube_id, thumb_url=None):
    """Download and store track thumbnail locally for offline display."""
    if not youtube_id or not SAFE_YT_ID_RE.match(youtube_id):
        return None
    dest = os.path.join(THUMB_CACHE_DIR, f"{youtube_id}.jpg")
    if os.path.isfile(dest) and os.path.getsize(dest) > 0:
        return dest
    url = thumb_url or f"https://img.youtube.com/vi/{youtube_id}/mqdefault.jpg"
    tmp_path = dest + ".tmp"
    try:
        req = urllib.request.Request(url, headers={
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
        })
        with urllib.request.urlopen(req, timeout=10) as resp:
            data = resp.read()
            if data and len(data) > 512:
                with open(tmp_path, 'wb') as f:
                    f.write(data)
                os.replace(tmp_path, dest)
                return dest
    except Exception:
        try:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
        except Exception:
            pass
    return None

def cache_track_worker(youtube_id):
    """Background worker to download audio + thumbnail for offline playback."""
    if not HAS_YTDLP or not youtube_id or not SAFE_YT_ID_RE.match(youtube_id):
        with download_lock:
            download_jobs[youtube_id] = {"status": "error", "progress": 0, "error": "yt-dlp unavailable or invalid ID"}
        return

    with download_semaphore:
        # Check if already cached while waiting in semaphore
        if get_cached_audio_info(youtube_id):
            cache_thumbnail(youtube_id)
            with download_lock:
                download_jobs[youtube_id] = {"status": "cached", "progress": 100, "error": None}
            return

        with download_lock:
            download_jobs[youtube_id] = {"status": "downloading", "progress": 1, "error": None}

        # Cache thumbnail first (fast)
        cache_thumbnail(youtube_id)

        url = f"https://www.youtube.com/watch?v={youtube_id}"
        out_template = os.path.join(AUDIO_CACHE_DIR, f"{youtube_id}.%(ext)s")

        def progress_hook(d):
            st = d.get('status')
            if st == 'downloading':
                total = d.get('total_bytes') or d.get('total_bytes_estimate') or 0
                downloaded = d.get('downloaded_bytes') or 0
                pct = int((downloaded / total) * 95) if total > 0 else 10
                with download_lock:
                    download_jobs[youtube_id] = {
                        "status": "downloading",
                        "progress": max(1, min(99, pct)),
                        "error": None
                    }
            elif st == 'finished':
                with download_lock:
                    download_jobs[youtube_id] = {"status": "downloading", "progress": 99, "error": None}

        ydl_opts = {
            'format': 'bestaudio[ext=m4a]/bestaudio[ext=webm]/bestaudio/best',
            'outtmpl': out_template,
            'quiet': True,
            'no_warnings': True,
            'noplaylist': True,
            'socket_timeout': 15,
            'retries': 3,
            'progress_hooks': [progress_hook]
        }

        try:
            with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                info = ydl.extract_info(url, download=True)
                downloaded_path = ydl.prepare_filename(info)

                # Locate actual saved file if extension differs
                if not os.path.isfile(downloaded_path):
                    for fname in os.listdir(AUDIO_CACHE_DIR):
                        if fname.startswith(f"{youtube_id}.") and not fname.endswith(".part") and not fname.endswith(".tmp"):
                            downloaded_path = os.path.join(AUDIO_CACHE_DIR, fname)
                            break

                if os.path.isfile(downloaded_path) and os.path.getsize(downloaded_path) > 0:
                    audio_fname = os.path.basename(downloaded_path)
                    thumb_fname = f"{youtube_id}.jpg" if get_cached_thumb_path(youtube_id) else None
                    mime = guess_audio_mime(downloaded_path)
                    fsize = os.path.getsize(downloaded_path)
                    duration = float(info.get('duration') or 0)

                    with get_db() as conn:
                        conn.execute("""
                            INSERT INTO offline_cache (youtube_id, audio_file, thumb_file, mime_type, file_size, duration)
                            VALUES (?, ?, ?, ?, ?, ?)
                            ON CONFLICT(youtube_id) DO UPDATE SET
                                audio_file = excluded.audio_file,
                                thumb_file = excluded.thumb_file,
                                mime_type = excluded.mime_type,
                                file_size = excluded.file_size,
                                duration = excluded.duration,
                                cached_at = CURRENT_TIMESTAMP
                        """, (youtube_id, audio_fname, thumb_fname, mime, fsize, duration))

                        # Enrich placeholder title/author in playlist if available
                        title = info.get('title')
                        author = info.get('uploader') or info.get('channel')
                        if title:
                            conn.execute("""
                                UPDATE playlist
                                SET title = CASE WHEN title LIKE 'YouTube Track (%' THEN ? ELSE title END,
                                    author = CASE WHEN author IN ('Loading artist...', 'YouTube', 'YouTube Creator') AND ? IS NOT NULL THEN ? ELSE author END
                                WHERE youtube_id = ?
                            """, (title, author, author, youtube_id))
                        conn.commit()

                    with download_lock:
                        download_jobs[youtube_id] = {"status": "cached", "progress": 100, "error": None}
                else:
                    with download_lock:
                        download_jobs[youtube_id] = {"status": "error", "progress": 0, "error": "Downloaded file missing"}
        except Exception as e:
            print(f"Offline cache error for {youtube_id}:", e)
            with download_lock:
                download_jobs[youtube_id] = {"status": "error", "progress": 0, "error": str(e)}

def start_background_cache(youtube_id):
    """Queue a track for background offline caching."""
    if not youtube_id or not SAFE_YT_ID_RE.match(youtube_id):
        return "invalid"
    if get_cached_audio_info(youtube_id):
        return "already_cached"
    with download_lock:
        existing = download_jobs.get(youtube_id)
        if existing and existing.get("status") in ("queued", "downloading"):
            return "downloading"
        download_jobs[youtube_id] = {"status": "queued", "progress": 0, "error": None}
    threading.Thread(target=cache_track_worker, args=(youtube_id,), daemon=True).start()
    return "started"

def remove_cached_track(youtube_id):
    """Delete cached audio & thumbnail files for a single track."""
    if not youtube_id or not SAFE_YT_ID_RE.match(youtube_id):
        return
    for fname in os.listdir(AUDIO_CACHE_DIR):
        if fname.startswith(f"{youtube_id}."):
            try:
                os.remove(os.path.join(AUDIO_CACHE_DIR, fname))
            except Exception:
                pass
    thumb_p = os.path.join(THUMB_CACHE_DIR, f"{youtube_id}.jpg")
    if os.path.exists(thumb_p):
        try:
            os.remove(thumb_p)
        except Exception:
            pass
    with get_db() as conn:
        conn.execute("DELETE FROM offline_cache WHERE youtube_id = ?", (youtube_id,))
        conn.commit()
    with download_lock:
        download_jobs.pop(youtube_id, None)

def get_offline_summary():
    """Return offline cache statistics, cached IDs, and active download jobs."""
    cached_map = {}
    total_bytes = 0
    with get_db() as conn:
        rows = conn.execute("SELECT youtube_id, audio_file, file_size, duration, cached_at FROM offline_cache").fetchall()
        stale_ids = []
        for r in rows:
            yid = r["youtube_id"]
            fpath = os.path.join(AUDIO_CACHE_DIR, r["audio_file"] or "")
            if r["audio_file"] and os.path.isfile(fpath) and os.path.getsize(fpath) > 0:
                sz = os.path.getsize(fpath)
                total_bytes += sz
                cached_map[yid] = {"file_size": sz, "duration": r["duration"], "cached_at": r["cached_at"]}
            else:
                stale_ids.append(yid)
        if stale_ids:
            conn.executemany("DELETE FROM offline_cache WHERE youtube_id = ?", [(x,) for x in stale_ids])
            conn.commit()

    with download_lock:
        jobs_copy = dict(download_jobs)

    return {
        "cached_count": len(cached_map),
        "total_bytes": total_bytes,
        "cached_ids": list(cached_map.keys()),
        "cached_map": cached_map,
        "jobs": jobs_copy,
        "has_ytdlp": HAS_YTDLP,
        "offline_mode": get_setting("offline_mode", "false") == "true",
        "auto_cache": get_setting("auto_cache", "true") == "true"
    }

# ==============================================================================
# HTTP Request Handler & REST API Router
# ==============================================================================
class WaveTubeHandler(SimpleHTTPRequestHandler):
    def end_headers(self):
        self.send_header('Access-Control-Allow-Origin', '*')
        self.send_header('Access-Control-Allow-Methods', 'GET, POST, OPTIONS, DELETE')
        self.send_header('Access-Control-Allow-Headers', 'Content-Type')
        self.send_header('Cache-Control', 'no-cache, no-store, must-revalidate')
        super().end_headers()

    def do_OPTIONS(self):
        self.send_response(200)
        self.end_headers()

    def send_json(self, data, status_code=200):
        body = json.dumps(data).encode('utf-8')
        self.send_response(status_code)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def read_json_body(self):
        content_length = int(self.headers.get('Content-Length', 0))
        if content_length <= 0:
            return {}
        try:
            body = self.rfile.read(content_length).decode('utf-8')
            return json.loads(body)
        except Exception:
            return {}

    def do_GET(self):
        global last_heartbeat
        parsed_url = urlparse(self.path)
        path = parsed_url.path

        if path in ('/api/heartbeat', '/api/heartbeat/'):
            last_heartbeat = time.time()
            return self.send_json({"status": "ok", "time": time.time()})

        # --- GET /api/playlist ---
        if path == '/api/playlist':
            offline_info = get_offline_summary()
            cached_map = offline_info["cached_map"]
            jobs = offline_info["jobs"]
            with get_db() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT id, youtube_id, url, title, author, thumbnail, position FROM playlist ORDER BY position ASC, id ASC")
                rows = []
                for row in cursor.fetchall():
                    item = dict(row)
                    yid = item["youtube_id"]
                    is_cached = yid in cached_map
                    job = jobs.get(yid) or {}
                    item["is_cached"] = is_cached
                    item["cache_size"] = cached_map[yid]["file_size"] if is_cached else 0
                    item["cache_status"] = "cached" if is_cached else job.get("status", "none")
                    item["cache_progress"] = 100 if is_cached else job.get("progress", 0)
                    rows.append(item)
            return self.send_json({"playlist": rows})

        # --- GET /api/offline/status ---
        if path == '/api/offline/status':
            return self.send_json(get_offline_summary())

        # --- GET /api/thumb (Local Offline-First Thumbnail Endpoint) ---
        if path.startswith('/api/thumb'):
            params = parse_qs(parsed_url.query)
            youtube_id = (params.get('v') or params.get('id') or [''])[0].strip()
            thumb_path = get_cached_thumb_path(youtube_id)
            if not thumb_path and get_setting("offline_mode", "false") != "true":
                thumb_path = cache_thumbnail(youtube_id)
            if thumb_path and os.path.isfile(thumb_path):
                return serve_local_file_with_range(self, thumb_path, content_type='image/jpeg', source_label='offline-thumb')
            return self.send_error(404, "Thumbnail not available offline")

        # --- GET /api/profiles ---
        if path == '/api/profiles':
            with get_db() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT id, name, speed, bass_boost, visualizer_style, ambient_intensity, is_default FROM profiles ORDER BY is_default DESC, name ASC")
                rows = [dict(row) for row in cursor.fetchall()]
            return self.send_json({"profiles": rows})

        # --- GET /api/settings ---
        if path == '/api/settings':
            with get_db() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT key, value FROM settings")
                settings = {row['key']: row['value'] for row in cursor.fetchall()}
            return self.send_json({"settings": settings})

        # --- GET /api/stream (Bypass Embedding Restrictions) ---
        if path in ('/api/stream', '/api/stream/'):
            params = parse_qs(parsed_url.query)
            youtube_id = (params.get('v') or params.get('id') or [''])[0].strip()
            
            if not youtube_id:
                return self.send_json({"error": "Missing video ID (v=...)"}, status=400)
            
            result = extract_direct_audio(youtube_id)
            if result:
                return self.send_json({"success": True, **result})
            else:
                return self.send_json({"error": "Could not extract direct audio stream for this video."}, status=404)

        # --- GET /api/stream/audio (Offline-First Local Cache -> Online Proxy + Auto-Cache) ---
        if path.startswith('/api/stream/audio'):
            params = parse_qs(parsed_url.query)
            youtube_id = (params.get('v') or params.get('id') or [''])[0].strip()
            offline_only = (params.get('offline') or ['0'])[0] == '1' or get_setting("offline_mode", "false") == "true"

            # 1. Always prefer local offline cache if available (instant, zero buffering, works offline!)
            cached_info = get_cached_audio_info(youtube_id)
            if cached_info:
                file_path, mime_type, _ = cached_info
                return serve_local_file_with_range(self, file_path, content_type=mime_type, source_label='offline-cache')

            # 2. If strictly in Offline Mode and not cached, return clear 404
            if offline_only:
                return self.send_json({"error": "Track is not cached for offline playback.", "offline_miss": True}, status_code=404)

            # 3. Online streaming via yt-dlp proxy + auto-cache in background for next offline use
            if get_setting("auto_cache", "true") == "true":
                start_background_cache(youtube_id)

            result = extract_direct_audio(youtube_id)
            if result and result.get('stream_url'):
                return proxy_audio_stream(self, result['stream_url'], youtube_id=youtube_id, headers=result.get('headers'))
            else:
                return self.send_json({"error": "Audio stream unavailable."}, status_code=404)

        # --- GET /api/stream/video (Direct Video Stream Proxy with CORS & Range Support) ---
        if path.startswith('/api/stream/video'):
            params = parse_qs(parsed_url.query)
            youtube_id = (params.get('v') or params.get('id') or [''])[0].strip()
            result = extract_direct_video(youtube_id)
            if result and result.get('stream_url'):
                return proxy_video_stream(self, result['stream_url'], youtube_id=youtube_id, headers=result.get('headers'))
            else:
                return self.send_json({"error": "Video stream unavailable."}, status=404)

        # Static files serving
        if path in ('/', ''):
            self.path = '/index.html'
        
        return super().do_GET()

    def do_POST(self):
        global last_heartbeat, shutdown_requested
        parsed_url = urlparse(self.path)
        path = parsed_url.path

        if path in ('/api/heartbeat', '/api/heartbeat/'):
            last_heartbeat = time.time()
            return self.send_json({"status": "ok"})

        if path == '/api/shutdown':
            shutdown_requested = True
            self.send_json({"status": "shutting_down"})
            
            def delayed_kill():
                time.sleep(0.5)
                if server_instance:
                    try:
                        server_instance.server_close()
                    except Exception:
                        pass
                os._exit(0)
            
            threading.Thread(target=delayed_kill, daemon=True).start()
            return

        # --- POST /api/playlist/add ---
        if path == '/api/playlist/add':
            data = self.read_json_body()
            youtube_id = str(data.get('youtube_id') or '').strip()
            if not youtube_id:
                return self.send_json({"error": "Missing youtube_id"}, 400)
            
            url = data.get('url') or f"https://www.youtube.com/watch?v={youtube_id}"
            title = data.get('title') or f"YouTube Track ({youtube_id})"
            author = data.get('author') or "YouTube"
            thumbnail = data.get('thumbnail') or f"https://img.youtube.com/vi/{youtube_id}/mqdefault.jpg"

            with get_db() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT MAX(position) FROM playlist")
                max_pos = cursor.fetchone()[0]
                new_pos = 0 if max_pos is None else max_pos + 1

                cursor.execute("""
                    INSERT INTO playlist (youtube_id, url, title, author, thumbnail, position)
                    VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(youtube_id) DO UPDATE SET
                        title = excluded.title,
                        author = excluded.author,
                        thumbnail = excluded.thumbnail
                """, (youtube_id, url, title, author, thumbnail, new_pos))
                conn.commit()

            return self.send_json({"status": "saved", "youtube_id": youtube_id})

        # --- POST /api/playlist/remove ---
        if path == '/api/playlist/remove':
            data = self.read_json_body()
            youtube_id = data.get('youtube_id')
            track_id = data.get('id')

            with get_db() as conn:
                cursor = conn.cursor()
                if youtube_id:
                    cursor.execute("DELETE FROM playlist WHERE youtube_id = ?", (youtube_id,))
                elif track_id:
                    cursor.execute("DELETE FROM playlist WHERE id = ?", (track_id,))
                conn.commit()

            return self.send_json({"status": "removed"})

        # --- POST /api/playlist/reorder ---
        if path == '/api/playlist/reorder':
            data = self.read_json_body()
            ordered_ids = data.get('ordered_ids', [])
            with get_db() as conn:
                cursor = conn.cursor()
                for pos, yid in enumerate(ordered_ids):
                    cursor.execute("UPDATE playlist SET position = ? WHERE youtube_id = ?", (pos, yid))
                conn.commit()
            return self.send_json({"status": "reordered"})

        # --- POST /api/playlist/clear ---
        if path == '/api/playlist/clear':
            with get_db() as conn:
                conn.cursor().execute("DELETE FROM playlist")
                conn.commit()
            return self.send_json({"status": "cleared"})

        # --- POST /api/profiles/save ---
        if path == '/api/profiles/save':
            data = self.read_json_body()
            name = str(data.get('name') or '').strip()
            if not name:
                return self.send_json({"error": "Profile name is required"}, 400)
            
            speed = float(data.get('speed', 1.0))
            bass_boost = float(data.get('bass_boost', 0.0))
            visualizer_style = str(data.get('visualizer_style', 'bars'))
            ambient_intensity = float(data.get('ambient_intensity', 0.7))

            with get_db() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    INSERT INTO profiles (name, speed, bass_boost, visualizer_style, ambient_intensity, is_default)
                    VALUES (?, ?, ?, ?, ?, 0)
                    ON CONFLICT(name) DO UPDATE SET
                        speed = excluded.speed,
                        bass_boost = excluded.bass_boost,
                        visualizer_style = excluded.visualizer_style,
                        ambient_intensity = excluded.ambient_intensity
                """, (name, speed, bass_boost, visualizer_style, ambient_intensity))
                conn.commit()

            return self.send_json({"status": "saved", "name": name})

        # --- POST /api/profiles/delete ---
        if path == '/api/profiles/delete':
            data = self.read_json_body()
            name = data.get('name')
            if not name:
                return self.send_json({"error": "Profile name required"}, 400)
            with get_db() as conn:
                cursor = conn.cursor()
                cursor.execute("DELETE FROM profiles WHERE name = ? AND is_default = 0", (name,))
                conn.commit()
            return self.send_json({"status": "deleted"})

        # --- POST /api/settings ---
        if path == '/api/settings':
            data = self.read_json_body()
            with get_db() as conn:
                cursor = conn.cursor()
                for k, v in data.items():
                    cursor.execute("""
                        INSERT INTO settings (key, value) VALUES (?, ?)
                        ON CONFLICT(key) DO UPDATE SET value = excluded.value
                    """, (str(k), str(v)))
                conn.commit()
            return self.send_json({"status": "updated"})

        # --- POST /api/offline/cache ---
        if path == '/api/offline/cache':
            data = self.read_json_body()
            ids_to_cache = []
            if data.get('all_queue'):
                with get_db() as conn:
                    ids_to_cache = [r['youtube_id'] for r in conn.execute("SELECT youtube_id FROM playlist ORDER BY position ASC, id ASC").fetchall()]
            elif isinstance(data.get('youtube_ids'), list):
                ids_to_cache = [str(x).strip() for x in data.get('youtube_ids') if x]
            elif data.get('youtube_id'):
                ids_to_cache = [str(data.get('youtube_id')).strip()]

            if not ids_to_cache:
                return self.send_json({"error": "No youtube_id provided"}, status_code=400)

            results = {}
            for yid in ids_to_cache:
                results[yid] = start_background_cache(yid)
            return self.send_json({"status": "ok", "results": results})

        # --- POST /api/offline/remove ---
        if path == '/api/offline/remove':
            data = self.read_json_body()
            yid = str(data.get('youtube_id') or '').strip()
            if not yid:
                return self.send_json({"error": "Missing youtube_id"}, status_code=400)
            remove_cached_track(yid)
            return self.send_json({"status": "removed", "youtube_id": yid})

        # --- POST /api/offline/clear ---
        if path == '/api/offline/clear':
            for d in (AUDIO_CACHE_DIR, THUMB_CACHE_DIR):
                for fname in os.listdir(d):
                    try:
                        os.remove(os.path.join(d, fname))
                    except Exception:
                        pass
            with get_db() as conn:
                conn.execute("DELETE FROM offline_cache")
                conn.commit()
            with download_lock:
                download_jobs.clear()
            return self.send_json({"status": "cleared"})

        self.send_error(404, "Endpoint not found")

    def log_message(self, format, *args):
        # Silent windowless execution
        pass

# ==============================================================================
# Server Watchdog & App Lifecycle
# ==============================================================================
def watchdog():
    """Shuts down the server if no heartbeat is received from the browser for 120 seconds and no streams active."""
    global last_heartbeat, shutdown_requested, active_streams_count
    # Allow 45 seconds initial grace period for browser launch
    time.sleep(45)
    while not shutdown_requested:
        time.sleep(3)
        with streams_lock:
            streams_active = (active_streams_count > 0)
        if streams_active:
            # Active playback is in progress; keep server alive
            last_heartbeat = time.time()
            continue
        if time.time() - last_heartbeat > 120:
            if server_instance:
                try:
                    server_instance.server_close()
                except Exception:
                    pass
            os._exit(0)

def find_available_port(start_port=8765):
    for p in range(start_port, start_port + 100):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            if s.connect_ex(('127.0.0.1', p)) != 0:
                return p
    return start_port

def launch_browser(url):
    """Launch as a standalone desktop app window using Edge/Chrome App mode or default browser."""
    edge_paths = [
        os.path.expandvars(r"%ProgramFiles(x86)%\Microsoft\Edge\Application\msedge.exe"),
        os.path.expandvars(r"%ProgramFiles%\Microsoft\Edge\Application\msedge.exe"),
        os.path.expandvars(r"%LocalAppData%\Microsoft\Edge\Application\msedge.exe")
    ]
    for ep in edge_paths:
        if os.path.exists(ep):
            try:
                subprocess.Popen([ep, f"--app={url}", "--name=WaveTube"])
                return
            except Exception:
                pass

    chrome_paths = [
        os.path.expandvars(r"%ProgramFiles%\Google\Chrome\Application\chrome.exe"),
        os.path.expandvars(r"%ProgramFiles(x86)%\Google\Chrome\Application\chrome.exe"),
        os.path.expandvars(r"%LocalAppData%\Google\Chrome\Application\chrome.exe")
    ]
    for cp in chrome_paths:
        if os.path.exists(cp):
            try:
                subprocess.Popen([cp, f"--app={url}", "--name=WaveTube"])
                return
            except Exception:
                pass

    webbrowser.open(url)

def main():
    global server_instance, PORT
    
    # Initialize SQLite tables & seeds
    init_db()

    # If WaveTube server is already alive and running on 8765, reuse it directly
    try:
        check_req = urllib.request.Request("http://127.0.0.1:8765/api/heartbeat")
        with urllib.request.urlopen(check_req, timeout=1.0) as check_resp:
            if check_resp.status == 200:
                launch_browser("http://127.0.0.1:8765/index.html")
                return
    except Exception:
        pass

    PORT = find_available_port(8765)
    server_address = ('127.0.0.1', PORT)
    server_instance = ThreadingHTTPServer(server_address, WaveTubeHandler)
    server_instance.daemon_threads = True
    try:
        server_instance.socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    except Exception:
        pass
    
    # Start watchdog thread
    threading.Thread(target=watchdog, daemon=True).start()
    
    # Launch browser window after small delay
    url = f"http://127.0.0.1:{PORT}/index.html"
    threading.Timer(0.3, launch_browser, args=[url]).start()
    
    try:
        server_instance.serve_forever()
    except Exception:
        pass
    finally:
        if server_instance:
            try:
                server_instance.server_close()
            except Exception:
                pass

if __name__ == '__main__':
    main()
