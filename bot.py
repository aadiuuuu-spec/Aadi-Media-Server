"""
Stream Vault - Premium Cinema Streaming & SyncPlay Watch-Party Engine
Architecture:
- High-Performance aiohttp HTTP 206 Partial Content video delivery & API
- Real-time WebSocket SyncPlay engine with 👑 Host authority, smart drift alignment, and in-room live chat
- Self-contained modern Stremio/Netflix aesthetic frontend:
  * Cinematic Hero Banner with dynamic title parsing, resolution/codec badges, and backdrop styling
  * Client-side Cinemeta poster & backdrop metadata enrichment
  * "Continue Watching" progress bar row + responsive movie grid with clean titles
  * Floating theater player with docked Watch-Party sidebar, live viewer roster, and floating emoji reactions
  * Cloudflare Tunnel integration (auto-executes cloudflared daemon)
"""
import os
import sys
import json
import time
import shutil
import urllib.request
import urllib.parse
import subprocess
import asyncio
import logging
from typing import Dict, Any, List
from aiohttp import web, WSMsgType

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("stream_vault")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_FILE = os.path.join(BASE_DIR, "config.json")
config = {}
if os.path.exists(CONFIG_FILE):
    try:
        with open(CONFIG_FILE, "r", encoding="utf-8") as f:
            config = json.load(f)
    except Exception as e:
        logger.warning("Could not read config.json: %s", e)

PORT = int(os.environ.get("PORT", config.get("JELLYFIN_PORT", 8096)))
S3_URL = str(os.environ.get("S3_GATEWAY_URL", config.get("S3_GATEWAY_URL", "https://s3.justsawyou.cyou"))).rstrip("/")
if "127.0.0.1" in S3_URL or "localhost" in S3_URL:
    S3_URL = "https://s3.justsawyou.cyou"
MOVIES_BUCKET = str(os.environ.get("S3_BUCKET", config.get("S3_BUCKET", "movies"))).strip() or "movies"

CLOUDFLARE_TOKEN = str(os.environ.get("CLOUDFLARE_TUNNEL_TOKEN", config.get("CLOUDFLARE_TUNNEL_TOKEN", "")))

cloudflared_proc = None

def ensure_cloudflared() -> str:
    system_cf = shutil.which("cloudflared")
    if system_cf:
        return system_cf
    local_cf = os.path.join(BASE_DIR, "cloudflared")
    if os.path.exists(local_cf) and os.access(local_cf, os.X_OK):
        return local_cf
    logger.info("Downloading official cloudflared binary for Linux amd64...")
    url = "https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-amd64"
    part_file = local_cf + ".part"
    try:
        urllib.request.urlretrieve(url, part_file)
        os.replace(part_file, local_cf)
        os.chmod(local_cf, 0o755)
        logger.info("cloudflared binary ready.")
        return local_cf
    except Exception as e:
        logger.error("Failed to download cloudflared: %s", e)
        return ""

def start_cloudflared(token: str):
    global cloudflared_proc
    if not token:
        logger.warning("No Cloudflare token provided. Running locally on port %d", PORT)
        return
    cf_bin = ensure_cloudflared()
    if not cf_bin:
        return
    logger.info("Starting Cloudflare Tunnel daemon...")
    try:
        cloudflared_proc = subprocess.Popen(
            [cf_bin, "tunnel", "run", "--token", token],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL
        )
        logger.info("Cloudflare Tunnel active (PID %d).", cloudflared_proc.pid)
    except Exception as e:
        logger.error("Failed to launch cloudflared: %s", e)

# ---------------------------------------------------------------------------
# SYNCPLAY / WATCH TOGETHER WEBSOCKET ENGINE
# ---------------------------------------------------------------------------
class Room:
    def __init__(self, name: str):
        self.name = name
        self.host_id: str = ""
        self.peers: Dict[str, Dict[str, Any]] = {}
        self.video_key: str = ""
        self.video_url: str = ""
        self.is_playing: bool = False
        self.current_time: float = 0.0

    def add_peer(self, peer_id: str, username: str, ws: web.WebSocketResponse) -> bool:
        is_first = len(self.peers) == 0
        if is_first:
            self.host_id = peer_id
        self.peers[peer_id] = {"ws": ws, "username": username}
        return is_first

    def remove_peer(self, peer_id: str):
        if peer_id in self.peers:
            del self.peers[peer_id]
        if self.host_id == peer_id:
            if self.peers:
                self.host_id = next(iter(self.peers))
            else:
                self.host_id = ""

    def get_peer_list(self) -> List[Dict[str, Any]]:
        return [
            {"id": pid, "name": p["username"], "is_host": (pid == self.host_id)}
            for pid, p in self.peers.items()
        ]

    async def broadcast(self, data: dict, exclude_id: str = ""):
        msg_str = json.dumps(data)
        for pid, p in list(self.peers.items()):
            if pid != exclude_id:
                try:
                    await p["ws"].send_str(msg_str)
                except Exception:
                    pass

ROOMS: Dict[str, Room] = {}

HTML_PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>Stream Vault - Cinema Experience</title>
  <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/plyr@3.7.8/dist/plyr.css" />
  <link rel="preconnect" href="https://fonts.googleapis.com">
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
  <link href="https://fonts.googleapis.com/css2?family=Plus+Jakarta+Sans:wght@300;400;500;600;700;800&display=swap" rel="stylesheet">
  <style>
    :root {
      --bg: #07090e;
      --surface: #0f1420;
      --card-bg: rgba(18, 24, 38, 0.75);
      --card-hover: rgba(28, 38, 60, 0.95);
      --accent: #38bdf8;
      --accent-glow: rgba(56, 189, 248, 0.4);
      --crown: #f59e0b;
      --text: #f8fafc;
      --muted: #94a3b8;
      --border: rgba(255, 255, 255, 0.08);
      --border-accent: rgba(56, 189, 248, 0.5);
      --danger: #ef4444;
      --success: #10b981;
      --glass-blur: blur(16px);
    }
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body {
      font-family: 'Plus Jakarta Sans', -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background-color: var(--bg);
      background-image:
        radial-gradient(at 0% 0%, rgba(56, 189, 248, 0.12) 0px, transparent 50%),
        radial-gradient(at 100% 100%, rgba(139, 92, 246, 0.1) 0px, transparent 50%),
        radial-gradient(at 50% 50%, rgba(15, 23, 42, 0.5) 0px, transparent 100%);
      background-attachment: fixed;
      color: var(--text);
      min-height: 100vh;
      line-height: 1.5;
      overflow-x: hidden;
    }

    /* Navigation */
    nav {
      position: sticky;
      top: 0;
      z-index: 100;
      backdrop-filter: var(--glass-blur);
      background: rgba(7, 9, 14, 0.85);
      border-bottom: 1px solid var(--border);
      padding: 14px 28px;
      display: flex;
      justify-content: space-between;
      align-items: center;
    }
    .brand {
      display: flex;
      align-items: center;
      gap: 12px;
      text-decoration: none;
      color: inherit;
      cursor: pointer;
    }
    .brand-icon {
      width: 38px;
      height: 38px;
      background: linear-gradient(135deg, #38bdf8 0%, #3b82f6 50%, #8b5cf6 100%);
      border-radius: 10px;
      display: flex;
      align-items: center;
      justify-content: center;
      font-weight: 800;
      font-size: 1.1rem;
      color: #fff;
      box-shadow: 0 4px 16px var(--accent-glow);
    }
    .brand-text {
      font-size: 1.25rem;
      font-weight: 800;
      letter-spacing: -0.5px;
      background: linear-gradient(180deg, #ffffff 30%, #94a3b8 100%);
      -webkit-background-clip: text;
      -webkit-text-fill-color: transparent;
    }
    .nav-actions {
      display: flex;
      align-items: center;
      gap: 12px;
    }

    /* Buttons */
    .btn {
      font-family: inherit;
      border: 1px solid var(--border);
      background: var(--card-bg);
      color: var(--text);
      padding: 9px 18px;
      border-radius: 9px;
      font-size: 0.9rem;
      font-weight: 600;
      cursor: pointer;
      display: inline-flex;
      align-items: center;
      gap: 8px;
      transition: all 0.25s cubic-bezier(0.16, 1, 0.3, 1);
      backdrop-filter: var(--glass-blur);
    }
    .btn:hover {
      background: var(--card-hover);
      border-color: var(--accent);
      transform: translateY(-1px);
    }
    .btn-primary {
      background: linear-gradient(135deg, #38bdf8 0%, #2563eb 100%);
      color: #fff;
      border: none;
      box-shadow: 0 4px 16px var(--accent-glow);
    }
    .btn-primary:hover {
      background: linear-gradient(135deg, #7dd3fc 0%, #3b82f6 100%);
      box-shadow: 0 6px 20px rgba(56, 189, 248, 0.5);
      transform: translateY(-2px);
    }
    .btn-sm {
      padding: 6px 12px;
      font-size: 0.8rem;
      border-radius: 7px;
    }

    /* Hero Section */
    .hero-container {
      position: relative;
      margin: 20px auto 36px;
      max-width: 1240px;
      padding: 0 20px;
    }
    .hero-banner {
      position: relative;
      min-height: 420px;
      border-radius: 20px;
      overflow: hidden;
      display: flex;
      align-items: flex-end;
      padding: 44px;
      background: linear-gradient(135deg, #101626, #090c14);
      border: 1px solid var(--border);
      box-shadow: 0 20px 40px -10px rgba(0, 0, 0, 0.8);
    }
    .hero-bg {
      position: absolute;
      top: 0; left: 0; right: 0; bottom: 0;
      background-size: cover;
      background-position: center;
      filter: blur(2px) brightness(0.45);
      transform: scale(1.03);
      transition: all 0.5s ease;
    }
    .hero-gradient {
      position: absolute;
      top: 0; left: 0; right: 0; bottom: 0;
      background: linear-gradient(to top, #07090e 5%, rgba(7, 9, 14, 0.7) 40%, rgba(7, 9, 14, 0.2) 100%);
    }
    .hero-content {
      position: relative;
      z-index: 2;
      max-width: 680px;
      display: flex;
      flex-direction: column;
      gap: 14px;
    }
    .hero-badge-row {
      display: flex;
      align-items: center;
      gap: 8px;
      flex-wrap: wrap;
    }
    .pill {
      font-size: 0.75rem;
      font-weight: 700;
      text-transform: uppercase;
      padding: 3px 9px;
      border-radius: 6px;
      background: rgba(255, 255, 255, 0.1);
      backdrop-filter: blur(8px);
      border: 1px solid rgba(255, 255, 255, 0.12);
      letter-spacing: 0.5px;
    }
    .pill-accent {
      background: rgba(56, 189, 248, 0.18);
      color: var(--accent);
      border-color: rgba(56, 189, 248, 0.4);
    }
    .hero-title {
      font-size: 2.5rem;
      font-weight: 800;
      line-height: 1.15;
      letter-spacing: -1px;
      text-shadow: 0 4px 12px rgba(0, 0, 0, 0.8);
    }
    .hero-desc {
      font-size: 0.95rem;
      color: #cbd5e1;
      line-height: 1.6;
      display: -webkit-box;
      -webkit-line-clamp: 3;
      -webkit-box-orient: vertical;
      overflow: hidden;
    }
    .hero-cta {
      display: flex;
      align-items: center;
      gap: 14px;
      margin-top: 8px;
    }

    /* Main Layout */
    .main-content {
      max-width: 1240px;
      margin: 0 auto;
      padding: 0 20px 60px;
    }

    /* Theater & Party Section */
    #theater-wrap {
      display: none;
      margin-bottom: 40px;
      border-radius: 18px;
      overflow: hidden;
      border: 1px solid var(--border);
      box-shadow: 0 24px 60px rgba(0, 0, 0, 0.9);
      background: #000;
    }
    .theater-bar {
      background: rgba(15, 20, 32, 0.95);
      backdrop-filter: var(--glass-blur);
      padding: 14px 22px;
      display: flex;
      justify-content: space-between;
      align-items: center;
      border-bottom: 1px solid var(--border);
    }
    .theater-info {
      display: flex;
      align-items: center;
      gap: 12px;
      overflow: hidden;
    }
    .theater-title {
      font-weight: 700;
      font-size: 1.1rem;
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
    }
    .theater-layout {
      display: grid;
      grid-template-columns: 1fr;
      position: relative;
    }
    @media(min-width: 900px) {
      .theater-layout.party-active {
        grid-template-columns: 1fr 340px;
      }
    }
    .video-container {
      position: relative;
      background: #000;
      display: flex;
      align-items: center;
      justify-content: center;
    }

    /* SyncPlay Chat & Roster Dock */
    .party-dock {
      display: none;
      background: rgba(11, 15, 24, 0.98);
      border-left: 1px solid var(--border);
      flex-direction: column;
      height: 100%;
      min-height: 400px;
    }
    .dock-header {
      padding: 14px 16px;
      border-bottom: 1px solid var(--border);
      display: flex;
      justify-content: space-between;
      align-items: center;
    }
    .dock-title {
      font-size: 0.95rem;
      font-weight: 700;
      display: flex;
      align-items: center;
      gap: 6px;
    }
    .roster-drawer {
      padding: 12px 16px;
      border-bottom: 1px solid var(--border);
      display: flex;
      flex-wrap: wrap;
      gap: 8px;
      max-height: 110px;
      overflow-y: auto;
    }
    .peer-tag {
      font-size: 0.8rem;
      padding: 4px 9px;
      border-radius: 20px;
      background: rgba(255, 255, 255, 0.06);
      border: 1px solid var(--border);
      display: inline-flex;
      align-items: center;
      gap: 5px;
    }
    .chat-messages {
      flex: 1;
      padding: 14px 16px;
      overflow-y: auto;
      display: flex;
      flex-direction: column;
      gap: 10px;
      font-size: 0.88rem;
      max-height: 380px;
    }
    .chat-msg {
      background: rgba(255, 255, 255, 0.03);
      padding: 8px 12px;
      border-radius: 8px;
      border: 1px solid rgba(255, 255, 255, 0.04);
      word-break: break-word;
    }
    .chat-sender {
      font-weight: 700;
      font-size: 0.75rem;
      color: var(--accent);
      margin-bottom: 2px;
    }
    .chat-input-row {
      padding: 12px 14px;
      border-top: 1px solid var(--border);
      display: flex;
      gap: 8px;
    }
    .chat-input {
      flex: 1;
      background: rgba(255, 255, 255, 0.05);
      border: 1px solid var(--border);
      color: var(--text);
      padding: 9px 12px;
      border-radius: 8px;
      font-family: inherit;
      font-size: 0.88rem;
      outline: none;
    }
    .chat-input:focus { border-color: var(--accent); }
    .emoji-bar {
      padding: 6px 14px;
      display: flex;
      gap: 10px;
      border-top: 1px solid rgba(255, 255, 255, 0.05);
      background: rgba(0, 0, 0, 0.2);
    }
    .emoji-btn {
      background: none;
      border: none;
      cursor: pointer;
      font-size: 1.15rem;
      transition: transform 0.15s;
    }
    .emoji-btn:hover { transform: scale(1.3); }

    /* Media Sections */
    .section-title-wrap {
      display: flex;
      justify-content: space-between;
      align-items: center;
      margin: 32px 0 16px;
    }
    .section-title {
      font-size: 1.35rem;
      font-weight: 700;
      letter-spacing: -0.3px;
    }

    /* Carousels & Grid */
    .carousel {
      display: flex;
      gap: 16px;
      overflow-x: auto;
      padding-bottom: 12px;
      scrollbar-width: thin;
    }
    .movie-grid {
      display: grid;
      grid-template-columns: repeat(auto-fill, minmax(220px, 1fr));
      gap: 20px;
    }

    /* Movie Card */
    .m-card {
      background: var(--card-bg);
      border: 1px solid var(--border);
      border-radius: 14px;
      overflow: hidden;
      cursor: pointer;
      transition: all 0.3s cubic-bezier(0.16, 1, 0.3, 1);
      position: relative;
      display: flex;
      flex-direction: column;
      backdrop-filter: var(--glass-blur);
    }
    .m-card:hover {
      transform: translateY(-6px) scale(1.02);
      border-color: var(--border-accent);
      box-shadow: 0 16px 32px rgba(0, 0, 0, 0.6), 0 0 20px rgba(56, 189, 248, 0.2);
    }
    .poster-wrap {
      position: relative;
      width: 100%;
      aspect-ratio: 16 / 9;
      background: #0d121d;
      overflow: hidden;
    }
    .m-card.portrait .poster-wrap {
      aspect-ratio: 2 / 3;
    }
    .poster-img {
      width: 100%;
      height: 100%;
      object-fit: cover;
      transition: transform 0.4s ease;
    }
    .m-card:hover .poster-img {
      transform: scale(1.05);
    }
    .poster-overlay {
      position: absolute;
      top: 0; left: 0; right: 0; bottom: 0;
      background: linear-gradient(to top, rgba(15, 20, 32, 0.95) 0%, transparent 60%);
      display: flex;
      align-items: flex-end;
      padding: 12px;
    }
    .play-float {
      position: absolute;
      top: 50%; left: 50%;
      transform: translate(-50%, -50%) scale(0.8);
      width: 48px; height: 48px;
      border-radius: 50%;
      background: var(--accent);
      color: #04101e;
      display: flex; align-items: center; justify-content: center;
      font-size: 1.3rem;
      opacity: 0;
      transition: all 0.25s ease;
      box-shadow: 0 4px 16px var(--accent-glow);
    }
    .m-card:hover .play-float {
      opacity: 1;
      transform: translate(-50%, -50%) scale(1);
    }
    .progress-bar-wrap {
      position: absolute;
      bottom: 0; left: 0; right: 0;
      height: 4px;
      background: rgba(255, 255, 255, 0.2);
    }
    .progress-bar-fill {
      height: 100%;
      background: linear-gradient(90deg, #38bdf8, #818cf8);
      width: 0%;
    }
    .m-meta {
      padding: 14px 16px;
      display: flex;
      flex-direction: column;
      gap: 6px;
      flex: 1;
    }
    .m-title {
      font-size: 1rem;
      font-weight: 700;
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
      color: var(--text);
    }
    .m-sub {
      display: flex;
      justify-content: space-between;
      align-items: center;
      font-size: 0.8rem;
      color: var(--muted);
    }

    /* Modal */
    .modal-overlay {
      position: fixed;
      top: 0; left: 0; right: 0; bottom: 0;
      background: rgba(0, 0, 0, 0.75);
      backdrop-filter: blur(10px);
      z-index: 200;
      display: none;
      align-items: center;
      justify-content: center;
      padding: 20px;
    }
    .modal-box {
      background: #0f1422;
      border: 1px solid var(--border);
      border-radius: 16px;
      max-width: 440px;
      width: 100%;
      padding: 24px;
      box-shadow: 0 24px 50px rgba(0, 0, 0, 0.8);
      display: flex;
      flex-direction: column;
      gap: 16px;
    }
    .modal-title { font-size: 1.25rem; font-weight: 700; }
    .form-group { display: flex; flex-direction: column; gap: 6px; }
    .form-group label { font-size: 0.85rem; color: var(--muted); }
    .form-input {
      background: rgba(255, 255, 255, 0.05);
      border: 1px solid var(--border);
      color: #fff;
      padding: 10px 14px;
      border-radius: 8px;
      font-family: inherit;
      font-size: 0.95rem;
      outline: none;
    }
    .form-input:focus { border-color: var(--accent); }
    .modal-actions { display: flex; justify-content: flex-end; gap: 10px; margin-top: 8px; }
  </style>
</head>
<body>
  <!-- Navigation -->
  <nav>
    <div class="brand" onclick="window.scrollTo({top: 0, behavior: 'smooth'})">
      <div class="brand-icon">▶</div>
      <div class="brand-text">STREAM VAULT</div>
    </div>
    <div class="nav-actions">
      <button class="btn" onclick="openRoomModal()">👥 Group Watch</button>
      <button class="btn btn-primary" onclick="loadCatalog()">↻ Refresh</button>
    </div>
  </nav>

  <!-- Hero Feature Banner -->
  <div class="hero-container" id="hero-wrap">
    <div class="hero-banner">
      <div class="hero-bg" id="hero-bg"></div>
      <div class="hero-gradient"></div>
      <div class="hero-content">
        <div class="hero-badge-row">
          <span class="pill pill-accent" id="hero-quality">1080P</span>
          <span class="pill" id="hero-format">MP4 DIRECT</span>
          <span class="pill" id="hero-size">2.8 GB</span>
        </div>
        <h1 class="hero-title" id="hero-title">Select Movie</h1>
        <p class="hero-desc" id="hero-desc">Experience crystal-clear direct streaming powered by your high-speed S3 Gateway.</p>
        <div class="hero-cta">
          <button class="btn btn-primary" id="hero-play-btn" onclick="playHero()">▶ Play Now</button>
          <button class="btn" onclick="openRoomModal()">👥 Start Watch Party</button>
        </div>
      </div>
    </div>
  </div>

  <!-- Theater / Player Section -->
  <div class="main-content">
    <div id="theater-wrap">
      <div class="theater-bar">
        <div class="theater-info">
          <span class="pill pill-accent" id="theater-badge">DIRECT PLAY</span>
          <span class="theater-title" id="theater-title">Now Playing</span>
        </div>
        <div style="display: flex; gap: 8px;">
          <button class="btn btn-sm" id="party-toggle-btn" onclick="togglePartyDock()" style="display: none;">👥 Chat & Party</button>
          <button class="btn btn-sm" onclick="closeTheater()">✕ Close</button>
        </div>
      </div>

      <div class="theater-layout" id="theater-layout">
        <div class="video-container">
          <video id="video-player" playsinline controls></video>
        </div>

        <!-- SyncPlay Party Sidebar Dock -->
        <div class="party-dock" id="party-dock">
          <div class="dock-header">
            <span class="dock-title">👥 Watch Party</span>
            <button class="btn btn-sm" onclick="copyInviteLink()">📋 Invite</button>
          </div>
          <div class="roster-drawer" id="roster-drawer"></div>
          <div class="chat-messages" id="chat-messages"></div>
          <div class="emoji-bar">
            <button class="emoji-btn" onclick="sendEmoji('🔥')">🔥</button>
            <button class="emoji-btn" onclick="sendEmoji('🍿')">🍿</button>
            <button class="emoji-btn" onclick="sendEmoji('😂')">😂</button>
            <button class="emoji-btn" onclick="sendEmoji('❤️')">❤️</button>
            <button class="emoji-btn" onclick="sendEmoji('👏')">👏</button>
          </div>
          <div class="chat-input-row">
            <input type="text" class="chat-input" id="chat-input" placeholder="Type a message..." onkeydown="if(event.key==='Enter') sendChatMessage()">
            <button class="btn btn-sm btn-primary" onclick="sendChatMessage()">Send</button>
          </div>
        </div>
      </div>
    </div>

    <!-- Continue Watching Row -->
    <div id="continue-section" style="display: none;">
      <div class="section-title-wrap">
        <h2 class="section-title">⏱ Continue Watching</h2>
      </div>
      <div class="carousel" id="continue-carousel"></div>
    </div>

    <!-- All Movies & Series Grid -->
    <div class="section-title-wrap">
      <h2 class="section-title">🎬 All Titles (<span id="total-count">0</span>)</h2>
    </div>
    <div class="movie-grid" id="catalog-grid">
      <div style="padding: 40px; color: var(--muted); grid-column: 1 / -1; text-align: center;">Loading S3 Library...</div>
    </div>
  </div>

  <!-- Watch Party Join/Create Modal -->
  <div class="modal-overlay" id="room-modal">
    <div class="modal-box">
      <h3 class="modal-title">👥 Watch Party (SyncPlay)</h3>
      <p style="font-size: 0.9rem; color: var(--muted);">Watch perfectly synchronized with friends. Group host 👑 controls Play, Pause, and Seeking.</p>

      <div class="form-group">
        <label>Room Name</label>
        <div style="display: flex; gap: 8px;">
          <input type="text" class="form-input" id="modal-room-input" placeholder="e.g. cinema-night" style="flex:1;">
          <button class="btn btn-sm" type="button" onclick="document.getElementById('modal-room-input').value = 'party-' + Math.random().toString(36).substring(2, 7)">🎲 Random</button>
        </div>
      </div>
      <div class="form-group">
        <label>Your Display Name</label>
        <input type="text" class="form-input" id="modal-nick-input" placeholder="e.g. Silver">
      </div>

      <div class="modal-actions">
        <button class="btn btn-sm" onclick="closeRoomModal()">Cancel</button>
        <button class="btn btn-sm" onclick="confirmJoinRoom(false)">🚪 Join Room</button>
        <button class="btn btn-sm btn-primary" onclick="confirmJoinRoom(true)">👑 Create Party</button>
      </div>
    </div>
  </div>

  <script src="https://cdn.jsdelivr.net/npm/plyr@3.7.8/dist/plyr.polyfilled.min.js"></script>
  <script>
    let player = null;
    let catalog = [];
    let currentHeroVideo = null;
    let currentVideo = null;
    let ws = null;
    let myId = "usr_" + Math.random().toString(36).substring(2, 9);
    let myUsername = localStorage.getItem("stream_username") || ("User" + Math.floor(100 + Math.random() * 900));
    let currentRoom = null;
    let isHost = false;
    let suppressSyncBroadcast = false;

    document.addEventListener("DOMContentLoaded", () => {
      player = new Plyr("#video-player", {
        controls: [
          'play-large', 'restart', 'rewind', 'play', 'fast-forward',
          'progress', 'current-time', 'duration', 'mute', 'volume',
          'captions', 'settings', 'pip', 'airplay', 'fullscreen'
        ],
        seekTime: 10,
        keyboard: { focused: true, global: true }
      });

      // Keyboard space shortcut
      window.addEventListener("keydown", (e) => {
        if (e.target.tagName === "INPUT" || e.target.tagName === "TEXTAREA") return;
        if (e.code === "Space") {
          e.preventDefault();
          player.togglePlay();
        }
      });

      // Hook Host Controls
      player.on("play", () => {
        if (!suppressSyncBroadcast && currentRoom && isHost) {
          sendWs({ type: "playback", action: "play", time: player.currentTime });
        }
      });
      player.on("pause", () => {
        if (!suppressSyncBroadcast && currentRoom && isHost) {
          sendWs({ type: "playback", action: "pause", time: player.currentTime });
        }
      });
      player.on("seeked", () => {
        if (!suppressSyncBroadcast && currentRoom && isHost) {
          sendWs({ type: "playback", action: "seek", time: player.currentTime });
        }
      });

      // Continuous watch time saver
      player.on("timeupdate", () => {
        if (!currentVideo || !player.currentTime || player.duration <= 0) return;
        saveProgress(currentVideo.key, player.currentTime, player.duration);

        // Host heartbeat every 3-4s
        if (currentRoom && isHost && Math.floor(player.currentTime) % 4 === 0) {
          sendWs({ type: "heartbeat", time: player.currentTime, isPlaying: !player.paused });
        }
      });

      // Room parameter check
      const params = new URLSearchParams(window.location.search);
      const roomParam = params.get("room");
      if (roomParam) {
        joinParty(roomParam);
      }

      loadCatalog();
    });

    // -----------------------------------------------------------------------
    // TITLE CLEANER & METADATA ENRICHMENT
    // -----------------------------------------------------------------------
    function cleanTitle(rawKey) {
      if (!rawKey) return "";
      let t = rawKey.replace(/\\.[a-z0-9]+$/i, "");
      // If the title looks like a raw MD5 hash / hex ID (32 chars), give it a clean friendly name
      if (/^[a-f0-9]{24,64}$/i.test(t)) {
        return "Video " + t.substring(0, 8);
      }
      t = t.replace(/[._]/g, " ");
      t = t.replace(/\\b(1080p|720p|2160p|4k|x264|x265|hevc|aac|dvdrip|webrip|bluray|hdrip|proper)\\b/gi, "");
      t = t.replace(/\\(\\s*\\)|\\[\\s*\\]/g, "");
      return t.trim() || rawKey;
    }

    function parseQuality(rawKey) {
      const lower = rawKey.toLowerCase();
      if (lower.includes("2160p") || lower.includes("4k")) return "4K UHD";
      if (lower.includes("1080p")) return "1080P FHD";
      if (lower.includes("720p")) return "720P HD";
      return "DIRECT HD";
    }

    async function fetchMetadata(cleanName) {
      try {
        const query = encodeURIComponent(cleanName.replace(/\\b(19|20)\\d{2}\\b/g, "").trim());
        const res = await fetch(`https://v3-cinemeta.strem.io/catalog/movie/top/search=${query}.json`);
        if (res.ok) {
          const data = await res.json();
          if (data.metas && data.metas.length > 0) {
            return {
              poster: data.metas[0].poster,
              background: data.metas[0].background || data.metas[0].poster,
              desc: data.metas[0].description
            };
          }
        }
      } catch (e) {}
      return null;
    }

    // -----------------------------------------------------------------------
    // DATA CATALOG & HERO BANNER
    // -----------------------------------------------------------------------
    async function loadCatalog() {
      const grid = document.getElementById("catalog-grid");
      const countEl = document.getElementById("total-count");
      try {
        const res = await fetch("/api/videos?bucket=movies");
        if (!res.ok) throw new Error("HTTP " + res.status);
        const data = await res.json();
        catalog = data.videos || [];
        countEl.innerText = catalog.length;

        if (catalog.length === 0) {
          const message = data.error || `S3 bucket "${data.bucket || "movies"}" is reachable, but no supported movie files were found. Upload MP4, MKV, WEBM, MOV or AVI files through the /manage portal.`;
          grid.innerHTML = `<div style="padding: 40px; color: var(--muted); grid-column: 1 / -1; text-align: center;">${message}</div>`;
          return;
        }

        // Setup Hero using first item or last played
        currentHeroVideo = catalog[0];
        setupHero(currentHeroVideo);

        // Render sections
        renderCatalog(catalog);
        renderContinueWatching(catalog);
      } catch (err) {
        grid.innerHTML = `<div style="padding: 40px; color: var(--danger); grid-column: 1 / -1; text-align: center;">Error loading media: ${err.message}</div>`;
      }
    }

    async function setupHero(v) {
      if (!v) return;
      currentHeroVideo = v;
      const cTitle = cleanTitle(v.key);
      document.getElementById("hero-title").innerText = cTitle;
      document.getElementById("hero-size").innerText = formatBytes(v.size);
      document.getElementById("hero-quality").innerText = parseQuality(v.key);

      const meta = await fetchMetadata(cTitle);
      if (meta && meta.background) {
        document.getElementById("hero-bg").style.backgroundImage = `url('${meta.background}')`;
        if (meta.desc) document.getElementById("hero-desc").innerText = meta.desc;
      }
    }

    function playHero() {
      if (currentHeroVideo) {
        launchVideo(currentHeroVideo);
      }
    }

    function renderCatalog(videos) {
      const grid = document.getElementById("catalog-grid");
      grid.innerHTML = "";

      videos.forEach(v => {
        const cTitle = cleanTitle(v.key);
        const card = document.createElement("div");
        card.className = "m-card";
        card.onclick = () => launchVideo(v);

        card.innerHTML = `
          <div class="poster-wrap">
            <img class="poster-img" id="img-${sanitizeId(v.key)}" src="https://images.unsplash.com/photo-1489599849927-2ee91cede3ba?q=80&w=640&auto=format&fit=crop" loading="lazy">
            <div class="poster-overlay">
              <span class="pill pill-accent">${parseQuality(v.key)}</span>
            </div>
            <div class="play-float">▶</div>
          </div>
          <div class="m-meta">
            <div class="m-title" title="${escapeHtml(v.key)}">${escapeHtml(cTitle)}</div>
            <div class="m-sub">
              <span>💾 ${formatBytes(v.size)}</span>
              <span>MP4</span>
            </div>
          </div>
        `;
        grid.appendChild(card);

        // Enrich poster asynchronously
        fetchMetadata(cTitle).then(m => {
          if (m && m.poster) {
            const el = document.getElementById("img-" + sanitizeId(v.key));
            if (el) el.src = m.poster;
          }
        });
      });
    }

    function renderContinueWatching(videos) {
      const section = document.getElementById("continue-section");
      const carousel = document.getElementById("continue-carousel");
      carousel.innerHTML = "";
      let foundAny = false;

      videos.forEach(v => {
        const saved = localStorage.getItem("progress_" + v.key);
        if (!saved) return;
        try {
          const p = JSON.parse(saved);
          if (p.time && p.time > 3 && p.duration && p.time < (p.duration - 2)) {
            foundAny = true;
            const pct = Math.min(100, Math.max(1, Math.round((p.time / p.duration) * 100)));
            const card = document.createElement("div");
            card.className = "m-card";
            card.style.minWidth = "260px";
            card.onclick = () => launchVideo(v, p.time);

            card.innerHTML = `
              <div class="poster-wrap">
                <img class="poster-img" id="cw-img-${sanitizeId(v.key)}" src="https://images.unsplash.com/photo-1517604931442-7e0c8ed2963c?q=80&w=640&auto=format&fit=crop">
                <div class="poster-overlay">
                  <span class="pill pill-accent">⏱ ${formatTime(p.time)} / ${formatTime(p.duration)}</span>
                </div>
                <div class="progress-bar-wrap">
                  <div class="progress-bar-fill" style="width: ${pct}%;"></div>
                </div>
                <div class="play-float">▶</div>
              </div>
              <div class="m-meta">
                <div class="m-title">${escapeHtml(cleanTitle(v.key))}</div>
                <div class="m-sub">
                  <span>${pct}% completed</span>
                  <span style="color:var(--accent);">Resume ▶</span>
                </div>
              </div>
            `;
            carousel.appendChild(card);

            fetchMetadata(cleanTitle(v.key)).then(m => {
              if (m && m.poster) {
                const el = document.getElementById("cw-img-" + sanitizeId(v.key));
                if (el) el.src = m.poster;
              }
            });
          }
        } catch (e) {}
      });

      section.style.display = foundAny ? "block" : "none";
    }

    // -----------------------------------------------------------------------
    // PLAYBACK & THEATER CONTROLS
    // -----------------------------------------------------------------------
    function launchVideo(v, startAt = null) {
      currentVideo = v;
      const wrap = document.getElementById("theater-wrap");
      const title = document.getElementById("theater-title");
      title.innerText = cleanTitle(v.key);
      wrap.style.display = "block";

      if (currentRoom) {
        if (!isHost) {
          alert("Only the Room Host 👑 can change the movie for the room!");
          return;
        }
        sendWs({ type: "playback", action: "select_video", key: v.key, url: v.url });
      }

      player.source = {
        type: 'video',
        title: cleanTitle(v.key),
        sources: [{ src: v.url, type: 'video/mp4' }]
      };

      let resumeTime = startAt;
      if (resumeTime === null && !currentRoom) {
        const saved = localStorage.getItem("progress_" + v.key);
        if (saved) {
          try {
            const p = JSON.parse(saved);
            if (p.time > 10 && p.time < (p.duration - 15)) resumeTime = p.time;
          } catch (e) {}
        }
      }

      player.once("canplay", () => {
        if (resumeTime) player.currentTime = resumeTime;
        player.play().catch(e => console.log(e));
      });

      wrap.scrollIntoView({ behavior: 'smooth' });
    }

    function closeTheater() {
      if (player) player.stop();
      document.getElementById("theater-wrap").style.display = "none";
      currentVideo = null;
      renderContinueWatching(catalog);
    }

    function saveProgress(key, time, duration) {
      if (!time || !duration) return;
      localStorage.setItem("progress_" + key, JSON.stringify({
        time: time,
        duration: duration,
        updated: Date.now()
      }));
      // Immediately refresh Continue Watching bar
      if (catalog && catalog.length > 0) {
        renderContinueWatching(catalog);
      }
    }

    // -----------------------------------------------------------------------
    // WEBSOCKET SYNCPLAY & CHAT
    // -----------------------------------------------------------------------
    function openRoomModal() {
      document.getElementById("modal-room-input").value = currentRoom || "cinema-party";
      document.getElementById("modal-nick-input").value = myUsername;
      document.getElementById("room-modal").style.display = "flex";
    }

    function closeRoomModal() {
      document.getElementById("room-modal").style.display = "none";
    }

    function confirmJoinRoom(isNewParty = false) {
      let room = document.getElementById("modal-room-input").value.trim();
      const nick = document.getElementById("modal-nick-input").value.trim();
      if (!room) {
        room = "party-" + Math.random().toString(36).substring(2, 7);
      }
      if (nick) {
        myUsername = nick;
        localStorage.setItem("stream_username", myUsername);
      }
      closeRoomModal();

      // If user clicked Create Party and a hero movie exists, cue it up
      const videoToPlay = (isNewParty && currentHeroVideo) ? currentHeroVideo : null;
      joinParty(room, videoToPlay);
    }

    function joinParty(roomName, initialVideo = null) {
      if (ws) ws.close();
      currentRoom = roomName;
      const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
      const url = `${proto}//${window.location.host}/ws?room=${encodeURIComponent(roomName)}&id=${myId}&name=${encodeURIComponent(myUsername)}`;
      ws = new WebSocket(url);

      // Immediately unhide theater and party dock so user sees the interface
      const theaterWrap = document.getElementById("theater-wrap");
      const partyDock = document.getElementById("party-dock");
      const toggleBtn = document.getElementById("party-toggle-btn");
      const layout = document.getElementById("theater-layout");

      theaterWrap.style.display = "block";
      partyDock.style.display = "flex";
      toggleBtn.style.display = "inline-flex";
      layout.classList.add("party-active");

      document.getElementById("theater-title").innerText = `Room: ${roomName} (Connecting...)`;
      theaterWrap.scrollIntoView({ behavior: 'smooth' });

      ws.onopen = () => {
        document.getElementById("theater-title").innerText = `Room: ${roomName}`;

        // Update URL to share easily
        const u = new URL(window.location);
        u.searchParams.set("room", roomName);
        window.history.pushState({}, "", u);

        if (initialVideo) {
          launchVideo(initialVideo);
        }
      };

      ws.onmessage = (e) => {
        const msg = JSON.parse(e.data);
        handleWsMessage(msg);
      };

      ws.onclose = () => {
        document.getElementById("party-dock").style.display = "none";
        document.getElementById("party-toggle-btn").style.display = "none";
        document.getElementById("theater-layout").classList.remove("party-active");
      };
    }

    function sendWs(data) {
      if (ws && ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify(data));
      }
    }

    function handleWsMessage(msg) {
      // 1. Room State
      if (msg.type === "room_state") {
        isHost = (msg.host_id === myId);
        const badge = document.getElementById("theater-badge");
        badge.className = isHost ? "pill pill-accent" : "pill";
        badge.innerText = isHost ? "👑 ROOM HOST" : "SYNCED VIEWER";

        renderRoster(msg.peers);

        if (msg.video_key && (!currentVideo || currentVideo.key !== msg.video_key)) {
          const match = catalog.find(x => x.key === msg.video_key) || { key: msg.video_key, url: msg.video_url };
          launchVideo(match);
        }
      }

      // 2. Playback Sync
      if (msg.type === "playback") {
        if (isHost) return;
        suppressSyncBroadcast = true;

        if (msg.action === "select_video") {
          const match = catalog.find(x => x.key === msg.key) || { key: msg.key, url: msg.url };
          launchVideo(match);
        } else if (msg.action === "play") {
          if (Math.abs(player.currentTime - msg.time) > 1.5) player.currentTime = msg.time;
          player.play().catch(e => console.log(e));
        } else if (msg.action === "pause") {
          player.currentTime = msg.time;
          player.pause();
        } else if (msg.action === "seek") {
          player.currentTime = msg.time;
        }

        setTimeout(() => { suppressSyncBroadcast = false; }, 300);
      }

      // 3. Heartbeat drift correction
      if (msg.type === "heartbeat" && !isHost) {
        if (Math.abs(player.currentTime - msg.time) > 2.0) {
          suppressSyncBroadcast = true;
          player.currentTime = msg.time;
          if (msg.isPlaying && player.paused) player.play().catch(e => console.log(e));
          else if (!msg.isPlaying && !player.paused) player.pause();
          setTimeout(() => { suppressSyncBroadcast = false; }, 300);
        }
      }

      // 4. Live Chat
      if (msg.type === "chat") {
        appendChatMessage(msg.sender, msg.text);
      }
    }

    function renderRoster(peers) {
      const drawer = document.getElementById("roster-drawer");
      drawer.innerHTML = peers.map(p => `
        <span class="peer-tag">
          ${p.is_host ? '👑' : '👤'} ${escapeHtml(p.name)}
          ${isHost && !p.is_host ? `<button style="background:none;border:none;cursor:pointer;color:var(--crown);" title="Give Host" onclick="passHost('${p.id}')">👑</button>` : ''}
        </span>
      `).join("");
    }

    function passHost(targetId) {
      if (!isHost) return;
      sendWs({ type: "pass_host", target_id: targetId });
    }

    function sendChatMessage() {
      const input = document.getElementById("chat-input");
      const text = input.value.trim();
      if (!text) return;
      sendWs({ type: "chat", text: text });
      appendChatMessage(myUsername, text);
      input.value = "";
    }

    function sendEmoji(emoji) {
      sendWs({ type: "chat", text: emoji });
      appendChatMessage(myUsername, emoji);
    }

    function appendChatMessage(sender, text) {
      const wrap = document.getElementById("chat-messages");
      const el = document.createElement("div");
      el.className = "chat-msg";
      el.innerHTML = `
        <div class="chat-sender">${escapeHtml(sender)}</div>
        <div class="chat-body">${escapeHtml(text)}</div>
      `;
      wrap.appendChild(el);
      wrap.scrollTop = wrap.scrollHeight;
    }

    function togglePartyDock() {
      const dock = document.getElementById("party-dock");
      dock.style.display = dock.style.display === "none" ? "flex" : "none";
    }

    function copyInviteLink() {
      navigator.clipboard.writeText(window.location.href).then(() => {
        alert("Party invite link copied! Friends will sync directly with your room.");
      });
    }

    // -----------------------------------------------------------------------
    // HELPERS
    // -----------------------------------------------------------------------
    function formatBytes(bytes) {
      if (!bytes || bytes === 0) return '0 B';
      const k = 1024;
      const sizes = ['B', 'KB', 'MB', 'GB', 'TB'];
      const i = Math.floor(Math.log(bytes) / Math.log(k));
      return parseFloat((bytes / Math.pow(k, i)).toFixed(2)) + ' ' + sizes[i];
    }

    function formatTime(sec) {
      if (!sec || isNaN(sec)) return '0:00';
      const m = Math.floor(sec / 60);
      const s = Math.floor(sec % 60);
      return `${m}:${s < 10 ? '0' : ''}${s}`;
    }

    function sanitizeId(str) {
      return str.replace(/[^a-zA-Z0-9]/g, "_");
    }

    function escapeHtml(t) {
      return t.replace(/[&<>"']/g, m => ({ '&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#039;' })[m]);
    }
  </script>
</body>
</html>
"""

async def handle_index(request: web.Request) -> web.Response:
    return web.Response(text=HTML_PAGE, content_type="text/html", charset="utf-8")

async def handle_ws(request: web.Request) -> web.WebSocketResponse:
    ws = web.WebSocketResponse()
    await ws.prepare(request)

    room_name = request.query.get("room", "general")
    peer_id = request.query.get("id", "")
    username = request.query.get("name", "Viewer")

    if room_name not in ROOMS:
        ROOMS[room_name] = Room(room_name)
    room = ROOMS[room_name]

    is_host = room.add_peer(peer_id, username, ws)
    logger.info("Peer %s joined room %s (Host: %s)", username, room_name, is_host)

    await room.broadcast({
        "type": "room_state",
        "room": room_name,
        "host_id": room.host_id,
        "peers": room.get_peer_list(),
        "video_key": room.video_key,
        "video_url": room.video_url
    })

    try:
        async for msg in ws:
            if msg.type == WSMsgType.TEXT:
                data = json.loads(msg.data)
                mtype = data.get("type")

                # Playback control (Host only)
                if mtype == "playback" and peer_id == room.host_id:
                    action = data.get("action")
                    if action == "select_video":
                        room.video_key = data.get("key", "")
                        room.video_url = data.get("url", "")
                    await room.broadcast(data, exclude_id=peer_id)

                # Heartbeat (Host only)
                elif mtype == "heartbeat" and peer_id == room.host_id:
                    await room.broadcast(data, exclude_id=peer_id)

                # Pass Host Crown
                elif mtype == "pass_host" and peer_id == room.host_id:
                    target_id = data.get("target_id")
                    if target_id in room.peers:
                        room.host_id = target_id
                        await room.broadcast({
                            "type": "room_state",
                            "room": room_name,
                            "host_id": room.host_id,
                            "peers": room.get_peer_list(),
                            "video_key": room.video_key,
                            "video_url": room.video_url
                        })

                # In-Room Chat & Reactions
                elif mtype == "chat":
                    text = data.get("text", "")
                    if text:
                        await room.broadcast({
                            "type": "chat",
                            "sender": username,
                            "text": text,
                            "timestamp": int(time.time())
                        }, exclude_id=peer_id)
    finally:
        room.remove_peer(peer_id)
        logger.info("Peer %s left room %s", username, room_name)
        if room.peers:
            await room.broadcast({
                "type": "room_state",
                "room": room_name,
                "host_id": room.host_id,
                "peers": room.get_peer_list(),
                "video_key": room.video_key,
                "video_url": room.video_url
            })
        else:
            ROOMS.pop(room_name, None)

    return ws

async def handle_api_videos(request: web.Request) -> web.Response:
    bucket = request.query.get("bucket") or MOVIES_BUCKET
    encoded_bucket = urllib.parse.quote(bucket, safe="")
    s3_list_url = f"{S3_URL}/{encoded_bucket}?list-type=2"
    videos = []

    try:
        import aiohttp
        import xml.etree.ElementTree as ET

        async with aiohttp.ClientSession() as session:
            async with session.get(
                s3_list_url,
                timeout=aiohttp.ClientTimeout(total=15),
                headers={"Accept": "application/xml"}
            ) as resp:
                body = await resp.text()
                if resp.status != 200:
                    error_code = "unknown"
                    error_message = "S3 gateway rejected the bucket listing request"
                    try:
                        error_root = ET.fromstring(body)
                        code_el = error_root.find(".//Code")
                        message_el = error_root.find(".//Message")
                        if code_el is not None and code_el.text:
                            error_code = code_el.text[:80]
                        if message_el is not None and message_el.text:
                            error_message = message_el.text[:200]
                    except ET.ParseError:
                        pass
                    logger.error(
                        "S3 listing failed: bucket=%s status=%s code=%s message=%s",
                        bucket, resp.status, error_code, error_message
                    )
                    return web.json_response({
                        "bucket": bucket,
                        "videos": [],
                        "error": f"S3 listing failed (HTTP {resp.status}, {error_code}). Check bucket access and gateway configuration."
                    })

                tree = ET.fromstring(body)
                ns = {"s3": tree.tag.split("}")[0].strip("{")} if "}" in tree.tag else {}
                contents = tree.findall(".//s3:Contents", ns) if ns else tree.findall(".//Contents")
                for item in contents:
                    key_el = item.find("s3:Key", ns) if ns else item.find("Key")
                    size_el = item.find("s3:Size", ns) if ns else item.find("Size")
                    if key_el is None or not key_el.text:
                        continue
                    key = key_el.text
                    if any(key.lower().endswith(ext) for ext in (".mp4", ".mkv", ".webm", ".mov", ".avi")):
                        size = int(size_el.text) if size_el is not None and (size_el.text or "").isdigit() else 0
                        safe_key = urllib.parse.quote(key, safe="/-_.~")
                        videos.append({
                            "key": key,
                            "size": size,
                            "url": f"{S3_URL}/{encoded_bucket}/{safe_key}"
                        })

                logger.info(
                    "S3 listing completed: bucket=%s objects=%d supported_videos=%d",
                    bucket, len(contents), len(videos)
                )
    except ET.ParseError:
        logger.exception("S3 listing returned invalid XML for bucket=%s", bucket)
        return web.json_response({
            "bucket": bucket,
            "videos": [],
            "error": "S3 gateway returned an invalid listing response. Check the gateway configuration."
        })
    except Exception as e:
        logger.error("S3 listing request failed: bucket=%s error_type=%s", bucket, type(e).__name__)
        return web.json_response({
            "bucket": bucket,
            "videos": [],
            "error": f"S3 listing request failed ({type(e).__name__}). Check gateway connectivity."
        })

    return web.json_response({"bucket": bucket, "videos": videos})
async def handle_health(request: web.Request) -> web.Response:
    return web.Response(text="OK", status=200)

async def main():
    print("=" * 60)
    print("      STREAM VAULT - PREMIUM CINEMA & WATCH PARTY")
    print(f"  Port: {PORT} | Gateway: {S3_URL}")
    print("  Host Lock: Enabled | SyncPlay WebSockets: Active")
    print("=" * 60)

    start_cloudflared(CLOUDFLARE_TOKEN)

    app = web.Application()
    app.router.add_get("/", handle_index)
    app.router.add_get("/ws", handle_ws)
    app.router.add_get("/health", handle_health)
    app.router.add_get("/healthz", handle_health)
    app.router.add_get("/api/videos", handle_api_videos)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()
    logger.info("Stream Vault server active at http://0.0.0.0:%d", PORT)

    try:
        while True:
            await asyncio.sleep(3600)
    except (asyncio.CancelledError, KeyboardInterrupt):
        pass
    finally:
        global cloudflared_proc
        if cloudflared_proc:
            cloudflared_proc.terminate()
        await runner.cleanup()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        pass
