# ==========================================================
# Copyright (c) 2026 ArtistBots
# All Rights Reserved.
#
# Project      : ArtistBots API Telegram Music Bot
# Powered By   : Artist
# Type         : API Based Telegram Music Bot
#
# Bot          : @snehapibot
# Channel      : https://t.me/Snehbots
# GitHub       : https://github.com/elevenyts/ArtistMusic
#
# Unauthorized copying, modification, or redistribution
# of this source code without permission is prohibited.
# ==========================================================

import os
import re
import glob
import time
import yt_dlp
import random
import uuid
import asyncio
from urllib.parse import urlencode, urljoin
import aiohttp
from dataclasses import replace
from pathlib import Path
from typing import Optional, Union

from pyrogram import enums, types
from py_yt import Playlist, VideosSearch
from ArtistMusic import config, logger, app, db
from ArtistMusic.helpers import Track, utils
from ArtistMusic.core import tgstream


class YouTube:
    def __init__(self):
        """Initialize YouTube handler with configuration and caching."""
        self.base = "https://www.youtube.com/watch?v="
        self.cookies = []
        self.checked = False
        self.warned = False

        # Get API configuration from config
        self.api_url = config.SNEHBOTS_API_URL
        self.snehbots_key = config.SNEHBOTS_KEY
        self.enable_api = config.ENABLE_API
        self.enable_cookies_fallback = config.ENABLE_COOKIES_FALLBACK
        self.api_timeout = config.API_TIMEOUT
        self.api_stream_timeout = config.API_STREAM_TIMEOUT

        # Same (video_id, video) ke parallel downloads ko ek hi task se serve karne ke liye
        self._inflight: dict[tuple[str, bool], asyncio.Future] = {}

        # Jin video ids ka download API ke Telegram (t.me) link se hua (log me "Snehbots" tag ke liye)
        self._api_tg_ids: set[str] = set()

        # Regular expression to match YouTube URLs
        self.regex = re.compile(
            r"(https?://)?(www\.|m\.|music\.)?"
            r"(youtube\.com/(watch\?v=|shorts/|live/|embed/|playlist\?list=)|youtu\.be/)"
            r"([A-Za-z0-9_-]{11}|PL[A-Za-z0-9_-]+)([&?][^\s]*)?"
        )

        # Cache search results (10 minute TTL)
        self.search_cache = {}
        self._download_semaphore = asyncio.Semaphore(5)
        self._max_video_height = config.VIDEO_MAX_HEIGHT

        # Log configuration
        logger.info("=" * 50)
        logger.info("📹 YouTube Handler Initialized")
        logger.info(f"🎵 API Priority: {'ENABLED' if self.enable_api else 'DISABLED'}")
        if self.enable_api:
            logger.info(f"🔗 API URL: {self.api_url}")
            if self.snehbots_key:
                masked_key = self.snehbots_key[:8] + "..." if len(self.snehbots_key) > 8 else "***"
                logger.info(f"🔑 API Key: {masked_key}")
            else:
                logger.warning("⚠️ No API Key configured!")
        logger.info(f"🍪 Cookies Fallback: {'ENABLED' if self.enable_cookies_fallback else 'DISABLED'}")
        logger.info("=" * 50)

    # ───────────── bad-file detection / cleanup (touches ONLY the given video's files) ─────────────
    _MEDIA_EXTS = {".mp3", ".mp4", ".m4a", ".webm", ".opus", ".ogg", ".wav", ".flac", ".mkv", ".mov"}

    @staticmethod
    def is_yt_id(value) -> bool:
        """YouTube ids are exactly 11 chars; protects Telegram-uploaded files from being touched."""
        import re as _re
        return bool(value) and bool(_re.fullmatch(r"[A-Za-z0-9_-]{11}", str(value)))

    @staticmethod
    def is_bad_media_file(path: str) -> bool:
        """True when the file is clearly NOT media: empty/tiny, or a JSON/HTML/text error body."""
        try:
            if os.path.getsize(path) < 1024:
                return True
            with open(path, "rb") as f:
                head = f.read(512).lstrip()
        except OSError:
            return False
        return head[:1] in (b"{", b"[", b"<") or head[:5].lower() in (b"error", b"<!doc")

    async def purge_bad_download(self, video_id: str, video: bool = False, force: bool = False) -> list:
        """Delete this video's broken file(s) so they get downloaded again.

        force=False -> remove only files that sniff as non-media (valid cached songs stay untouched).
        force=True  -> player (ffmpeg) rejected the file, so remove it.
        """
        removed = []
        if not self.is_yt_id(video_id):
            return removed
        for path in glob.glob(f"downloads/{glob.escape(video_id)}.*"):
            if os.path.isdir(path) or Path(path).suffix.lower() not in self._MEDIA_EXTS:
                continue
            if force or self.is_bad_media_file(path):
                try:
                    os.remove(path)
                    removed.append(path)
                    logger.warning(f"🗑️ Removed broken cached file: {path}")
                except OSError as e:
                    logger.warning(f"Could not remove {path}: {e}")
        if force:
            tgstream.drop(video_id)
        return removed

    # ───────────── format detection (m4a / mp3 / mp4 / webm / ... kuch bhi ho sakta hai) ─────────────
    _VIDEO_EXTS = {".mp4", ".mkv", ".webm", ".mov"}
    _AUDIO_EXTS = {".m4a", ".mp3", ".opus", ".ogg", ".wav", ".flac", ".aac", ".webm"}
    _CONTAINER_EXTS = {".mp4", ".mkv", ".mov"}   # /play inhe audio ke liye bhi use kar sakta hai
    _MIME_EXT = {
        "audio/mp4": ".m4a", "audio/x-m4a": ".m4a", "audio/m4a": ".m4a", "audio/aac": ".aac",
        "audio/mpeg": ".mp3", "audio/mp3": ".mp3",
        "audio/ogg": ".ogg", "audio/opus": ".opus", "application/ogg": ".ogg",
        "audio/webm": ".webm", "video/webm": ".webm",
        "audio/wav": ".wav", "audio/x-wav": ".wav", "audio/wave": ".wav",
        "audio/flac": ".flac", "audio/x-flac": ".flac",
        "video/mp4": ".mp4", "video/x-matroska": ".mkv", "video/quicktime": ".mov",
    }

    @staticmethod
    def _sniff_ext(path: str) -> Optional[str]:
        """File ke andar ke bytes dekh kar real extension batata hai (naam/header pe bharosa nahi)."""
        try:
            with open(path, "rb") as f:
                head = f.read(4096)
        except OSError:
            return None
        if len(head) < 12:
            return None
        if head[4:8] == b"ftyp":
            brand = head[8:12]
            if brand in (b"M4A ", b"M4B ", b"M4P "):
                return ".m4a"
            return ".mov" if brand == b"qt  " else ".mp4"
        if head[:4] == b"\x1a\x45\xdf\xa3":
            return ".webm" if b"webm" in head[:64] else ".mkv"
        if head[:4] == b"OggS":
            return ".opus" if b"OpusHead" in head[:128] else ".ogg"
        if head[:4] == b"fLaC":
            return ".flac"
        if head[:4] == b"RIFF" and head[8:12] == b"WAVE":
            return ".wav"
        if head[:3] == b"ID3":
            return ".mp3"
        if head[0] == 0xFF and (head[1] & 0xF6) == 0xF0:
            return ".aac"
        if head[0] == 0xFF and (head[1] & 0xE0) == 0xE0:
            return ".mp3"
        return None

    def _ext_from_name(self, name, video: bool = False) -> Optional[str]:
        """API ke `filename` (ya header) ka extension, agar /play ya /vplay ke liye valid ho."""
        ext = Path(str(name or "").strip().strip('"')).suffix.lower()
        allowed = self._VIDEO_EXTS if video else (self._AUDIO_EXTS | self._CONTAINER_EXTS)
        return ext if ext in allowed else None

    def _detect_ext(self, path: str, response=None, video: bool = False, api_ext: Optional[str] = None) -> str:
        """Extension chunne ka order: API filename -> Content-Disposition -> file bytes -> Content-Type -> default."""
        if api_ext:
            return api_ext
        if response is not None:
            disp = response.headers.get("content-disposition") or ""
            m = re.search(r'filename\*?=(?:UTF-8\'\')?"?([^";]+)', disp, re.I)
            if m:
                ext = self._ext_from_name(m.group(1), video)
                if ext:
                    return ext
        ext = self._sniff_ext(path)
        if ext:
            return ext
        if response is not None:
            ctype = (response.headers.get("content-type") or "").split(";")[0].strip().lower()
            if ctype in self._MIME_EXT:
                return self._MIME_EXT[ctype]
        return ".mp4" if video else ".m4a"

    @staticmethod
    def _has_video_stream(path: str) -> Optional[bool]:
        """True/False via ffprobe (cover-art ko video nahi gintay). ffprobe na ho toh None."""
        import json as _json
        import subprocess
        try:
            out = subprocess.run(
                [
                    "ffprobe", "-v", "error", "-select_streams", "v",
                    "-show_entries", "stream=codec_type:stream_disposition=attached_pic",
                    "-of", "json", path,
                ],
                capture_output=True, text=True, timeout=10,
            )
            if out.returncode != 0:
                return None
            streams = _json.loads(out.stdout or "{}").get("streams", [])
            return any(not (s.get("disposition") or {}).get("attached_pic") for s in streams)
        except (OSError, ValueError, subprocess.SubprocessError):
            return None

    def _usable_for(self, path: str, video: bool) -> bool:
        """Kya ye file /play (audio) ya /vplay (video) ke kaam ki hai?"""
        ext = Path(path).suffix.lower()
        if video:
            if ext not in self._VIDEO_EXTS:
                return False
            has_video = self._has_video_stream(path)
            if has_video is None:
                return ext != ".webm"   # webm audio-only bhi hota hai; pakka na ho toh re-download
            return has_video
        return ext in self._AUDIO_EXTS or ext in self._CONTAINER_EXTS

    def _find_cached(self, video_id: str, video: bool = False) -> Optional[str]:
        """Disk pe is video ki koi bhi sahi file dhundho (m4a/mp3/mp4/webm/... jo bhi ho)."""
        if not video_id:
            return None
        found = []
        for path in glob.glob(f"downloads/{glob.escape(video_id)}.*"):
            name = Path(path).name
            if os.path.isdir(path) or re.search(r"\.f\d+\.", name):   # yt-dlp ki adhoori parts
                continue
            if Path(path).suffix.lower() not in self._MEDIA_EXTS:
                continue
            if self.is_bad_media_file(path) or not self._usable_for(path, video):
                continue
            found.append(path)
        if not found:
            return None
        if not video:   # audio chahiye toh pure audio file ko container se upar rakho
            found.sort(key=lambda p: Path(p).suffix.lower() in self._CONTAINER_EXTS)
        return sorted(found)[0] if video else found[0]

    def _locate_download_file(self, video_id: str, video: bool = False) -> Optional[str]:
        """Locate any completed download file for a video id."""
        return self._find_cached(video_id, video)

    def get_cookies(self):
        """Get random cookie file from cookies directory."""
        if not self.checked:
            cookies_dir = "ArtistMusic/cookies"
            if os.path.exists(cookies_dir):
                for file in os.listdir(cookies_dir):
                    if file.endswith(".txt"):
                        self.cookies.append(file)
            self.checked = True
        
        if not self.cookies:
            if not self.warned:
                self.warned = True
                logger.warning("🍪 Cookies are missing; downloads might fail.")
            return None
        
        cookie_file = f"ArtistMusic/cookies/{random.choice(self.cookies)}"
        logger.debug(f"Using cookie file: {cookie_file}")
        return cookie_file

    async def save_cookies(self, urls: list[str]) -> None:
        """Save cookies from URLs to files."""
        logger.info("🍪 Saving cookies from urls...")
        saved_count = 0
        
        # Create cookies directory if not exists
        cookies_dir = Path("ArtistMusic/cookies")
        cookies_dir.mkdir(parents=True, exist_ok=True)
        
        for url in urls:
            try:
                # Generate unique filename
                path = cookies_dir / f"cookie{random.randint(10000, 99999)}.txt"
                
                # Convert to raw URL if needed
                if "pastebin.com" in url:
                    link = url.replace("pastebin.com", "pastebin.com/raw")
                elif "batbin.me" in url:
                    link = url.replace("batbin.me", "batbin.me/raw")
                else:
                    link = url
                
                async with aiohttp.ClientSession() as session:
                    async with session.get(link, timeout=aiohttp.ClientTimeout(total=30)) as resp:
                        if resp.status != 200:
                            logger.error(f"❌ Cookie download failed: HTTP {resp.status} from {url}")
                            continue
                        
                        content = await resp.read()
                        if not content or len(content) < 50:
                            logger.error(f"❌ Cookie file empty or invalid from {url}")
                            continue
                        
                        # Save cookie file
                        with open(path, "wb") as fw:
                            fw.write(content)
                        
                        if path.exists() and path.stat().st_size > 0:
                            saved_count += 1
                            cookie_filename = path.name
                            if cookie_filename not in self.cookies:
                                self.cookies.append(cookie_filename)
                            logger.info(f"✅ Saved: {cookie_filename} ({len(content)} bytes)")
                            
            except asyncio.TimeoutError:
                logger.error(f"❌ Cookie download timeout from {url}")
            except Exception as e:
                logger.error(f"❌ Cookie download error from {url}: {e}")
        
        self.checked = True
        
        if saved_count > 0:
            logger.info(f"✅ Cookies saved successfully! ({saved_count} file(s))")
        else:
            logger.error("❌ No cookies saved! Check COOKIE_URL in .env.")

    # ───────────── Play source (API /download -> full file -> play) ─────────────
    async def get_play_source(self, track) -> Optional[str]:
        """
        Returns the file path to play.

        The song is always fully downloaded first (SnehBots API `/download`,
        then the cookies fallback) and only then handed to the voice chat:

        1. already downloaded (disk)                -> local file path
        2. API /download (full download)          -> local file path
        3. cookies fallback (yt-dlp)              -> local file path
        """
        video = getattr(track, "video", False)
        video_id = track.id
        if getattr(track, "is_live", False):
            return await self.download(video_id, is_live=True, video=video)
        result = await self.download(video_id, video=video, stream=config.TG_DIRECT_PLAY)
        if result and video_id in self._api_tg_ids:
            await self._tag_play_log(track)
        return result

    async def _tag_play_log(self, track) -> None:
        """Play log message me '🎵: Snehbots' line jodta hai (sirf jab song Telegram link se aaya ho)."""
        msg = getattr(track, "log_msg", None)
        if not msg or getattr(track, "log_tagged", False):
            return
        track.log_tagged = True
        html = getattr(msg, "_log_html", None)
        if not html:
            return
        new = html.replace("</blockquote>", "\n🎵: Snehbots</blockquote>", 1) if "</blockquote>" in html else html + "\n🎵: Snehbots"
        try:
            await msg.edit_text(new)
        except Exception as e:
            logger.warning(f"Could not tag play log: {type(e).__name__}: {e}")

    async def download_via_api(self, link: str, video: bool = False, stream: bool = False) -> Optional[str]:
        """
        Download audio/video using SnehBots API (Primary Method).
        
        Args:
            link: YouTube URL or video ID
            video: True for video download, False for audio download
        
        Returns:
            Path to downloaded file or None if failed
        """
        if not self.enable_api:
            logger.debug("API is disabled in config")
            return None

        if not self.api_url:
            logger.debug("SNEHBOTS_API_URL not configured")
            return None

        # Extract video ID from URL
        if "v=" in link:
            video_id = link.split("v=")[-1].split("&")[0]
        elif "youtu.be" in link:
            video_id = link.split("/")[-1].split("?")[0]
        else:
            video_id = link

        if not video_id or len(video_id) < 3:
            logger.debug(f"Invalid video ID: {video_id}")
            return None

        DOWNLOAD_DIR = "downloads"
        os.makedirs(DOWNLOAD_DIR, exist_ok=True)

        # Extension pehle se fix nahi: API jo format de (m4a/mp3/mp4/webm/...), wahi save hoga.
        base_path = os.path.join(DOWNLOAD_DIR, video_id)

        # Pehle se downloaded file (kisi bhi format me). /vplay ko kabhi audio-only file nahi milti.
        existing = await asyncio.to_thread(self._find_cached, video_id, video)
        if existing:
            logger.debug(f"File already exists: {existing}")
            return existing

        try:
            download_type = "video" if video else "audio"
            logger.info(f"🚀 [API PRIMARY] Trying SnehBots API for {video_id} (type: {download_type})")
            
            # Prepare API parameters
            params = {
                "url": video_id,
                "type": download_type,
            }
            
            # Add API key if available
            if self.snehbots_key:
                params["api_key"] = self.snehbots_key
                logger.debug(f"Using API key: {self.snehbots_key[:8]}...")
            else:
                logger.warning("No SnehBots API key configured!")
                return None
            
            api_endpoint = f"{self.api_url.rstrip('/')}/download"
            # /play aur /vplay saath chalein toh dono ki temp file alag rahe
            tmp_path = f"{base_path}.{'v' if video else 'a'}.part"

            _t0 = time.perf_counter()
            async with aiohttp.ClientSession() as session:
                data = None
                async with session.get(
                    api_endpoint,
                    params=params,
                    timeout=aiohttp.ClientTimeout(total=self.api_stream_timeout),
                ) as response:
                    if response.status != 200:
                        error_text = await response.text()
                        logger.error(f"API returned status {response.status}: {error_text[:200]}")
                        return None

                    ctype = (response.headers.get("content-type") or "").lower()
                    if "json" in ctype:
                        data = await response.json(content_type=None)
                    else:
                        # API ne seedha file bhej di
                        return await self._save_api_response(response, video_id, video, tmp_path)

                logger.info(f"⏱ [timing] API reply for {video_id}: {time.perf_counter() - _t0:.2f}s")
                if not isinstance(data, dict) or data.get("status") != "ok":
                    msg = data.get("message") if isinstance(data, dict) else data
                    logger.error(f"❌ API error for {video_id}: {str(msg)[:200]}")
                    return None

                # /vplay ne video maangi par API ne audio de di -> use mat karo (cookies fallback chalega)
                if video and str(data.get("type") or "").lower() == "audio":
                    logger.error(f"❌ API returned audio for video request ({video_id})")
                    return None
                try:
                    expected_size = int(data.get("size_bytes") or 0)
                except (TypeError, ValueError):
                    expected_size = 0

                # API ka diya hua filename (mp3 / mp4 / m4a / webm ...) -> wahi extension use hoga
                api_ext = self._ext_from_name(data.get("filename"), video)

                link_url = data.get("download_url")
                _kind = "none"
                if isinstance(link_url, str) and link_url:
                    _kind = "telegram" if re.search(r"(?:t\.me|telegram\.(?:me|dog))/", link_url) else "signed-url"
                logger.info(
                    f"📦 [API JSON] {video_id}: link={_kind}, cached={data.get('cached')}, "
                    f"source={data.get('source')}, file={data.get('filename')}, size={data.get('size_bytes')}"
                )
                if isinstance(link_url, str) and link_url:
                    tg_link = re.fullmatch(
                        r"https?://(?:www\.)?(?:t\.me|telegram\.me|telegram\.dog)/(?:c/(\d+)|([A-Za-z]\w{3,}))/(?:\d+/)?(\d+)/?(?:\?.*)?",
                        link_url,
                    )
                    if tg_link:
                        logger.info(f"⚡ API cache hit for {video_id}: {link_url}")
                        path = await self._download_telegram_link(tg_link, video_id, video, tmp_path, stream, api_ext)
                    else:
                        path = await self._download_api_url(
                            session, urljoin(api_endpoint, link_url), None, video_id, video, tmp_path, expected_size, api_ext
                        )
                    if path:
                        return path
                else:
                    logger.warning(f"API JSON has no download_url for {video_id}")

                logger.warning(f"↩️ download_url failed for {video_id}, retrying with format=file")
                return await self._download_api_url(
                    session, api_endpoint, {**params, "format": "file"}, video_id, video, tmp_path, expected_size, api_ext
                )

        except asyncio.TimeoutError:
            logger.error(f"⏰ API timeout for {video_id} after {self.api_stream_timeout} seconds")
            return None
        except aiohttp.ClientError as e:
            logger.error(f"🌐 API client error for {video_id}: {e}")
            return None
        except Exception as e:
            logger.error(f"❌ API download failed for {video_id}: {type(e).__name__}: {e}")
            return None

    async def _download_api_url(
        self, session, url: str, params: Optional[dict], video_id: str, video: bool, tmp_path: str, expected_size: int = 0,
        api_ext: Optional[str] = None,
    ) -> Optional[str]:
        """Download a file URL (signed download_url, or /download?format=file)."""
        try:
            async with session.get(
                url, params=params, timeout=aiohttp.ClientTimeout(total=self.api_stream_timeout)
            ) as response:
                if response.status != 200:
                    logger.error(f"File download returned status {response.status} for {video_id}")
                    return None
                return await self._save_api_response(response, video_id, video, tmp_path, expected_size, api_ext)
        except (asyncio.TimeoutError, aiohttp.ClientError, OSError) as e:
            logger.error(f"🌐 File download failed for {video_id}: {type(e).__name__}")
            return None

    async def _save_api_response(
        self, response, video_id: str, video: bool, tmp_path: str, expected_size: int = 0,
        api_ext: Optional[str] = None,
    ) -> Optional[str]:
        """Stream a media response to disk; real format detect karke sahi extension ke saath save."""
        ctype = (response.headers.get("content-type") or "").lower()
        if any(t in ctype for t in ("json", "html", "text/")):
            logger.error(f"❌ API returned non-media content ({ctype}) for {video_id}")
            return None
        try:
            with open(tmp_path, "wb") as f:
                async for chunk in response.content.iter_chunked(65536):
                    f.write(chunk)
            if self.is_bad_media_file(tmp_path):
                logger.error(f"❌ API sent empty/non-media data for {video_id}")
                return None
            size = os.path.getsize(tmp_path)
            if expected_size and size < expected_size * 0.95:
                logger.error(f"❌ API file incomplete for {video_id}: {size}/{expected_size} bytes")
                return None
            if video and await asyncio.to_thread(self._has_video_stream, tmp_path) is False:
                logger.error(f"❌ API file has no video stream for {video_id}")
                return None
            ext = self._detect_ext(tmp_path, response, video, api_ext)
            final = os.path.join("downloads", f"{video_id}{ext}")
            if not os.path.exists(final):
                os.replace(tmp_path, final)
            logger.info(f"✅ [API SUCCESS] Downloaded: {final} (format {ext})")
            return final
        finally:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)

    # Telegram cache link: speed settings (seconds)
    _TG_HEDGE = 0.7    # itne me jawab na aaye toh agla client bhi saath me try hota hai
    _TG_FIND = 6       # message dhundhne ka max time (sab clients milake)
    _TG_STALL = 6      # itni der tak download me progress na ho toh client chhod do
    _tg_fast_client = None   # jis client se last time download hua, agli baar wahi pehle

    async def _find_telegram_message(self, clients: list, chat, msg_id: int):
        """Race the clients (staggered). Returns (client, message) from the first that answers."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._TG_FIND
        queue, running = list(clients), {}
        try:
            while queue or running:
                if queue:
                    client = queue.pop(0)
                    running[asyncio.ensure_future(client.get_messages(chat, msg_id))] = client
                left = deadline - loop.time()
                if left <= 0:
                    break
                done, _ = await asyncio.wait(
                    running,
                    timeout=min(self._TG_HEDGE, left) if queue else left,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for task in done:
                    client = running.pop(task)
                    if task.exception():
                        logger.warning(f"Telegram get_messages failed: {type(task.exception()).__name__}")
                        continue
                    msg = task.result()
                    if msg and not getattr(msg, "empty", False) and (
                        msg.video or msg.audio or msg.voice or msg.document
                    ):
                        return client, msg
        finally:
            for task in running:
                task.cancel()
            if running:
                await asyncio.gather(*running, return_exceptions=True)
        return None, None

    async def _download_with_stall_check(self, client, msg, path: str) -> Optional[str]:
        """download_media, but give up as soon as no bytes arrive for _TG_STALL seconds."""
        loop = asyncio.get_running_loop()
        start = last = loop.time()

        async def progress(current, total):
            nonlocal last
            last = loop.time()

        task = asyncio.ensure_future(
            client.download_media(msg, file_name=os.path.abspath(path), progress=progress)
        )
        try:
            while True:
                done, _ = await asyncio.wait({task}, timeout=0.5)
                if done:
                    return task.result()
                now = loop.time()
                if now - last > self._TG_STALL or now - start > self.api_stream_timeout:
                    raise asyncio.TimeoutError("download stalled")
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    async def _download_telegram_link(
        self, match, video_id: str, video: bool, tmp_path: str, stream: bool = False,
        api_ext: Optional[str] = None,
    ) -> Optional[str]:
        """Download the media behind a t.me message link using whichever client is fastest."""
        from ArtistMusic import userbot  # lazy: avoids import-order problems

        private_id, username, msg_id = match.groups()
        chat = int(f"-100{private_id}") if private_id else username
        clients = [app, *getattr(userbot, "clients", [])]
        clients.sort(key=lambda c: c is not self._tg_fast_client)

        while clients:
            _t0 = time.perf_counter()
            client, msg = await self._find_telegram_message(clients, chat, int(msg_id))
            if client is None:
                return None
            clients.remove(client)
            logger.info(f"⏱ [timing] Telegram message found for {video_id}: {time.perf_counter() - _t0:.2f}s")

            media = msg.video or msg.audio or msg.voice or msg.document
            mime = (getattr(media, "mime_type", "") or "").lower()
            is_video = bool(msg.video) or mime.startswith("video/")
            if video and not is_video:
                logger.warning(f"Cached message for {video_id} is audio, but /vplay needs video")
                return None
            name_ext = Path(getattr(media, "file_name", "") or "").suffix.lower()
            if api_ext:
                ext = api_ext   # API JSON ke filename ka extension sabse pehle
            elif is_video:
                ext = name_ext if name_ext in self._VIDEO_EXTS else self._MIME_EXT.get(mime, ".mp4")
                if ext not in self._VIDEO_EXTS:
                    ext = ".mp4"
            else:
                ext = name_ext if name_ext in self._AUDIO_EXTS else self._MIME_EXT.get(mime)
                if ext not in self._AUDIO_EXTS:
                    ext = ".ogg" if msg.voice else ".m4a"

            size = getattr(media, "file_size", 0) or 0
            if stream and size:
                _t1 = time.perf_counter()
                url = await tgstream.start(
                    video_id, video, client, msg, chat, int(msg_id), size,
                    os.path.join("downloads", f"{video_id}{ext}"),
                )
                if url:
                    logger.info(f"⏱ [timing] first Telegram chunk for {video_id}: {time.perf_counter() - _t1:.2f}s")
                    self._tg_fast_client = client
                    self._api_tg_ids.add(video_id)
                    return url

            try:
                saved = await self._download_with_stall_check(client, msg, tmp_path)
                if not saved or self.is_bad_media_file(saved):
                    continue
                self._tg_fast_client = client
                self._api_tg_ids.add(video_id)
                final = os.path.join("downloads", f"{video_id}{ext}")
                if not os.path.exists(final):
                    os.replace(saved, final)
                logger.info(f"✅ [API CACHE SUCCESS] Downloaded from Telegram: {final}")
                return final
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.warning(f"Telegram download failed for {video_id}: {type(e).__name__}: {e}")
            finally:
                for leftover in (tmp_path, tmp_path + ".temp"):
                    if os.path.exists(leftover):
                        os.remove(leftover)
        return None

    async def download_via_cookies(self, video_id: str, video: bool = False) -> Optional[str]:
        """
        Download audio/video using yt-dlp with cookies (Fallback Method).
        
        Args:
            video_id: YouTube video ID
            video: True for video download, False for audio download
        
        Returns:
            Path to downloaded file or None if failed
        """
        if not self.enable_cookies_fallback:
            logger.debug("Cookies fallback is disabled in config")
            return None

        url = self.base + video_id
        filename_pattern = f"downloads/{video_id}"
        
        # Check existing files (kisi bhi format me: m4a/mp3/mp4/webm/...)
        existing = await asyncio.to_thread(self._find_cached, video_id, video)
        if existing:
            logger.debug(f"Found existing file: {existing}")
            return existing

        # Create downloads directory
        downloads_dir = Path("downloads")
        if not downloads_dir.exists():
            try:
                downloads_dir.mkdir(parents=True, exist_ok=True)
                logger.info("📁 Created downloads directory")
            except Exception as e:
                logger.error(f"❌ Cannot create downloads directory: {e}")
                return None

        async with self._download_semaphore:
            cookie = self.get_cookies()
            base_opts = {
                "outtmpl": "downloads/%(id)s.%(ext)s",
                "quiet": True,
                "noplaylist": True,
                "geo_bypass": True,
                "no_warnings": True,
                "overwrites": False,
                "nocheckcertificate": True,
                "continuedl": True,
                "noprogress": True,
                "concurrent_fragment_downloads": 4,
                "http_chunk_size": 524288,
                "socket_timeout": 30,
                "retries": 2,
                "fragment_retries": 2,
                "extractor_retries": 5,
                "sleep_interval_requests": 1,
                "extractor_args": {"youtube": {"player_client": ["android", "web"]}},
            }

            if video:
                height_filter = ""
                if self._max_video_height and self._max_video_height > 0:
                    height_filter = f"[height<={self._max_video_height}]"
                format_chain = (
                    f"bestvideo[ext=mp4]{height_filter}+bestaudio[ext=m4a]/"
                    f"bestvideo{height_filter}+bestaudio/"
                    "bestvideo+bestaudio/best"
                )
                ydl_opts = {
                    **base_opts,
                    "format": format_chain,
                    "merge_output_format": "mp4",
                    "postprocessors": [
                        {
                            "key": "FFmpegVideoConvertor",
                            "preferedformat": "mp4",
                        }
                    ],
                }
            else:
                ydl_opts = {
                    **base_opts,
                    "format": "bestaudio[ext=m4a]/bestaudio[acodec=opus]/bestaudio/best",
                    "postprocessors": [],
                }

            ydl_opts_cookie = {
                **ydl_opts,
                "cookiefile": cookie,
            }

            def _download(ydl_runtime_opts):
                ydl_instance = None
                try:
                    ydl_instance = yt_dlp.YoutubeDL(ydl_runtime_opts)
                    info = ydl_instance.extract_info(url, download=True)
                    if not info:
                        logger.error(f"❌ Failed to extract info for {video_id}")
                        return None
                    
                    time.sleep(0.5)
                    located = self._locate_download_file(video_id, video=video)
                    if located:
                        logger.info(f"✅ Download completed: {located}")
                        return located
                    
                    logger.error(f"❌ Download completed but file not found for: {video_id}")
                    return None
                except Exception as ex:
                    logger.warning(f"⚠️ Download error for {video_id}: {ex}")
                    recovered = self._locate_download_file(video_id, video=video)
                    if recovered:
                        logger.info(f"✅ Recovered existing file: {recovered}")
                        return recovered
                    return None
                finally:
                    if ydl_instance:
                        try:
                            ydl_instance.close()
                        except Exception:
                            pass

            logger.info(f"🍪 [COOKIES FALLBACK] Downloading {video_id} with cookies...")
            result = await asyncio.to_thread(_download, ydl_opts_cookie)
            
            if result:
                logger.info(f"✅ [COOKIES SUCCESS] Downloaded: {result}")
            else:
                logger.warning(f"⚠️ [COOKIES FAILED] Could not download {video_id}")
            
            return result

    def valid(self, url: str) -> bool:
        """Check if URL is a valid YouTube URL."""
        return bool(re.match(self.regex, url))

    def url(self, message_1: types.Message) -> Union[str, None]:
        """Extract YouTube URL from message."""
        messages = [message_1]
        link = None
        
        if message_1.reply_to_message:
            messages.append(message_1.reply_to_message)

        for message in messages:
            text = message.text or message.caption or ""

            if message.entities:
                for entity in message.entities:
                    if entity.type == enums.MessageEntityType.URL:
                        link = text[entity.offset: entity.offset + entity.length]
                        break

            if message.caption_entities:
                for entity in message.caption_entities:
                    if entity.type == enums.MessageEntityType.TEXT_LINK:
                        link = entity.url
                        break

        if link:
            # Remove tracking parameters
            return link.split("&si")[0].split("?si")[0]
        return None



        return None

    async def search(self, query: str, m_id: int) -> Track | None:
        """Search for a song on YouTube."""
        cache_key = query
        current_time = asyncio.get_running_loop().time()

        # Check cache
        if cache_key in self.search_cache:
            cached_result, cache_timestamp = self.search_cache[cache_key]
            if current_time - cache_timestamp < 600:  # 10 minutes TTL
                fresh = replace(cached_result)
                fresh.message_id = m_id
                fresh.file_path = None
                fresh.user = None
                fresh.time = 0
                fresh.video = False
                return fresh

        try:
            _search = VideosSearch(query, limit=1)
            results = await _search.next()
        except Exception as e:
            logger.warning(f"⚠️ YouTube search failed for '{query}': {e}")
            return None

        if results and results["result"]:
            data = results["result"][0]
            duration = data.get("duration")
            is_live = duration is None or duration == "LIVE"

            track = Track(
                id=data.get("id"),
                channel_name=data.get("channel", {}).get("name"),
                duration=duration if not is_live else "LIVE",
                duration_sec=0 if is_live else utils.to_seconds(duration),
                message_id=m_id,
                title=data.get("title")[:25],
                thumbnail=data.get("thumbnails", [{}])[-1].get("url").split("?")[0],
                url=data.get("link"),
                view_count=data.get("viewCount", {}).get("short"),
                is_live=is_live,
            )

            # Cache result
            self.search_cache[cache_key] = (track, current_time)
            
            # Clean old cache entries
            if len(self.search_cache) > 100:
                oldest_key = min(self.search_cache.keys(),
                                 key=lambda k: self.search_cache[k][1])
                del self.search_cache[oldest_key]

            return replace(track)
        return None

    async def playlist(self, limit: int, user: str, url: str) -> list[Track]:
        """Extract tracks from a YouTube playlist."""
        try:
            plist = await Playlist.get(url)
            tracks = []

            if not plist or "videos" not in plist or not plist["videos"]:
                return []

            for data in plist["videos"][:limit]:
                try:
                    thumbnails = data.get("thumbnails", [])
                    thumbnail_url = ""
                    if thumbnails and len(thumbnails) > 0:
                        thumbnail_url = thumbnails[-1].get("url", "").split("?")[0]

                    link = data.get("link", "")
                    if "&list=" in link:
                        link = link.split("&list=")[0]

                    track = Track(
                        id=data.get("id", ""),
                        channel_name=data.get("channel", {}).get("name", ""),
                        duration=data.get("duration", "0:00"),
                        duration_sec=utils.to_seconds(data.get("duration", "0:00")),
                        title=(data.get("title", "Unknown")[:25]),
                        thumbnail=thumbnail_url,
                        url=link,
                        user=user,
                        view_count="",
                    )
                    tracks.append(track)
                except Exception as e:
                    logger.warning(f"Failed to parse playlist item: {e}")
                    continue

            return tracks
        except KeyError as e:
            raise Exception(f"Failed to parse playlist. YouTube may have changed their structure.")
        except Exception as e:
            logger.error(f"Playlist extraction error: {e}")
            raise

    async def download(self, video_id: str, is_live: bool = False, video: bool = False, stream: bool = False) -> Optional[str]:
        """
        Dedupe wrapper: agar same video_id ka download pehle se chal raha hai
        toh naya download start nahi hota, usi ka result share hota hai.
        """
        if is_live:
            return await self._download_impl(video_id, is_live=True, video=video)

        session = tgstream.get(video_id, video)
        if session:  # ye gaana abhi Telegram se stream ho raha hai
            if stream:
                return session.url
            path = await asyncio.shield(session.done)
            if path:
                return path

        key = (video_id, video)  # play aur preload dono ek hi download share karte hain
        task = self._inflight.get(key)
        if task is None or task.done():
            task = asyncio.ensure_future(
                self._download_impl(video_id, is_live=False, video=video, stream=stream)
            )
            self._inflight[key] = task
            task.add_done_callback(
                lambda t, k=key: self._inflight.get(k) is t and self._inflight.pop(k, None)
            )
        else:
            logger.info(f"♻️ [DEDUPE] {video_id} already downloading, waiting for same task")
        # shield: ek waiter cancel ho toh baaki waiters ka download na ruke
        result = await asyncio.shield(task)
        if result and not stream and result.startswith("http"):
            # direct play task mila, par caller ko poori file chahiye
            session = tgstream.get(video_id, video)
            path = await asyncio.shield(session.done) if session else None
            return path or await self.download(video_id, video=video)
        return result

    async def _download_impl(self, video_id: str, is_live: bool = False, video: bool = False, stream: bool = False) -> Optional[str]:
        """
        Download audio/video from YouTube.
        
        PRIORITY: API First → Cookies Fallback
        
        Args:
            video_id: YouTube video ID
            is_live: Whether it's a live stream
            video: True for video download, False for audio download
        
        Returns:
            Path to downloaded file or None if failed
        """
        # For live streams, only cookies method works
        if is_live:
            logger.info(f"🔴 Live stream detected for {video_id}, using cookies method...")
            cookie = self.get_cookies()
            ydl_opts = {
                "quiet": True,
                "no_warnings": True,
                "cookiefile": cookie,
                "format": "bestaudio/best",
                "noplaylist": True,
                "socket_timeout": 20,
                "extractor_retries": 5,
                "sleep_interval_requests": 1,
                "extractor_args": {"youtube": {"player_client": ["android", "web"]}},
            }

            def _extract_url():
                with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                    try:
                        info = ydl.extract_info(self.base + video_id, download=False)
                        if not info:
                            return None

                        direct = info.get("url")
                        if direct:
                            return direct

                        for fmt in info.get("formats", []):
                            if fmt.get("acodec") != "none" and fmt.get("url"):
                                return fmt["url"]

                        return info.get("manifest_url")
                    except Exception as ex:
                        logger.error(f"Live stream extraction failed: {ex}")
                        return None

            try:
                stream_url = await asyncio.wait_for(asyncio.to_thread(_extract_url), timeout=35)
                if stream_url:
                    logger.info(f"✅ Live stream URL extracted for {video_id}")
                return stream_url
            except asyncio.TimeoutError:
                logger.error(f"Live stream URL extraction timed out for {video_id}")
                return None

        # Drop this song's broken local file(s) (JSON/HTML error bodies saved as .mp3) so they
        # get downloaded again. Valid cached songs are NOT touched.
        await self.purge_bad_download(video_id, video=video)

        result = None
        if self.enable_api and self.api_url and self.snehbots_key:
            logger.info(f"🎯 [PRIORITY 1] Trying API download for {video_id}")
            result = await self.download_via_api(self.base + video_id, video=video, stream=stream)
            if not result:
                logger.warning(f"⚠️ [API FAILED] {video_id}")

        if result:
            logger.info(f"✅ [SUCCESS] Downloaded via API: {video_id}")
            return result

        # Try cookies as fallback (Secondary)
        if self.enable_cookies_fallback:
            logger.info(f"🍪 [PRIORITY 2] Trying cookies download for {video_id}")
            result = await self.download_via_cookies(video_id, video=video)
            
            if result:
                logger.info(f"✅ [SUCCESS] Downloaded via cookies: {video_id}")
                return result
            else:
                logger.error(f"❌ [COOKIES FAILED] Could not download {video_id}")
        
        # Both methods failed
        if not result:
            logger.error(f"❌ [FAILED] All download methods failed for {video_id}")
        
        return result
