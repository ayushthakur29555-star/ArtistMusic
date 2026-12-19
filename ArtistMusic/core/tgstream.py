"""Direct play from a Telegram message.

A tiny HTTP server on 127.0.0.1 serves the Telegram file to ffmpeg while it is still
downloading. Chunks ffmpeg asks for first are fetched first (Range requests, so an mp4
with its index at the end works), and the rest is filled in the background. When all
chunks are in, the file is moved to downloads/ like a normal download.
"""

import asyncio
import os
import re
import secrets
from typing import Callable, Optional

from ArtistMusic import logger

CHUNK = 1024 * 1024      # pyrogram's stream_media() chunk size
BATCH = 4                # chunks per background request
TIMEOUT = 10             # seconds to wait for one chunk
DIR = os.path.join("downloads", ".tgstream")

_sessions: dict = {}     # (video_id, video) -> Session
_tokens: dict = {}       # url token -> Session
_server = None
_port = None


class Session:
    def __init__(self, key, client, msg, chat, msg_id, size, final, on_complete):
        self.key, self.client, self.msg, self.chat, self.msg_id = key, client, msg, chat, msg_id
        self.size, self.final, self.on_complete = size, final, on_complete
        self.total = (size + CHUNK - 1) // CHUNK
        self.token = secrets.token_urlsafe(16)
        os.makedirs(DIR, exist_ok=True)
        self.path = os.path.join(DIR, self.token + ".part")
        with open(self.path, "wb") as f:
            f.truncate(size)
        self.have: set = set()
        self.inflight: dict = {}     # chunk index -> Future
        self.urgent = 0              # on-demand fetches running; background fill waits for them
        self.done = asyncio.get_running_loop().create_future()   # -> final path, or None
        self.filler = None

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{_port}/{self.token}/{os.path.basename(self.final)}"

    def _launch(self, start: int, count: int):
        """Register the chunk futures right away and run the request as a task."""
        loop = asyncio.get_running_loop()
        futures = {i: loop.create_future() for i in range(start, start + count)}
        self.inflight.update(futures)
        task = asyncio.ensure_future(self._run(futures))
        return futures, task

    async def _fetch(self, start: int, count: int) -> None:
        _, task = self._launch(start, count)
        await task

    async def _run(self, futures: dict) -> None:
        start = next(iter(futures))
        count = len(futures)
        stream = None
        try:
            stream = self.client.stream_media(self.msg, offset=start, limit=count)
            for i, fut in futures.items():
                data = await asyncio.wait_for(stream.__anext__(), TIMEOUT)
                if len(data) != min(CHUNK, self.size - i * CHUNK):
                    raise IOError(f"short chunk {i}")
                with open(self.path, "r+b") as f:
                    f.seek(i * CHUNK)
                    f.write(data)
                self.have.add(i)
                fut.set_result(True)
        except StopAsyncIteration:
            raise IOError("telegram stream ended early")
        finally:
            for i, fut in futures.items():
                if not fut.done():
                    fut.set_result(False)
                if self.inflight.get(i) is fut:
                    del self.inflight[i]
            if stream is not None and hasattr(stream, "aclose"):
                try:
                    await stream.aclose()
                except Exception:
                    pass

    @staticmethod
    def _reap(task) -> None:
        if not task.cancelled() and task.exception():
            logger.warning(f"[direct play] read-ahead failed: {type(task.exception()).__name__}")

    async def chunk(self, i: int) -> bytes:
        for attempt in range(3):
            if i in self.have:
                path = self.final if self.done.done() and self.done.result() else self.path
                with open(path, "rb") as f:
                    f.seek(i * CHUNK)
                    return f.read(CHUNK)
            if self.done.done():
                break
            fut = self.inflight.get(i)
            if fut:
                await asyncio.shield(fut)
                continue
            # ffmpeg is waiting for chunk i: fetch it AND the next few in the same request
            # (read-ahead), and hand chunk i over as soon as it arrives.
            count = 1
            while (count < BATCH and i + count < self.total
                   and (i + count) not in self.have and (i + count) not in self.inflight):
                count += 1
            futures, task = self._launch(i, count)
            task.add_done_callback(self._reap)
            self.urgent += 1
            try:
                await asyncio.shield(futures[i])
            except Exception as e:
                logger.warning(f"[direct play] chunk {i} failed: {type(e).__name__}")
            finally:
                self.urgent -= 1
        if i in self.have:
            return await self.chunk(i)
        raise IOError(f"chunk {i} unavailable")

    async def fill(self) -> None:
        failures = 0
        try:
            while len(self.have) < self.total:
                free = [i for i in range(self.total) if i not in self.have and i not in self.inflight]
                if self.urgent or not free:
                    await asyncio.sleep(0.05)
                    continue
                count = 1
                while count < BATCH and count < len(free) and free[count] == free[0] + count:
                    count += 1
                before = len(self.have)
                try:
                    await self._fetch(free[0], count)
                except Exception as e:
                    logger.warning(f"[direct play] background fetch failed: {type(e).__name__}: {e}")
                if len(self.have) > before:
                    failures = 0
                    continue
                failures += 1
                if failures >= 5:
                    raise IOError("too many failures")
                await asyncio.sleep(failures)
                try:   # file reference may have expired
                    fresh = await self.client.get_messages(self.chat, self.msg_id)
                    if fresh and not getattr(fresh, "empty", False):
                        self.msg = fresh
                except Exception:
                    pass
            os.replace(self.path, self.final)
            self.done.set_result(self.final)
            logger.info(f"✅ [direct play] saved {self.final}")
            if self.on_complete:
                self.on_complete(self.final)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"[direct play] {self.key[0]} failed: {e}")
            _discard(self)
        finally:
            if not self.done.done():
                self.done.set_result(None)


def _discard(session: "Session") -> None:
    if _sessions.get(session.key) is session:
        del _sessions[session.key]
    _tokens.pop(session.token, None)
    try:
        os.remove(session.path)
    except OSError:
        pass


def get(video_id: str, video: bool) -> Optional[Session]:
    s = _sessions.get((video_id, video))
    if s and s.done.done() and (not s.done.result() or not os.path.exists(s.final)):
        _discard(s)
        return None
    return s


def drop(video_id: str) -> None:
    for video in (False, True):
        s = _sessions.get((video_id, video))
        if s:
            if s.filler:
                s.filler.cancel()
            _discard(s)


async def _handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        head = (await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 10)).decode("latin1")
        method, path = head.split(" ", 2)[:2]
        s = _tokens.get(path.strip("/").split("/")[0])
        if not s or method not in ("GET", "HEAD"):
            writer.write(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            return
        start, end, status = 0, s.size - 1, "200 OK"
        m = re.search(r"^range:\s*bytes=(\d*)-(\d*)", head, re.I | re.M)
        if m and (m[1] or m[2]):
            if m[1]:
                start = int(m[1])
                end = min(int(m[2]), end) if m[2] else end
            else:
                start = max(s.size - int(m[2]), 0)
            if start > end:
                writer.write(f"HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */{s.size}\r\n"
                             "Content-Length: 0\r\nConnection: close\r\n\r\n".encode())
                return
            status = "206 Partial Content"
        headers = [f"HTTP/1.1 {status}", "Content-Type: application/octet-stream", "Accept-Ranges: bytes",
                   f"Content-Length: {end - start + 1}", "Connection: close"]
        if status.startswith("206"):
            headers.append(f"Content-Range: bytes {start}-{end}/{s.size}")
        writer.write(("\r\n".join(headers) + "\r\n\r\n").encode())
        await writer.drain()
        if method == "HEAD":
            return
        pos = start
        while pos <= end:
            i = pos // CHUNK
            data = await s.chunk(i)
            piece = data[pos - i * CHUNK: end + 1 - i * CHUNK]
            if not piece:
                break
            writer.write(piece)
            await writer.drain()
            pos += len(piece)
    except (ConnectionError, asyncio.IncompleteReadError, asyncio.TimeoutError):
        pass
    except Exception as e:
        logger.debug(f"[direct play] request ended: {type(e).__name__}: {e}")
    finally:
        writer.close()
        try:   # ffmpeg often hangs up early; consume that error
            await writer.wait_closed()
        except Exception:
            pass


async def start(video_id: str, video: bool, client, msg, chat, msg_id: int, size: int,
                final: str, on_complete: Optional[Callable] = None) -> Optional[str]:
    """Start serving the file. Returns a playable URL, or None if Telegram gave no data."""
    global _server, _port
    if _server is None:
        _server = await asyncio.start_server(_handle, "127.0.0.1", 0)
        _port = _server.sockets[0].getsockname()[1]
    existing = get(video_id, video)
    if existing:
        return existing.url
    s = Session((video_id, video), client, msg, chat, msg_id, size, final, on_complete)
    try:
        await asyncio.wait_for(s._fetch(0, 1), 6)    # proves this client can really read the file
    except asyncio.CancelledError:
        _discard(s)
        raise
    except Exception as e:
        logger.warning(f"[direct play] could not start for {video_id}: {type(e).__name__}")
        _discard(s)
        return None
    _sessions[s.key] = s
    _tokens[s.token] = s
    s.filler = asyncio.create_task(s.fill())
    logger.info(f"▶️ [direct play] {video_id} streaming from Telegram ({size / CHUNK:.1f} MB)")
    return s.url
