"""Feishu REST client (urllib, no SDK dependency for REST paths).

Implements the transport protocol used by StreamingCard:
cardkit_create / send_card_id / cardkit_update_content / cardkit_finalize /
send_card / patch_message, plus send_text, upload_image/file, download.
Real calls need a Feishu app (app_id/app_secret); offline tests inject fakes.
"""
from __future__ import annotations

import asyncio
import json
import logging
import time

log = logging.getLogger("muse2lark.feishu.client")
import http.client
import urllib.error
import urllib.request
import uuid
from pathlib import Path

from .streaming_card import CardKitPermissionError, FeishuAPIError

BASES = {"feishu": "https://open.feishu.cn", "lark": "https://open.larksuite.com"}


def _looks_like_opus(path: Path) -> bool:
    try:
        with open(path, "rb") as fh:
            head = fh.read(64)
    except OSError:
        return False
    return head.startswith(b"OggS") and b"OpusHead" in head


async def _probe_duration_ms(path: Path) -> int | None:
    try:
        proc = await asyncio.create_subprocess_exec(
            "ffprobe", "-v", "error", "-show_entries", "format=duration",
            "-of", "csv=p=0", str(path),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
        out, _ = await asyncio.wait_for(proc.communicate(), timeout=15)
        return int(float(out.decode().strip()) * 1000)
    except Exception:
        return None


async def _ensure_opus(path: Path) -> tuple[Path | None, int | None]:
    """Return (opus_path, duration_ms); (None, None) if transcode fails.

    Feishu renders audio messages as voice bubbles only for genuine
    Opus; anything else must be transcoded (ffmpeg) before upload.
    """
    path = Path(path)
    if _looks_like_opus(path):
        return path, await _probe_duration_ms(path)
    import tempfile
    tmp = Path(tempfile.mkstemp(suffix=".opus")[1])
    try:
        proc = await asyncio.create_subprocess_exec(
            "ffmpeg", "-y", "-v", "error", "-i", str(path),
            "-c:a", "libopus", "-b:a", "32k", "-ar", "48000", "-ac", "1",
            str(tmp),
            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE)
        _, err = await asyncio.wait_for(proc.communicate(), timeout=60)
        if proc.returncode != 0 or not _looks_like_opus(tmp):
            log.warning("opus transcode failed for %s: %s", path.name,
                        (err or b"")[:200])
            tmp.unlink(missing_ok=True)
            return None, None
    except Exception:
        log.exception("opus transcode error for %s", path.name)
        tmp.unlink(missing_ok=True)
        return None, None
    return tmp, await _probe_duration_ms(tmp)


def _reply_payload(msg_type: str, content: str, reply_in_thread: bool,
                   send_uuid: str = "") -> dict:
    """Reply-API payload; reply_in_thread keeps group replies inside the
    topic thread instead of the main chat flow.

    send_uuid is Feishu's idempotency key: _request_sync retries sends
    whose connection dropped, and without a uuid a retry re-creates the
    message when the first attempt actually landed (a card was seen
    delivered three times, 2026-12-07 21:27)."""
    payload = {"msg_type": msg_type, "content": content}
    if reply_in_thread:
        payload["reply_in_thread"] = True
    if send_uuid:
        payload["uuid"] = send_uuid
    return payload


class FeishuClient:
    def __init__(self, app_id: str, app_secret: str, brand: str = "feishu", timeout: int = 30,
                 proxy_file: str = ""):
        self.proxy_file = proxy_file
        self.app_id = app_id
        self.app_secret = app_secret
        self.base = BASES.get(brand, BASES["feishu"])
        self.timeout = timeout
        self._token = ""
        self._token_exp = 0.0

    # -- low level ------------------------------------------------------------
    def _proxy_url(self) -> str:
        if self.proxy_file:
            try:
                url = Path(self.proxy_file).read_text(encoding="utf-8").strip()
                if url:
                    return url
            except OSError:
                pass
        import os
        return os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy") or ""

    def _request_sync(self, method: str, path: str, body: dict | None = None,
                      token: str = "") -> dict:
        data = json.dumps(body).encode("utf-8") if body is not None else None

        def _fresh_request() -> urllib.request.Request:
            req = urllib.request.Request(self.base + path, data=data, method=method,
                                         headers={"Content-Type": "application/json"})
            if token:
                req.add_header("Authorization", f"Bearer {token}")
            return req

        # Connection-level failures only (never business API errors).
        # Sandbox egress proxies issue per-session credentials: the env
        # proxy of a long-lived process stays valid while its session
        # lives, but proxy URLs copied from other processes die with
        # them. So: env proxy first, proxy file second, direct last.
        # Early requests in a fresh session may drop while the egress
        # tunnel warms up, hence the longer backoff ladder.
        openers = [urllib.request.build_opener()]  # env proxy
        proxy_url = self._proxy_url()
        if proxy_url:
            openers.append(urllib.request.build_opener(
                urllib.request.ProxyHandler({"http": proxy_url, "https": proxy_url})))
        openers.append(urllib.request.build_opener(urllib.request.ProxyHandler({})))
        last_exc: Exception | None = None
        out = None
        for oi, opener in enumerate(openers):
            for attempt, delay in enumerate((0, 1.0, 2.5, 5.0)):
                if delay:
                    time.sleep(delay)
                try:
                    with opener.open(_fresh_request(), timeout=self.timeout) as resp:
                        out = json.loads(resp.read().decode("utf-8"))
                    break
                except urllib.error.HTTPError as exc:
                    # Feishu answered: parse its JSON error body instead of
                    # treating a business error as a connection failure.
                    try:
                        out = json.loads(exc.read().decode("utf-8"))
                    except Exception:
                        out = {"code": exc.code, "msg": f"HTTP {exc.code}"}
                    log.warning("feishu %s HTTP %s code=%s msg=%s",
                                path.split("?")[0], exc.code,
                                out.get("code"), str(out.get("msg", ""))[:600])
                    break
                except (urllib.error.URLError, ConnectionError, TimeoutError) as exc:
                    last_exc = exc
                    log.warning("feishu %s opener%d attempt%d failed: %s: %s",
                                path.split("?")[0], oi, attempt,
                                type(exc).__name__, str(exc)[:120])
            if out is not None:
                break
        if out is None:
            raise last_exc  # type: ignore[misc]
        code = out.get("code", 0)
        if code != 0:
            raise FeishuAPIError(int(code), out.get("msg", ""))
        return out

    async def _tenant_token(self) -> str:
        if self._token and time.time() < self._token_exp - 60:
            return self._token
        out = await asyncio.to_thread(
            self._request_sync, "POST", "/open-apis/auth/v3/tenant_access_token/internal",
            {"app_id": self.app_id, "app_secret": self.app_secret})
        self._token = out.get("tenant_access_token", "")
        self._token_exp = time.time() + int(out.get("expire", 3600))
        return self._token

    async def _call(self, method: str, path: str, body: dict | None = None) -> dict:
        token = await self._tenant_token()
        return await asyncio.to_thread(self._request_sync, method, path, body, token)

    # -- pins (live-card pinning, botmux parity; best-effort) ------------------
    async def pin_message(self, message_id: str) -> bool:
        try:
            await self._call("POST", "/open-apis/im/v1/pins",
                             {"message_id": message_id})
            return True
        except Exception:
            return False

    async def unpin_message(self, message_id: str) -> bool:
        try:
            await self._call("DELETE", f"/open-apis/im/v1/pins/{message_id}")
            return True
        except Exception:
            return False

    # -- messages ---------------------------------------------------------------
    async def send_text(self, chat_id: str, text: str, reply_to: str = "",
                        receive_id_type: str = "chat_id",
                        reply_in_thread: bool = False) -> str:
        content = json.dumps({"text": text}, ensure_ascii=False)
        send_uuid = uuid.uuid4().hex
        if reply_to:
            try:
                out = await self._call("POST", f"/open-apis/im/v1/messages/{reply_to}/reply",
                                       _reply_payload("text", content, reply_in_thread, send_uuid))
                return (out.get("data") or {}).get("message_id", "")
            except FeishuAPIError:
                pass  # fall through to a plain chat send
        if True:
            out = await self._call(
                "POST", f"/open-apis/im/v1/messages?receive_id_type={receive_id_type}",
                {"receive_id": chat_id, "msg_type": "text", "content": content,
                 "uuid": send_uuid})
        return (out.get("data") or {}).get("message_id", "")

    async def send_card(self, chat_id: str, card: dict, reply_to: str = "",
                        reply_in_thread: bool = False,
                        receive_id_type: str = "chat_id") -> str:
        content = json.dumps(card, ensure_ascii=False)
        send_uuid = uuid.uuid4().hex
        if reply_to:
            try:
                out = await self._call("POST", f"/open-apis/im/v1/messages/{reply_to}/reply",
                                       _reply_payload("interactive", content, reply_in_thread, send_uuid))
                return (out.get("data") or {}).get("message_id", "")
            except FeishuAPIError:
                pass  # fall through to a plain chat send
        if True:
            out = await self._call("POST", f"/open-apis/im/v1/messages?receive_id_type={receive_id_type}",
                                   {"receive_id": chat_id, "msg_type": "interactive", "content": content,
                                    "uuid": send_uuid})
        return (out.get("data") or {}).get("message_id", "")

    async def patch_message(self, message_id: str, card: dict) -> None:
        await self._call("PATCH", f"/open-apis/im/v1/messages/{message_id}",
                         {"content": json.dumps(card, ensure_ascii=False)})

    async def get_message(self, message_id: str) -> dict:
        out = await self._call("GET", f"/open-apis/im/v1/messages/{message_id}")
        items = (out.get("data") or {}).get("items") or []
        return items[0] if items else {}

    async def get_message_items(self, message_id: str) -> list[dict]:
        """All items of a message; merged forwards return parent + subs."""
        out = await self._call("GET", f"/open-apis/im/v1/messages/{message_id}")
        return (out.get("data") or {}).get("items") or []

    async def download_resource(self, message_id: str, file_key: str, kind: str = "file") -> bytes:
        token = await self._tenant_token()
        url = (f"{self.base}/open-apis/im/v1/messages/{message_id}/resources/{file_key}"
               f"?type={kind}")
        req = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}"})

        def _fetch() -> bytes:
            # Truncated reads (IncompleteRead) happen on flaky egress;
            # retry the whole download a few times before giving up.
            last_exc: Exception | None = None
            for delay in (0.0, 0.5, 1.5, 3.0):
                if delay:
                    time.sleep(delay)
                try:
                    with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                        return resp.read()
                except (http.client.IncompleteRead, urllib.error.URLError,
                        ConnectionError, TimeoutError) as exc:
                    last_exc = exc
            raise last_exc  # type: ignore[misc]

        return await asyncio.to_thread(_fetch)

    # -- CardKit ------------------------------------------------------------------
    async def cardkit_create(self, card: dict) -> str:
        try:
            out = await self._call("POST", "/open-apis/cardkit/v1/cards",
                                   {"type": "card_json", "data": json.dumps(card, ensure_ascii=False)})
        except FeishuAPIError as exc:
            # Missing cardkit:card:write surfaces as a permission-class error.
            if exc.code in (99991672, 99991663, 230013) or "permission" in str(exc).lower():
                raise CardKitPermissionError(str(exc)) from exc
            raise
        return (out.get("data") or {}).get("card_id", "")

    async def send_card_id(self, chat_id: str, card_id: str, reply_to: str = "",
                           reply_in_thread: bool = False) -> str:
        content = json.dumps({"type": "card", "data": {"card_id": card_id}})
        send_uuid = uuid.uuid4().hex
        if reply_to:
            out = await self._call("POST", f"/open-apis/im/v1/messages/{reply_to}/reply",
                                   _reply_payload("interactive", content, reply_in_thread, send_uuid))
        else:
            out = await self._call("POST", "/open-apis/im/v1/messages?receive_id_type=chat_id",
                                   {"receive_id": chat_id, "msg_type": "interactive", "content": content,
                                    "uuid": send_uuid})
        return (out.get("data") or {}).get("message_id", "")

    async def cardkit_update_content(self, card_id: str, text: str, sequence: int) -> None:
        await self._call("PUT", f"/open-apis/cardkit/v1/cards/{card_id}/elements/md/content",
                         {"content": text, "sequence": sequence})

    async def cardkit_finalize(self, card_id: str, card: dict, sequence: int) -> None:
        await self._call("PUT", f"/open-apis/cardkit/v1/cards/{card_id}",
                         {"card": {"type": "card_json", "data": json.dumps(card, ensure_ascii=False)},
                          "sequence": sequence})

    # -- uploads ---------------------------------------------------------------------
    def _upload_sync(self, path: str, make_body, token: str) -> dict:
        """Multipart upload with the same opener/retry ladder as _request_sync.

        Uploads used to be a single bare urlopen: one dropped connection
        from the egress proxy (RemoteDisconnected) failed the whole media
        delivery (field report, audio upload). Retry
        connection-level failures across env-proxy / proxy-file / direct
        openers; business API errors are parsed, never retried.
        """
        openers = [urllib.request.build_opener()]  # env proxy
        proxy_url = self._proxy_url()
        if proxy_url:
            openers.append(urllib.request.build_opener(
                urllib.request.ProxyHandler({"http": proxy_url, "https": proxy_url})))
        openers.append(urllib.request.build_opener(urllib.request.ProxyHandler({})))
        last_exc: Exception | None = None
        out = None
        for oi, opener in enumerate(openers):
            for attempt, delay in enumerate((0, 1.0, 2.5, 5.0)):
                if delay:
                    time.sleep(delay)
                body, content_type = make_body()
                req = urllib.request.Request(
                    self.base + path, data=body, method="POST",
                    headers={"Authorization": f"Bearer {token}",
                             "Content-Type": content_type})
                try:
                    with opener.open(req, timeout=max(self.timeout, 60)) as resp:
                        out = json.loads(resp.read().decode("utf-8"))
                    break
                except urllib.error.HTTPError as exc:
                    try:
                        out = json.loads(exc.read().decode("utf-8"))
                    except Exception:
                        out = {"code": exc.code, "msg": f"HTTP {exc.code}"}
                    log.warning("feishu upload %s HTTP %s code=%s msg=%s",
                                path, exc.code, out.get("code"),
                                str(out.get("msg", ""))[:600])
                    break
                except (urllib.error.URLError, ConnectionError, TimeoutError,
                        http.client.HTTPException) as exc:
                    last_exc = exc
                    log.warning("feishu upload %s opener%d attempt%d failed: %s: %s",
                                path, oi, attempt, type(exc).__name__, str(exc)[:120])
            if out is not None:
                break
        if out is None:
            raise last_exc or FeishuAPIError(0, "upload failed: no response")
        return out

    async def upload_image(self, path: Path) -> str:
        token = await self._tenant_token()
        data = Path(path).read_bytes()
        if len(data) > 10 * 1024 * 1024:
            raise FeishuAPIError(0, "image exceeds Feishu 10 MiB limit")
        def make_body():
            boundary = "----m2l" + uuid.uuid4().hex
            body = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"image_type\"\r\n\r\nmessage\r\n"
                    f"--{boundary}\r\nContent-Disposition: form-data; name=\"image\"; "
                    f"filename=\"{Path(path).name}\"\r\nContent-Type: application/octet-stream\r\n\r\n").encode() \
                + data + f"\r\n--{boundary}--\r\n".encode()
            return body, f"multipart/form-data; boundary={boundary}"

        out = await asyncio.to_thread(self._upload_sync, "/open-apis/im/v1/images",
                                      make_body, token)
        if out.get("code") != 0:
            raise FeishuAPIError(int(out.get("code", -1)), out.get("msg", ""))
        return (out.get("data") or {}).get("image_key", "")

    async def upload_file(self, path: Path, file_type: str = "stream") -> str:
        """Upload a file (<=30 MiB) and return file_key. file_type: stream|mp4|opus|pdf..."""
        token = await self._tenant_token()
        data = Path(path).read_bytes()
        if len(data) > 30 * 1024 * 1024:
            raise FeishuAPIError(0, "file exceeds Feishu 30 MiB limit")
        def make_body():
            boundary = "----m2l" + uuid.uuid4().hex
            body = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"file_type\"\r\n\r\n{file_type}\r\n"
                    f"--{boundary}\r\nContent-Disposition: form-data; name=\"file_name\"\r\n\r\n{Path(path).name}\r\n"
                    f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; "
                    f"filename=\"{Path(path).name}\"\r\nContent-Type: application/octet-stream\r\n\r\n").encode() \
                + data + f"\r\n--{boundary}--\r\n".encode()
            return body, f"multipart/form-data; boundary={boundary}"

        out = await asyncio.to_thread(self._upload_sync, "/open-apis/im/v1/files",
                                      make_body, token)
        if out.get("code") != 0:
            raise FeishuAPIError(int(out.get("code", -1)), out.get("msg", ""))
        return (out.get("data") or {}).get("file_key", "")

    async def send_media_message(self, chat_id: str, kind: str, path: Path,
                                 reply_to: str = "",
                                 receive_id_type: str = "chat_id",
                                 reply_in_thread: bool = False) -> str:
        """Send a local media file natively: image | video | audio | file."""
        path = Path(path)
        if kind == "image":
            image_key = await self.upload_image(path)
            msg_type, content = "image", json.dumps({"image_key": image_key})
        elif kind == "video":
            file_key = await self.upload_file(path, "mp4")
            msg_type, content = "media", json.dumps({"file_key": file_key})
        elif kind == "audio":
            # Feishu voice bubbles require real Opus audio. TTS engines
            # emit mp3; uploading mp3 bytes declared as opus renders as
            # a file attachment (field report). Transcode first.
            opus_path, duration_ms = await _ensure_opus(path)
            if opus_path is None:
                file_key = await self.upload_file(path, "stream")
                msg_type, content = "file", json.dumps({"file_key": file_key})
            else:
                file_key = await self.upload_file(opus_path, "opus")
                payload = {"file_key": file_key}
                if duration_ms:
                    payload["duration"] = duration_ms
                msg_type, content = "audio", json.dumps(payload)
        else:
            file_key = await self.upload_file(path, "stream")
            msg_type, content = "file", json.dumps({"file_key": file_key})
        send_uuid = uuid.uuid4().hex
        if reply_to:
            out = await self._call("POST", f"/open-apis/im/v1/messages/{reply_to}/reply",
                                   _reply_payload(msg_type, content, reply_in_thread, send_uuid))
        else:
            out = await self._call(
                "POST", f"/open-apis/im/v1/messages?receive_id_type={receive_id_type}",
                {"receive_id": chat_id, "msg_type": msg_type, "content": content,
                 "uuid": send_uuid})
        return (out.get("data") or {}).get("message_id", "")

    async def bot_info(self) -> dict:
        out = await self._call("GET", "/open-apis/bot/v3/info")
        return out.get("data") or {}
    # -- v16 best-effort APIs (each needs its own Feishu scope; callers
    #    report the missing scope instead of failing silently) -------------
    async def urgent_message(self, message_id: str, user_ids: list[str],
                             level: str = "app") -> dict:
        path = {"app": "urgent_app", "sms": "urgent_sms",
                "phone": "urgent_phone"}.get(level, "urgent_app")
        return await self._call(
            "POST", f"/open-apis/im/v1/messages/{message_id}/{path}",
            {"user_id_list": user_ids})

    async def create_chat(self, name: str, user_ids: list[str]) -> dict:
        out = await self._call(
            "POST", "/open-apis/im/v1/chats?user_id_type=open_id",
            {"name": name[:60], "user_id_list": user_ids})
        return out.get("data") or {}

    async def delete_chat(self, chat_id: str) -> dict:
        return await self._call("DELETE", f"/open-apis/im/v1/chats/{chat_id}")

    async def rename_chat(self, chat_id: str, name: str) -> dict:
        return await self._call("PUT", f"/open-apis/im/v1/chats/{chat_id}",
                                {"name": name[:60]})

    async def get_chat(self, chat_id: str) -> dict:
        out = await self._call("GET", f"/open-apis/im/v1/chats/{chat_id}")
        return out.get("data") or {}

    async def get_announcement(self, chat_id: str) -> dict:
        out = await self._call(
            "GET", f"/open-apis/im/v1/chats/{chat_id}/announcement")
        return out.get("data") or {}

    async def set_announcement(self, chat_id: str, content: str) -> dict:
        return await self._call(
            "PUT", f"/open-apis/im/v1/chats/{chat_id}/announcement",
            {"content": content})

    async def list_chat_tabs(self, chat_id: str) -> dict:
        out = await self._call(
            "GET", f"/open-apis/im/v1/chats/{chat_id}/tabs")
        return out.get("data") or {}

    async def create_chat_tab(self, chat_id: str, name: str, url: str) -> dict:
        return await self._call(
            "POST", f"/open-apis/im/v1/chats/{chat_id}/tabs",
            {"tab_name": name[:30], "tab_content": url})

    async def delete_chat_tab(self, chat_id: str, tab_id: str) -> dict:
        return await self._call(
            "DELETE", f"/open-apis/im/v1/chats/{chat_id}/tabs/{tab_id}")

    async def create_whiteboard(self, title: str) -> dict:
        out = await self._call("POST", "/open-apis/board/v1/whiteboards",
                               {"title": title[:60]})
        return out.get("data") or {}

    async def list_doc_comments(self, file_token: str,
                                file_type: str = "docx") -> dict:
        out = await self._call(
            "GET",
            f"/open-apis/drive/v1/files/{file_token}/comments?file_type={file_type}")
        return out.get("data") or {}

    async def list_chat_messages(self, chat_id: str, limit: int = 20) -> dict:
        out = await self._call(
            "GET",
            "/open-apis/im/v1/messages?container_id_type=chat"
            f"&container_id={chat_id}&page_size={max(1, min(50, limit))}"
            "&sort_type=ByCreateTimeDesc")
        return out.get("data") or {}

    async def exchange_user_token(self, code: str) -> dict:
        out = await self._call(
            "POST", "/open-apis/authen/v1/access_token",
            {"grant_type": "authorization_code", "code": code})
        return out.get("data") or {}

