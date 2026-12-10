from __future__ import annotations

import json
import logging
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from threading import Lock
from time import monotonic
from typing import Any, Iterable
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import urlopen


logger = logging.getLogger(__name__)


def https_url(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    try:
        parts = urlsplit(value)
        if parts.scheme == "https" and parts.hostname and parts.username is None:
            return value
    except ValueError:
        pass
    return None


def fetch_json(endpoint: str, params: dict[str, Any]) -> dict[str, Any]:
    with urlopen(f"{endpoint}?{urlencode(params, doseq=True)}", timeout=4) as response:
        payload = json.load(response)
    return payload if isinstance(payload, dict) else {}


class KOLAvatars:
    def __init__(self, youtube_api_key: str) -> None:
        self.youtube_api_key = youtube_api_key
        self.cache: OrderedDict[str, tuple[float, str | None]] = OrderedDict()
        self.pending: set[str] = set()
        self.lock = Lock()
        self.background = ThreadPoolExecutor(max_workers=4, thread_name_prefix="kol-avatar")

    def close(self) -> None:
        self.background.shutdown(wait=True, cancel_futures=True)

    def cached_many(self, kol_ids: Iterable[str]) -> tuple[dict[str, str], bool]:
        avatars = {}
        pending = False
        now = monotonic()
        with self.lock:
            for kol_id in kol_ids:
                expiry, url = self.cache.get(kol_id, (0, None))
                if url and expiry > now:
                    avatars[kol_id] = url
                    self.cache.move_to_end(kol_id)
                pending = pending or kol_id in self.pending
        return avatars, pending

    def get_many(self, kol_ids: Iterable[str], *, wait: bool = True) -> dict[str, str | None]:
        avatars: dict[str, str | None] = {}
        missing: dict[str, list[str]] = {"bluesky": [], "youtube": []}
        now = monotonic()
        with self.lock:
            for kol_id in dict.fromkeys(kol_ids):
                platform, _, native_id = kol_id.partition(":")
                if platform == "bluesky" and not native_id.startswith("did:"):
                    continue
                if platform == "youtube" and (not self.youtube_api_key or not native_id.startswith("UC")):
                    continue
                if platform not in missing:
                    continue
                cached = self.cache.get(kol_id)
                if cached is not None and cached[0] > now:
                    avatars[kol_id] = cached[1]
                    self.cache.move_to_end(kol_id)
                elif kol_id not in self.pending and (wait or len(self.pending) < 200):
                    missing[platform].append(native_id)
                    self.pending.add(kol_id)

        batches = []
        for platform, size in (("bluesky", 25), ("youtube", 50)):
            ids = missing[platform]
            batches.extend((platform, ids[start:start + size]) for start in range(0, len(ids), size))
        if batches:
            if wait:
                with ThreadPoolExecutor(max_workers=min(4, len(batches))) as executor:
                    for results in executor.map(self._fetch_batch, batches):
                        avatars.update(results)
            else:
                for batch in batches:
                    self.background.submit(self._fetch_batch, batch)
        return avatars

    def _fetch_batch(self, batch: tuple[str, list[str]]) -> dict[str, str | None]:
        platform, ids = batch
        avatars: dict[str, str | None] = {f"{platform}:{native_id}": None for native_id in ids}
        retry_after = 120
        try:
            if platform == "bluesky":
                payload = fetch_json("https://public.api.bsky.app/xrpc/app.bsky.actor.getProfiles", {"actors": ids})
                for profile in payload.get("profiles", []):
                    kol_id = f"bluesky:{profile.get('did')}"
                    if kol_id in avatars:
                        avatars[kol_id] = https_url(profile.get("avatar"))
            else:
                payload = fetch_json("https://www.googleapis.com/youtube/v3/channels", {
                    "part": "snippet", "id": ",".join(ids), "key": self.youtube_api_key,
                    "fields": "items(id,snippet(thumbnails))",
                })
                for channel in payload.get("items", []):
                    kol_id = f"youtube:{channel.get('id')}"
                    if kol_id in avatars:
                        thumbnails = channel.get("snippet", {}).get("thumbnails", {})
                        for size in ("medium", "default", "high"):
                            url = https_url(thumbnails.get(size, {}).get("url"))
                            if url:
                                avatars[kol_id] = url
                                break
        except HTTPError as error:
            logger.warning("Avatar lookup for %s returned HTTP %s", platform, error.code)
            if error.code not in (401, 403, 429):
                retry_after = 10
        except (OSError, ValueError, TypeError, AttributeError) as error:
            logger.warning("Avatar lookup for %s failed (%s)", platform, type(error).__name__)
            retry_after = 10
        finally:
            now = monotonic()
            with self.lock:
                for kol_id, url in avatars.items():
                    self.cache[kol_id] = (now + (3600 if url else retry_after), url)
                    self.cache.move_to_end(kol_id)
                    self.pending.discard(kol_id)
                while len(self.cache) > 4096:
                    self.cache.popitem(last=False)
        return avatars
