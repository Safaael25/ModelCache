"""
TTL (Time-To-Live) and LRU eviction manager for ModelCache.
Tracks insertion time and last-access time per cache entry.
"""

import time
import threading
import logging
from collections import OrderedDict
from typing import Optional

logger = logging.getLogger(__name__)


class TTLManager:
    """
    Manages TTL expiry and LRU eviction for cache entries.

    Args:
        default_ttl (int): seconds before an entry expires. 0 = never.
        max_size (int): max number of entries before LRU eviction. 0 = unlimited.
        cleanup_interval (int): seconds between background cleanup runs.
    """

    def __init__(
        self,
        default_ttl: int = 3600,
        max_size: int = 10000,
        cleanup_interval: int = 300,
    ):
        self.default_ttl = default_ttl
        self.max_size = max_size
        self.cleanup_interval = cleanup_interval

        # OrderedDict preserves insertion order for LRU tracking
        # Structure: { cache_key: {"inserted_at": float, "last_accessed": float, "ttl": int} }
        self._store: OrderedDict = OrderedDict()
        self._lock = threading.Lock()

        # Start background cleanup thread
        if cleanup_interval > 0:
            self._start_cleanup_thread()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def register(self, cache_key: str, ttl: Optional[int] = None) -> None:
        """Register a new cache entry."""
        ttl = ttl if ttl is not None else self.default_ttl
        now = time.time()
        with self._lock:
            self._store[cache_key] = {
                "inserted_at": now,
                "last_accessed": now,
                "ttl": ttl,
            }
            self._evict_if_needed()

    def is_expired(self, cache_key: str) -> bool:
        """Return True if the entry has expired or does not exist."""
        with self._lock:
            entry = self._store.get(cache_key)
            if entry is None:
                return True
            if entry["ttl"] == 0:
                return False  # TTL=0 means never expire
            return (time.time() - entry["inserted_at"]) > entry["ttl"]

    def touch(self, cache_key: str) -> None:
        """Update last_accessed time (called on cache hit)."""
        with self._lock:
            if cache_key in self._store:
                self._store[cache_key]["last_accessed"] = time.time()
                # Move to end = most recently used
                self._store.move_to_end(cache_key)

    def delete(self, cache_key: str) -> None:
        """Remove a single entry."""
        with self._lock:
            self._store.pop(cache_key, None)

    def get_expired_keys(self) -> list:
        """Return list of all currently expired keys."""
        now = time.time()
        expired = []
        with self._lock:
            for key, entry in self._store.items():
                if entry["ttl"] > 0 and (now - entry["inserted_at"]) > entry["ttl"]:
                    expired.append(key)
        return expired

    def purge_expired(self) -> int:
        """Delete all expired entries. Returns count of deleted entries."""
        expired_keys = self.get_expired_keys()
        with self._lock:
            for key in expired_keys:
                self._store.pop(key, None)
        if expired_keys:
            logger.info(f"[TTLManager] Purged {len(expired_keys)} expired entries.")
        return len(expired_keys)

    def stats(self) -> dict:
        """Return current stats for monitoring."""
        with self._lock:
            total = len(self._store)
            expired = sum(
                1 for e in self._store.values()
                if e["ttl"] > 0 and (time.time() - e["inserted_at"]) > e["ttl"]
            )
        return {
            "total_entries": total,
            "expired_entries": expired,
            "active_entries": total - expired,
            "max_size": self.max_size,
            "default_ttl": self.default_ttl,
        }

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _evict_if_needed(self) -> None:
        """Evict least-recently-used entries if over max_size. Must hold lock."""
        if self.max_size == 0:
            return
        while len(self._store) > self.max_size:
            evicted_key, _ = self._store.popitem(last=False)  # LRU = first item
            logger.debug(f"[TTLManager] LRU evicted: {evicted_key}")

    def _start_cleanup_thread(self) -> None:
        """Start a daemon thread that periodically purges expired entries."""
        def _cleanup_loop():
            while True:
                time.sleep(self.cleanup_interval)
                try:
                    self.purge_expired()
                except Exception as e:
                    logger.error(f"[TTLManager] Cleanup error: {e}")

        thread = threading.Thread(target=_cleanup_loop, daemon=True)
        thread.start()
        logger.info(
            f"[TTLManager] Background cleanup started "
            f"(interval={self.cleanup_interval}s)."
        )