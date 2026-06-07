"""Tests for TTL + LRU eviction."""

import time
import pytest
from modelcache.manager.ttl_manager import TTLManager


def test_entry_not_expired_immediately():
    mgr = TTLManager(default_ttl=60)
    mgr.register("key1")
    assert not mgr.is_expired("key1")


def test_entry_expires_after_ttl():
    mgr = TTLManager(default_ttl=1, cleanup_interval=0)
    mgr.register("key1")
    time.sleep(1.1)
    assert mgr.is_expired("key1")


def test_ttl_zero_never_expires():
    mgr = TTLManager(default_ttl=0)
    mgr.register("key1")
    time.sleep(0.1)
    assert not mgr.is_expired("key1")


def test_lru_eviction():
    mgr = TTLManager(default_ttl=0, max_size=3, cleanup_interval=0)
    mgr.register("a")
    mgr.register("b")
    mgr.register("c")
    mgr.register("d")  # should evict "a"
    assert mgr.is_expired("a")  # no longer tracked = treated as expired
    assert not mgr.is_expired("b")


def test_purge_expired():
    mgr = TTLManager(default_ttl=1, cleanup_interval=0)
    mgr.register("x")
    mgr.register("y")
    time.sleep(1.1)
    count = mgr.purge_expired()
    assert count == 2


def test_stats():
    mgr = TTLManager(default_ttl=60, max_size=100)
    mgr.register("k1")
    mgr.register("k2")
    stats = mgr.stats()
    assert stats["total_entries"] == 2
    assert stats["active_entries"] == 2