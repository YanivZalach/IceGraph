import threading

import arrow

from backends.backend_provider import get_backend
from base_classes.model import IceGraphModel
from base_classes.utils import timed
from env import Env
from metrics import table_list_cache_reads_total


class CacheEntry(IceGraphModel):
    timestamp: arrow.Arrow
    tables: list[str]


class TableListCatalog:
    _cache: CacheEntry | None = None
    _cache_write_lock = threading.Lock()

    def __init__(self):
        self._backend = get_backend()

    @timed
    def collect(self) -> list[str]:
        fresh_tables = self._fresh_cached_tables()

        if fresh_tables is not None:
            table_list_cache_reads_total.inc()

            return fresh_tables

        with TableListCatalog._cache_write_lock:
            fresh_tables = self._fresh_cached_tables()
            if fresh_tables is not None:
                table_list_cache_reads_total.inc()

                return fresh_tables

            cache_entry = self._collect_candidates()
            TableListCatalog._cache = cache_entry

        return cache_entry.tables

    @staticmethod
    def _fresh_cached_tables() -> list[str] | None:
        cache = TableListCatalog._cache
        if cache and (arrow.utcnow() - cache.timestamp).total_seconds() < Env.TABLE_LIST_CACHE_TTL_SECONDS:
            return cache.tables
        return None

    def _collect_candidates(self) -> CacheEntry:
        run_time = arrow.utcnow()

        clean_tables = self._backend.list_table_names()

        return CacheEntry(timestamp=run_time, tables=clean_tables)
