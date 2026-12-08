from abc import ABC

from backends.backend_provider import get_backend


class TableAction(ABC):
    def __init__(
        self,
        full_table_name: str,
    ):
        self._backend = get_backend()
        self._table_name = full_table_name
