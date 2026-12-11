from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Dict, List

from base_classes.base_file import BaseFile
from base_classes.table_action import TableAction


@dataclass(frozen=True)
class FilesCollection:
    files: List[BaseFile] = field(default_factory=list)
    errors: Dict[str, List[str]] = field(default_factory=dict)
    warnings: Dict[str, List[str]] = field(default_factory=dict)
    data_files_cutoff_reached: bool = False


class Collector(TableAction, ABC):
    @abstractmethod
    def collect(self) -> FilesCollection:
        pass
