from typing import Any, List, Optional

from pydantic import Field

from base_classes.model import IceGraphModel
from constants import FileType


class HiddenFile(IceGraphModel):
    pass


class BaseFile(IceGraphModel):
    type: FileType
    file_path: str
    child_files: List[str]
    virtual_read: bool = False
    errors: List[str] = Field(default_factory=list)
    warnings: List[str] = Field(default_factory=list)
    node_id: Optional[str] = None

    def model_post_init(self, context: Any) -> None:
        if self.node_id is None:
            self.node_id = self.file_path

    def to_dict(self):
        result_dict = {name: getattr(self, name) for name in type(self).model_fields if not isinstance(getattr(self, name), HiddenFile)}
        result_dict["type"] = result_dict["type"].value

        child_files = result_dict.pop("child_files")
        result_dict["child_files"] = child_files

        return result_dict
