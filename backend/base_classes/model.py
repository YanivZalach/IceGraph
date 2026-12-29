import reprlib
from typing import Any

from pydantic import BaseModel, ConfigDict, ValidationError, model_validator

MAX_SHOWN_CHARACTERS = 120
VALUELESS_ERROR_TYPES = {"missing", "extra_forbidden"}
VALUE_REPR = reprlib.Repr(maxstring=MAX_SHOWN_CHARACTERS, maxother=MAX_SHOWN_CHARACTERS)


class ModelDataError(Exception):
    pass


class IceGraphModel(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", arbitrary_types_allowed=True, validate_assignment=True, hide_input_in_errors=True)

    @model_validator(mode="wrap")
    @classmethod
    def _report_invalid_data(cls, data: Any, handler: Any) -> Any:
        try:
            return handler(data)

        except ValidationError as error:
            raise ModelDataError(_describe_first_error(cls, error)) from None


class FrozenIceGraphModel(IceGraphModel):
    model_config = ConfigDict(frozen=True)

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError(f"{type(self).__name__} is frozen, cannot set {name}")


def _describe_first_error(model: type[BaseModel], error: ValidationError) -> str:
    details = error.errors(include_url=False)[0]
    location = ".".join(str(part) for part in (model.__name__, *details["loc"]))
    message = f"Invalid data for {location[:MAX_SHOWN_CHARACTERS]}: {details['msg']}"

    field = model.model_fields.get(details["loc"][0]) if details["loc"] else None
    if field is None or not field.repr or details["type"] in VALUELESS_ERROR_TYPES:
        return message

    return f"{message}, got {VALUE_REPR.repr(details['input'])[:MAX_SHOWN_CHARACTERS]}"
