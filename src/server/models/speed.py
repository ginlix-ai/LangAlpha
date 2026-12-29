"""The speed field as requests take it and responses give it."""

from __future__ import annotations

from typing import Any, Optional

from pydantic import BaseModel, TypeAdapter, computed_field, model_validator

from src.llms.preferences import Speed


_FAST_MODE: TypeAdapter[Optional[bool]] = TypeAdapter(Optional[bool])


class AsksSpeed(BaseModel):
    """A request with a ``speed`` field of its own. ``fast_mode`` is how the
    phone app asks for one, from before Flex: true is Fast, false Standard."""

    @model_validator(mode="before")
    @classmethod
    def _speed_of_fast_mode(cls, data: Any) -> Any:
        if not isinstance(data, dict) or "fast_mode" not in data:
            return data
        data = dict(data)
        fast = _FAST_MODE.validate_python(data.pop("fast_mode"))
        if "speed" not in data:
            data["speed"] = fast if fast is None else "fast" if fast else "standard"
        return data


class ShowsSpeed(BaseModel):
    """A response with a ``speed``, and the ``fast_mode`` the phone app reads."""

    speed: Optional[Speed] = None

    @computed_field(description="Whether `speed` is `fast`; null where it is null.")
    @property
    def fast_mode(self) -> Optional[bool]:
        return None if self.speed is None else self.speed == "fast"
