"""
Op primitives: transform streams of row dicts.

Join    — inner-join two streams on (left_on, right_on); strict: every left row
          must match exactly one right row.
Explode — expand one stream's column into N rows, splitting on a delimiter.
"""
from abc import ABC, abstractmethod
from typing import Any, Literal

from pydantic import BaseModel, Field


class Op(BaseModel, ABC):
    type: str
    as_: str = Field(alias="as")

    model_config = {"populate_by_name": True}

    @abstractmethod
    def apply(self, streams: dict[str, list[dict]]) -> list[dict]: ...


class Join(Op):
    type: Literal["join"]
    left: str
    right: str
    left_on: str
    right_on: str

    def apply(self, streams: dict[str, list[dict]]) -> list[dict]:
        if self.left not in streams:
            raise ValueError(f"Join.left: unknown stream {self.left!r}")
        if self.right not in streams:
            raise ValueError(f"Join.right: unknown stream {self.right!r}")

        right_index: dict[Any, dict] = {}
        for r in streams[self.right]:
            key = r.get(self.right_on)
            if key in right_index:
                raise ValueError(
                    f"duplicate key {key!r} on right side column {self.right_on!r}"
                )
            right_index[key] = r

        out = []
        for l in streams[self.left]:
            key = l.get(self.left_on)
            if key not in right_index:
                raise ValueError(
                    f"no matching right row for left {self.left_on}={key!r} "
                    f"(available: {sorted(right_index)})"
                )
            out.append({**l, **right_index[key]})
        return out


class Explode(Op):
    type: Literal["explode"]
    source: str
    column: str
    delimiter: str = ";"

    def apply(self, streams: dict[str, list[dict]]) -> list[dict]:
        if self.source not in streams:
            raise ValueError(f"Explode.source: unknown stream {self.source!r}")
        out = []
        for r in streams[self.source]:
            if self.column not in r:
                raise ValueError(
                    f"Explode.column {self.column!r} not present in row: {list(r)}"
                )
            for v in str(r[self.column]).split(self.delimiter):
                v = v.strip()
                if not v:
                    continue
                out.append({**r, self.column: v})
        return out


_REGISTRY: dict[str, type[Op]] = {
    "join": Join,
    "explode": Explode,
}


def build_op(data: dict) -> Op:
    type_name = data.get("type")
    if type_name not in _REGISTRY:
        raise ValueError(f"unknown op type: {type_name!r}. Known: {list(_REGISTRY)}")
    return _REGISTRY[type_name](**data)
