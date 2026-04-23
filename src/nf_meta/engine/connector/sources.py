"""
Source primitives: produce streams of row dicts for the connector pipeline.

FileGlob    — one row per file matching a glob; injects _stem and _path.
TabularFile — one row per row in a CSV/TSV with a header.
"""
import csv
import glob as glob_
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Iterator, Literal

from pydantic import BaseModel


class Source(BaseModel, ABC):
    type: str

    @abstractmethod
    def rows(self) -> Iterator[dict]: ...


class FileGlob(Source):
    type: Literal["file_glob"]
    pattern: str

    def rows(self) -> Iterator[dict]:
        matches = sorted(glob_.glob(self.pattern))
        if not matches:
            raise ValueError(f"no files match pattern: {self.pattern}")
        for m in matches:
            p = Path(m).resolve()
            yield {"_stem": p.stem, "_path": str(p), "_name": p.name}


class TabularFile(Source):
    type: Literal["tabular"]
    path: str
    delimiter: str = "\t"

    def rows(self) -> Iterator[dict]:
        p = Path(self.path)
        if not p.exists():
            raise FileNotFoundError(f"tabular source missing: {p}")
        with p.open() as f:
            reader = csv.DictReader(f, delimiter=self.delimiter)
            yield from reader


_REGISTRY: dict[str, type[Source]] = {
    "file_glob": FileGlob,
    "tabular": TabularFile,
}


def build_source(data: dict) -> Source:
    type_name = data.get("type")
    if type_name not in _REGISTRY:
        raise ValueError(f"unknown source type: {type_name!r}. Known: {list(_REGISTRY)}")
    return _REGISTRY[type_name](**data)
