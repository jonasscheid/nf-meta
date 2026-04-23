"""
Scans ./adapters/*.yaml (or wherever the metapipeline YAML lives), returns
AdapterDef instances indexed by id. Missing dir is treated as empty registry,
not an error — lets users adopt adapters incrementally.
"""
from pathlib import Path

import yaml

from .models import AdapterDef


class AdapterRegistry:
    def __init__(self, adapters: dict[str, AdapterDef]):
        self._adapters = adapters

    @classmethod
    def from_dir(cls, path: Path) -> "AdapterRegistry":
        path = Path(path)
        adapters: dict[str, AdapterDef] = {}
        if not path.exists():
            return cls(adapters)
        for f in sorted(path.glob("*.yaml")) + sorted(path.glob("*.yml")):
            with f.open() as fp:
                data = yaml.safe_load(fp)
            d = AdapterDef.model_validate(data)
            if d.id in adapters:
                raise ValueError(
                    f"duplicate adapter id {d.id!r} in {f.name} (already defined)"
                )
            adapters[d.id] = d
        return cls(adapters)

    def get(self, adapter_id: str) -> AdapterDef:
        if adapter_id not in self._adapters:
            raise KeyError(
                f"unknown adapter id {adapter_id!r}. "
                f"Known: {sorted(self._adapters)}"
            )
        return self._adapters[adapter_id]

    def all_ids(self) -> list[str]:
        return sorted(self._adapters)
