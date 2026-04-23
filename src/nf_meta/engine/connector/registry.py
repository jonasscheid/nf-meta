"""
Scans ./connectors/*.yaml (or wherever the metapipeline YAML lives), returns
ConnectorDef instances indexed by id. Missing dir is treated as empty registry,
not an error — lets users adopt connectors incrementally.
"""
from pathlib import Path

import yaml

from .models import ConnectorDef


class ConnectorRegistry:
    def __init__(self, connectors: dict[str, ConnectorDef]):
        self._connectors = connectors

    @classmethod
    def from_dir(cls, path: Path) -> "ConnectorRegistry":
        path = Path(path)
        connectors: dict[str, ConnectorDef] = {}
        if not path.exists():
            return cls(connectors)
        for f in sorted(path.glob("*.yaml")) + sorted(path.glob("*.yml")):
            with f.open() as fp:
                data = yaml.safe_load(fp)
            d = ConnectorDef.model_validate(data)
            if d.id in connectors:
                raise ValueError(
                    f"duplicate connector id {d.id!r} in {f.name} (already defined)"
                )
            connectors[d.id] = d
        return cls(connectors)

    def get(self, connector_id: str) -> ConnectorDef:
        if connector_id not in self._connectors:
            raise KeyError(
                f"unknown connector id {connector_id!r}. "
                f"Known: {sorted(self._connectors)}"
            )
        return self._connectors[connector_id]

    def all_ids(self) -> list[str]:
        return sorted(self._connectors)
