"""
Pydantic models for L3 connectors:

ConnectorDef — loaded from an connector YAML in ./connectors/<id>.yaml.
ConnectorUse — lives on Transition; references an connector by id + caller-supplied params.
VersionRequirement — a (name, PEP440 specifier) pair for source/target envelope checks.
"""
from typing import Any, Dict, List, Literal, Optional

from packaging.specifiers import SpecifierSet, InvalidSpecifier
from packaging.version import Version, InvalidVersion
from pydantic import BaseModel, Field, field_validator, model_validator

from .refs import parse_connector_refs


class VersionRequirement(BaseModel):
    name: str
    version: str

    @field_validator("version")
    @classmethod
    def valid_specifier(cls, v: str) -> str:
        try:
            SpecifierSet(v)
        except InvalidSpecifier as e:
            raise ValueError(f"Invalid version specifier: {v!r} ({e})")
        return v

    def accepts(self, wf) -> tuple[bool, Optional[str]]:
        if wf.name != self.name:
            return False, f"expected pipeline {self.name!r}, got {wf.name!r}"
        try:
            v = Version(wf.version)
        except InvalidVersion:
            return True, f"workflow version {wf.version!r} is not PEP440 — envelope check skipped"
        if v not in SpecifierSet(self.version):
            return False, f"workflow version {wf.version!r} does not satisfy {self.version!r}"
        return True, None


class ConnectorParameter(BaseModel):
    description: str = ""
    type: Literal["path", "string", "integer", "float", "boolean"] = "string"
    required: bool = True
    default: Optional[Any] = None


class ConnectorDef(BaseModel):
    """
    The definition loaded from ./connectors/<id>.yaml. Immutable schema + pipeline;
    caller-specific values come in via ConnectorUse.with_.
    """
    id: str
    version: str
    requires: Dict[Literal["source", "target"], VersionRequirement]
    parameters: Dict[str, ConnectorParameter] = Field(default_factory=dict)
    sources: Dict[str, Dict[str, Any]]
    pipeline: List[Dict[str, Any]] = Field(default_factory=list)
    columns: Dict[str, str]

    output_stream: str = ""

    @model_validator(mode="after")
    def _require_both_sides(self):
        for key in ("source", "target"):
            if key not in self.requires:
                raise ValueError(f"requires must include {key!r}")
        return self

    @model_validator(mode="after")
    def _validate_columns_reference_known_streams(self):
        """
        Every column template must reference a stream (source name or op
        `as:` name) that exists, and all column-refs must agree on one stream.
        Literals (no refs) are fine and don't pin a stream.
        """
        known_streams = set(self.sources) | {
            op.get("as") for op in self.pipeline if op.get("as")
        }
        pinned: Optional[str] = None
        for col, tmpl in self.columns.items():
            for kind, head, _ in parse_connector_refs(tmpl):
                if kind == "column":
                    if head not in known_streams:
                        raise ValueError(
                            f"column {col!r}: unknown stream {head!r}. "
                            f"Known: {sorted(known_streams)}"
                        )
                    if pinned is None:
                        pinned = head
                    elif pinned != head:
                        raise ValueError(
                            f"columns must all reference exactly one stream; "
                            f"saw {pinned!r} and {head!r}"
                        )
        if pinned is None:
            if len(self.sources) == 1 and not self.pipeline:
                pinned = next(iter(self.sources))
            else:
                raise ValueError(
                    "columns reference no streams — ambiguous output. "
                    "Use at least one ${stream.col} reference."
                )
        object.__setattr__(self, "output_stream", pinned)
        return self


class ConnectorUse(BaseModel):
    """The per-transition invocation: connector id + user-supplied params."""
    use: str
    with_: Dict[str, Any] = Field(default_factory=dict, alias="with")

    model_config = {"populate_by_name": True}
