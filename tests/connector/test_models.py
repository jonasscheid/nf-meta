import pytest
from nf_meta.engine.connector.models import (
    VersionRequirement,
    ConnectorParameter,
    ConnectorDef,
    ConnectorUse,
)


class TestVersionRequirement:
    def test_accepts_in_range(self):
        req = VersionRequirement(name="p", version=">=1.0,<2.0")
        class W: name = "p"; version = "1.5.0"
        ok, msg = req.accepts(W())
        assert ok and msg is None

    def test_rejects_out_of_range(self):
        req = VersionRequirement(name="p", version=">=1.0,<2.0")
        class W: name = "p"; version = "2.5.0"
        ok, msg = req.accepts(W())
        assert not ok and "does not satisfy" in msg

    def test_rejects_name_mismatch(self):
        req = VersionRequirement(name="p", version=">=1.0")
        class W: name = "q"; version = "1.5"
        ok, msg = req.accepts(W())
        assert not ok and "q" in msg

    def test_skips_non_pep440(self):
        req = VersionRequirement(name="p", version=">=1.0")
        class W: name = "p"; version = "dev"
        ok, msg = req.accepts(W())
        assert ok and "skipped" in msg

    def test_rejects_bad_specifier(self):
        with pytest.raises(ValueError, match="Invalid version specifier"):
            VersionRequirement(name="p", version="not-a-specifier***")


class TestConnectorDef:
    def test_loads_minimal(self):
        d = ConnectorDef(
            id="x",
            version="0.1.0",
            requires={
                "source": {"name": "a", "version": ">=1.0"},
                "target": {"name": "b", "version": ">=1.0"},
            },
            parameters={},
            sources={"hits": {"type": "file_glob", "pattern": "*.tsv"}},
            pipeline=[],
            columns={"sample": "${hits._stem}"},
        )
        assert d.id == "x"
        assert d.requires["source"].name == "a"

    def test_requires_source_and_target(self):
        with pytest.raises(ValueError, match="source"):
            ConnectorDef(
                id="x", version="0.1.0",
                requires={"target": {"name": "b", "version": ">=1.0"}},
                parameters={},
                sources={"h": {"type": "file_glob", "pattern": "*.tsv"}},
                pipeline=[],
                columns={"s": "x"},
            )

    def test_column_refs_validated(self):
        """A column template referencing an unknown stream must fail at load."""
        with pytest.raises(ValueError, match="unknown stream"):
            ConnectorDef(
                id="x", version="0.1.0",
                requires={"source": {"name": "a", "version": ">=1.0"},
                          "target": {"name": "b", "version": ">=1.0"}},
                parameters={},
                sources={"hits": {"type": "file_glob", "pattern": "*.tsv"}},
                pipeline=[],
                columns={"sample": "${unknown.col}"},
            )

    def test_columns_must_all_reference_one_stream(self):
        """Mixed stream refs in columns is a validation error."""
        with pytest.raises(ValueError, match="exactly one stream"):
            ConnectorDef(
                id="x", version="0.1.0",
                requires={"source": {"name": "a", "version": ">=1.0"},
                          "target": {"name": "b", "version": ">=1.0"}},
                parameters={},
                sources={"hits": {"type": "file_glob", "pattern": "*.tsv"},
                         "meta": {"type": "tabular", "path": "m.tsv"}},
                pipeline=[],
                columns={"sample": "${hits._stem}", "allele": "${meta.x}"},
            )

    def test_output_stream_inferred_from_columns(self):
        d = ConnectorDef(
            id="x", version="0.1.0",
            requires={"source": {"name": "a", "version": ">=1.0"},
                      "target": {"name": "b", "version": ">=1.0"}},
            parameters={},
            sources={"hits": {"type": "file_glob", "pattern": "*.tsv"}},
            pipeline=[],
            columns={"sample": "${hits._stem}", "path": "${hits._path}"},
        )
        assert d.output_stream == "hits"

    def test_output_stream_points_at_last_op(self):
        d = ConnectorDef(
            id="x", version="0.1.0",
            requires={"source": {"name": "a", "version": ">=1.0"},
                      "target": {"name": "b", "version": ">=1.0"}},
            parameters={},
            sources={
                "hits": {"type": "file_glob", "pattern": "*.tsv"},
                "meta": {"type": "tabular", "path": "m.tsv"},
            },
            pipeline=[{"type": "join", "left": "hits", "right": "meta",
                       "left_on": "_stem", "right_on": "Sample", "as": "joined"}],
            columns={"sample": "${joined.Sample}"},
        )
        assert d.output_stream == "joined"


class TestConnectorUse:
    def test_minimal(self):
        u = ConnectorUse(use="x", **{"with": {"metadata": "./m.tsv"}})
        assert u.use == "x"
        assert u.with_ == {"metadata": "./m.tsv"}

    def test_defaults_with_to_empty(self):
        u = ConnectorUse(use="x")
        assert u.with_ == {}


def test_transition_with_connector_use_roundtrip():
    from nf_meta.engine.models import Transition
    t = Transition(source="n01", target="n02",
                   connector=ConnectorUse(use="my_connector",
                                      **{"with": {"metadata": "./m.tsv"}}))
    dumped = t.model_dump(by_alias=True, exclude_none=True)
    assert dumped["connector"]["use"] == "my_connector"
    assert dumped["connector"]["with"] == {"metadata": "./m.tsv"}
