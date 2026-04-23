import pytest
from nf_meta.engine.connector.refs import (
    parse_metapipeline_refs,
    parse_connector_refs,
    substitute_connector_refs,
    ConnectorRefContext,
)


class TestMetapipelineRefs:
    def test_workflow_param_ref(self):
        assert parse_metapipeline_refs("${n01:params:outdir}/x") == [
            ("workflow", "n01", "outdir"),
        ]

    def test_transition_ref(self):
        assert parse_metapipeline_refs("${e01}") == [("transition", "e01", None)]

    def test_mixed(self):
        result = parse_metapipeline_refs("${n01:params:outdir}/${e02}/final")
        assert result == [
            ("workflow", "n01", "outdir"),
            ("transition", "e02", None),
        ]

    def test_no_ref(self):
        assert parse_metapipeline_refs("just a literal") == []


class TestConnectorRefs:
    def test_source_ref(self):
        assert parse_connector_refs("${source:params:outdir}") == [
            ("workflow_side", "source", "outdir"),
        ]

    def test_target_ref(self):
        assert parse_connector_refs("${target:params:input}") == [
            ("workflow_side", "target", "input"),
        ]

    def test_accepts_ref(self):
        assert parse_connector_refs("${accepts.metadata}") == [("accepts", "metadata", None)]

    def test_column_ref(self):
        assert parse_connector_refs("${joined.Sample}") == [("column", "joined", "Sample")]


class TestSubstituteConnectorRefs:
    def test_substitutes_accepts_then_workflow(self):
        ctx = ConnectorRefContext(
            source_params={"outdir": "/tmp/out"},
            target_params={},
            accepts_params={"metadata": "./meta.tsv"},
        )
        out = substitute_connector_refs(
            "${source:params:outdir}/hits + ${accepts.metadata}",
            ctx,
        )
        assert out == "/tmp/out/hits + ./meta.tsv"

    def test_substitute_missing_accepts_raises(self):
        ctx = ConnectorRefContext({}, {}, accepts_params={})
        with pytest.raises(KeyError, match="metadata"):
            substitute_connector_refs("${accepts.metadata}", ctx)

    def test_column_refs_not_substituted(self):
        """Column refs resolve later, per-row — substitute_connector_refs leaves them alone."""
        ctx = ConnectorRefContext({}, {}, accepts_params={})
        out = substitute_connector_refs("${joined.Sample}", ctx)
        assert out == "${joined.Sample}"
