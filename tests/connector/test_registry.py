import textwrap
import pytest
from nf_meta.engine.connector.registry import ConnectorRegistry


@pytest.fixture
def connector_dir(tmp_path):
    d = tmp_path / "connectors"
    d.mkdir()
    return d


def write_connector(d, name, body):
    (d / name).write_text(textwrap.dedent(body))


def test_loads_one_connector(connector_dir):
    write_connector(connector_dir, "a.yaml", """
        id: my_connector
        version: 0.1.0
        requires:
          source: {name: up, version: ">=1.0"}
          target: {name: down, version: ">=1.0"}
        parameters: {}
        sources:
          hits: {type: file_glob, pattern: "*.tsv"}
        pipeline: []
        columns:
          sample: ${hits._stem}
    """)
    reg = ConnectorRegistry.from_dir(connector_dir)
    a = reg.get("my_connector")
    assert a.id == "my_connector"


def test_missing_id_raises(connector_dir):
    reg = ConnectorRegistry.from_dir(connector_dir)
    with pytest.raises(KeyError, match="unknown connector id"):
        reg.get("nope")


def test_duplicate_id_raises(connector_dir):
    body = """
        id: dup
        version: 0.1.0
        requires:
          source: {name: a, version: ">=1.0"}
          target: {name: b, version: ">=1.0"}
        parameters: {}
        sources: {h: {type: file_glob, pattern: "*.tsv"}}
        pipeline: []
        columns:
          s: ${h._stem}
    """
    write_connector(connector_dir, "a.yaml", body)
    write_connector(connector_dir, "b.yaml", body)
    with pytest.raises(ValueError, match="duplicate connector id"):
        ConnectorRegistry.from_dir(connector_dir)


def test_missing_dir_is_empty_registry(tmp_path):
    """Absent connectors/ dir is NOT an error — just an empty registry."""
    reg = ConnectorRegistry.from_dir(tmp_path / "does_not_exist")
    assert reg.all_ids() == []


def test_all_ids_lists_connectors(connector_dir):
    write_connector(connector_dir, "a.yaml", """
        id: one
        version: 0.1.0
        requires:
          source: {name: a, version: ">=1.0"}
          target: {name: b, version: ">=1.0"}
        parameters: {}
        sources: {h: {type: file_glob, pattern: "*.tsv"}}
        pipeline: []
        columns:
          s: ${h._stem}
    """)
    reg = ConnectorRegistry.from_dir(connector_dir)
    assert reg.all_ids() == ["one"]
