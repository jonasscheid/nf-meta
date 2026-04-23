import textwrap
import pytest
from nf_meta.engine.adapter.registry import AdapterRegistry


@pytest.fixture
def adapter_dir(tmp_path):
    d = tmp_path / "adapters"
    d.mkdir()
    return d


def write_adapter(d, name, body):
    (d / name).write_text(textwrap.dedent(body))


def test_loads_one_adapter(adapter_dir):
    write_adapter(adapter_dir, "a.yaml", """
        id: my_adapter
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
    reg = AdapterRegistry.from_dir(adapter_dir)
    a = reg.get("my_adapter")
    assert a.id == "my_adapter"


def test_missing_id_raises(adapter_dir):
    reg = AdapterRegistry.from_dir(adapter_dir)
    with pytest.raises(KeyError, match="unknown adapter id"):
        reg.get("nope")


def test_duplicate_id_raises(adapter_dir):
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
    write_adapter(adapter_dir, "a.yaml", body)
    write_adapter(adapter_dir, "b.yaml", body)
    with pytest.raises(ValueError, match="duplicate adapter id"):
        AdapterRegistry.from_dir(adapter_dir)


def test_missing_dir_is_empty_registry(tmp_path):
    """Absent adapters/ dir is NOT an error — just an empty registry."""
    reg = AdapterRegistry.from_dir(tmp_path / "does_not_exist")
    assert reg.all_ids() == []


def test_all_ids_lists_adapters(adapter_dir):
    write_adapter(adapter_dir, "a.yaml", """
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
    reg = AdapterRegistry.from_dir(adapter_dir)
    assert reg.all_ids() == ["one"]
