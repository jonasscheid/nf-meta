# L3 Declarative Connector Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the existing L4 (script-based) connector system with an L3 declarative connector that describes upstream→downstream glue in a reusable YAML stored in `./connectors/<id>.yaml`, invoked from the metapipeline by id.

**Architecture:** Two pydantic models (`ConnectorDef` loaded from registry YAMLs, `ConnectorUse` sitting on `Transition`), three source/op primitives (`FileGlob`, `TabularFile`, `Join`, `Explode`), a deterministic executor that materialises one output samplesheet per transition invocation. Reference grammar stays declarative across two namespaces (metapipeline: `${wf:params:k}` + `${e01}`; connector: `${source/target:params:k}`, `${self.k}`, `${src.col}`). Resume cascade preserved by folding connector identity hash into downstream `Workflow.hash()` via `${transition_id}` resolution.

**Tech Stack:** Python 3.12+, pydantic 2.x, PyYAML, stdlib csv; tests via pytest (to be added). Conda env: `nf-core` (pre-configured with Nextflow 25.10.3, editable `nf-meta` install).

---

## File Structure

**New files (connector subpackage + tests + artifacts):**
- `src/nf_meta/engine/connector/__init__.py` — public exports
- `src/nf_meta/engine/connector/refs.py` — regex + substitution for both namespaces
- `src/nf_meta/engine/connector/sources.py` — `Source` base, `FileGlob`, `TabularFile`
- `src/nf_meta/engine/connector/ops.py` — `Op` base, `Join`, `Explode`
- `src/nf_meta/engine/connector/models.py` — `VersionRequirement`, `ConnectorParameter`, `ConnectorDef`, `ConnectorUse`
- `src/nf_meta/engine/connector/registry.py` — `ConnectorRegistry` scans `./connectors/*.yaml`
- `src/nf_meta/engine/connector/executor.py` — orchestrates sources→ops→columns→TSV, computes identity hash
- `connectors/mhcquant_to_epitopeprediction.yaml` — canonical connector definition
- `examples/mhcquant_to_epitopeprediction.yml` — metapipeline YAML (small, references connector by id)
- `examples/sample_metadata.tsv` — drop-in per-sample metadata
- `tests/conftest.py` — shared fixtures (tmp paths, fixture TSVs)
- `tests/connector/__init__.py`
- `tests/connector/test_refs.py`
- `tests/connector/test_sources.py`
- `tests/connector/test_ops.py`
- `tests/connector/test_models.py`
- `tests/connector/test_registry.py`
- `tests/connector/test_executor.py`
- `tests/test_resume_cascade.py` — plumbing-level resume verification (no nextflow)

**Modified files:**
- `pyproject.toml` — add pytest to dev deps
- `src/nf_meta/engine/models.py` — remove L4 `Connector`, move `VersionRequirement` to connector subpackage, swap `Transition.connector` type to `Optional[ConnectorUse]`, extend `REF_PATTERN` to recognise `${transition_id}`
- `src/nf_meta/engine/graph.py` — rewrite `validate_connector_envelope` to dereference through registry, loosen `validate_param_references` to accept `${transition_id}`
- `src/nf_meta/engine/runner.py` — delete all L4 helpers (`_run_connector`, `_apply_connector_overrides`, `_resolve_connector_inputs`, `_hash_connector_inputs`, `_connector_dir`), replace with `_execute_connectors_for(wf, graph)` using `ConnectorExecutor`; extend `_resolve_param_references` to substitute `${transition_id}` from a runtime bindings dict

**Deleted files:**
- `connectors/mhcquant_to_epitopeprediction.py` — the L4 script (replaced by YAML)
- `tests/smoke_resume.py` — replaced by new `test_resume_cascade.py`

---

## Task 0: Setup — test runner + clean slate

**Files:**
- Modify: `pyproject.toml`
- Delete: `connectors/mhcquant_to_epitopeprediction.py`, `tests/smoke_resume.py`, `examples/mhcquant_to_epitopeprediction.yml`

- [ ] **Step 1: Add pytest to dev deps**

Run:
```bash
conda run -n nf-core pip install pytest
```

Edit `pyproject.toml`:
```toml
[dependency-groups]
dev = [
    "twine>=6.2.0",
    "pytest>=8.0.0",
]
```

- [ ] **Step 2: Verify pytest runs**

Run: `conda run -n nf-core pytest --version`
Expected: `pytest 8.x.x`

- [ ] **Step 3: Delete L4 artifacts**

Run:
```bash
rm -f connectors/mhcquant_to_epitopeprediction.py
rm -f tests/smoke_resume.py
rm -f examples/mhcquant_to_epitopeprediction.yml
rmdir connectors examples 2>/dev/null || true
```

- [ ] **Step 4: Strip L4 runner code**

Edit `src/nf_meta/engine/runner.py` — remove these methods entirely (they'll be re-added L3-style in Task 10):
`_resolve_connector_inputs`, `_hash_connector_inputs`, `_connector_dir`, `_run_connector`, `_apply_connector_overrides`

In `run()`, remove the line calling `self._apply_connector_overrides(...)`. Leave the rest of `run()` as-is.

Remove the `Connector, Transition` import from `from nf_meta.engine.models import ...` — keep only `Workflow, GlobalOptions`.

Remove `import json` (no longer used after L4 removal — but double-check before deleting).

- [ ] **Step 5: Strip L4 model code**

Edit `src/nf_meta/engine/models.py`:
- Delete the `class Connector(BaseModel):` block entirely.
- Delete the `class VersionRequirement(BaseModel):` block entirely (it moves to connector subpackage in Task 5).
- Change `Transition.connector: Optional[Connector] = None` → delete the `connector` field from `Transition` (re-added in Task 8).
- Leave `REF_PATTERN` untouched (extended in Task 2).
- Leave the `Workflow.params: dict[str, Any]` fix in place — it's unrelated to L4.

- [ ] **Step 6: Strip L4 graph code**

Edit `src/nf_meta/engine/graph.py`:
- Delete the `validate_connector_envelope` method.
- Remove the line that calls it from `validate()`: `for e in self.G.edges: tr = self.get_transition(*e); self.validate_connector_envelope(tr)`
- Keep `incoming_transitions` — still needed for L3.

- [ ] **Step 7: Verify existing tests still import**

Run: `conda run -n nf-core python -c "from nf_meta.engine.models import Workflow, Transition, MetaworkflowConfig; from nf_meta.engine.graph import MetaworkflowGraph; from nf_meta.engine.runner import SimplePythonRunner; print('ok')"`
Expected: `ok`

- [ ] **Step 8: Commit teardown**

```bash
git add -A
git commit -m "remove L4 connector scaffolding ahead of L3 rewrite"
```

---

## Task 1: Scaffold connector subpackage

**Files:**
- Create: `src/nf_meta/engine/connector/__init__.py`
- Create: `tests/__init__.py`, `tests/connector/__init__.py`
- Create: `tests/conftest.py`

- [ ] **Step 1: Create empty package files**

```bash
mkdir -p src/nf_meta/engine/connector tests/connector
touch src/nf_meta/engine/connector/__init__.py tests/__init__.py tests/connector/__init__.py
```

- [ ] **Step 2: Write conftest.py with a tsv-writer fixture**

Create `tests/conftest.py`:
```python
import csv
from pathlib import Path
import pytest


@pytest.fixture
def tsv_factory(tmp_path):
    """Writes a TSV from a list of dicts; returns the path."""
    def _write(name: str, rows: list[dict], delimiter: str = "\t") -> Path:
        p = tmp_path / name
        with p.open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0]), delimiter=delimiter)
            writer.writeheader()
            writer.writerows(rows)
        return p
    return _write


@pytest.fixture
def fake_mhcquant_outdir(tmp_path, tsv_factory):
    """Mimics a mhcquant outdir with 3 per-sample result TSVs at root."""
    outdir = tmp_path / "mhcquant_out"
    outdir.mkdir()
    for sample in ["HepG2_A_1", "HepG2_A_2", "HepG2_A_3"]:
        p = outdir / f"{sample}.tsv"
        with p.open("w") as f:
            f.write("peptidoform\tsequence\tscore\n")
            f.write(f"PEPTIDE1\tPEPTIDE1\t0.01\n")
            f.write(f"PEPTIDE2\tPEPTIDE2\t0.02\n")
    return outdir
```

- [ ] **Step 3: Verify pytest discovers the fixtures**

Run: `conda run -n nf-core pytest tests/ --collect-only -q`
Expected: no tests collected (empty) but no errors loading conftest

- [ ] **Step 4: Commit scaffolding**

```bash
git add src/nf_meta/engine/connector/__init__.py tests/__init__.py tests/connector/__init__.py tests/conftest.py
git commit -m "scaffold connector subpackage + test harness"
```

---

## Task 2: Reference grammar

**Files:**
- Create: `src/nf_meta/engine/connector/refs.py`
- Create: `tests/connector/test_refs.py`
- Modify: `src/nf_meta/engine/models.py` (extend `REF_PATTERN`)

- [ ] **Step 1: Write failing tests for metapipeline-level refs**

Create `tests/connector/test_refs.py`:
```python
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

    def test_self_ref(self):
        assert parse_connector_refs("${self.metadata}") == [("self", "metadata", None)]

    def test_column_ref(self):
        assert parse_connector_refs("${joined.Sample}") == [("column", "joined", "Sample")]


class TestSubstituteConnectorRefs:
    def test_substitutes_self_then_workflow(self):
        ctx = ConnectorRefContext(
            source_params={"outdir": "/tmp/out"},
            target_params={},
            self_params={"metadata": "./meta.tsv"},
        )
        out = substitute_connector_refs(
            "${source:params:outdir}/hits + ${self.metadata}",
            ctx,
        )
        assert out == "/tmp/out/hits + ./meta.tsv"

    def test_substitute_missing_self_raises(self):
        ctx = ConnectorRefContext({}, {}, self_params={})
        with pytest.raises(KeyError, match="metadata"):
            substitute_connector_refs("${self.metadata}", ctx)

    def test_column_refs_not_substituted(self):
        """Column refs resolve later, per-row — substitute_connector_refs leaves them alone."""
        ctx = ConnectorRefContext({}, {}, self_params={})
        out = substitute_connector_refs("${joined.Sample}", ctx)
        assert out == "${joined.Sample}"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `conda run -n nf-core pytest tests/connector/test_refs.py -v`
Expected: collection error — `ModuleNotFoundError: No module named 'nf_meta.engine.connector.refs'`

- [ ] **Step 3: Implement refs.py**

Create `src/nf_meta/engine/connector/refs.py`:
```python
"""
Two separate reference grammars — one for metapipeline YAML, one for connector YAML.

Metapipeline:
  ${<wf_id>:params:<key>}  — existing, cross-workflow param
  ${<transition_id>}       — NEW, resolves to a transition's connector output path

Connector:
  ${source:params:<key>}   — source workflow of the containing transition
  ${target:params:<key>}   — target workflow
  ${self.<name>}           — caller-supplied parameter from `with:` block
  ${<src_name>.<col>}      — column from a named source/op result (rendered per-row later)
"""
import re
from dataclasses import dataclass
from typing import Optional


# Metapipeline: ${X:params:Y} or ${X}
# group(1) = identifier; group(2) = param key if :params: form, else None
METAPIPELINE_PATTERN = re.compile(r"\$\{([^:}.]+)(?::params:([^}]+))?\}")

# Connector: ${X:params:Y}, ${X.Y}, or bare ${X} (bare is allowed for extension — unused today)
# group(1) = head; group(2) = param key if :params:; group(3) = suffix key if .form
CONNECTOR_PATTERN = re.compile(r"\$\{([a-zA-Z_][a-zA-Z0-9_-]*)(?::params:([^}]+)|\.([^}]+))?\}")


def parse_metapipeline_refs(value: str) -> list[tuple[str, str, Optional[str]]]:
    """
    Extract metapipeline references from a string.
    Returns list of (kind, id, key) where kind is 'workflow' or 'transition'.
    For transitions, key is None.
    """
    out = []
    for m in METAPIPELINE_PATTERN.finditer(str(value)):
        ident, key = m.group(1), m.group(2)
        if key is None:
            out.append(("transition", ident, None))
        else:
            out.append(("workflow", ident, key))
    return out


def parse_connector_refs(value: str) -> list[tuple[str, str, Optional[str]]]:
    """
    Extract connector references. Returns (kind, head, key) tuples where kind is:
      'workflow_side' for source/target (head='source' or 'target')
      'self'          for ${self.<name>}
      'column'        for ${<src>.<col>}
      'bare'          for ${<X>} with no suffix
    """
    out = []
    for m in CONNECTOR_PATTERN.finditer(str(value)):
        head = m.group(1)
        param_key = m.group(2)
        dot_key = m.group(3)
        if param_key is not None:
            # source/target/any workflow-side ref
            out.append(("workflow_side", head, param_key))
        elif dot_key is not None:
            if head == "self":
                out.append(("self", dot_key, None))
            else:
                out.append(("column", head, dot_key))
        else:
            out.append(("bare", head, None))
    return out


@dataclass
class ConnectorRefContext:
    """Values the connector's non-column refs resolve against."""
    source_params: dict
    target_params: dict
    self_params: dict


def substitute_connector_refs(value: str, ctx: ConnectorRefContext) -> str:
    """
    Resolve ${source/target:params:…} and ${self.…} references against the context.
    Column refs (${src.col}) are left alone — they resolve per-row at render time.
    """
    def repl(m: re.Match) -> str:
        head = m.group(1)
        param_key = m.group(2)
        dot_key = m.group(3)

        if param_key is not None:
            if head == "source":
                if param_key not in ctx.source_params:
                    raise KeyError(f"source.params.{param_key} — unknown")
                return str(ctx.source_params[param_key])
            if head == "target":
                if param_key not in ctx.target_params:
                    raise KeyError(f"target.params.{param_key} — unknown")
                return str(ctx.target_params[param_key])
            # Any other head with :params: is left alone (shouldn't normally appear)
            return m.group(0)

        if dot_key is not None:
            if head == "self":
                if dot_key not in ctx.self_params:
                    raise KeyError(f"self.{dot_key} — not supplied by caller")
                return str(ctx.self_params[dot_key])
            # Column ref: leave untouched
            return m.group(0)

        return m.group(0)

    return CONNECTOR_PATTERN.sub(repl, str(value))


def substitute_column_refs(value: str, row: dict, src_name: str) -> str:
    """
    Resolve ${<src_name>.<col>} against a single row. Used per-row at render time.
    Strings not referencing `src_name` are returned unchanged (including literals).
    """
    def repl(m: re.Match) -> str:
        head = m.group(1)
        dot_key = m.group(3)
        if dot_key is None or head != src_name:
            return m.group(0)
        if dot_key not in row:
            raise KeyError(f"{src_name}.{dot_key} — not present in row (have: {list(row)})")
        return str(row[dot_key])

    return CONNECTOR_PATTERN.sub(repl, str(value))
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `conda run -n nf-core pytest tests/connector/test_refs.py -v`
Expected: all 11 tests pass

- [ ] **Step 5: Extend `REF_PATTERN` in engine/models.py**

Edit `src/nf_meta/engine/models.py`: the existing `REF_PATTERN = re.compile(r'\$\{([^}]+):params:([^}]+)\}')` stays for backwards compatibility with `Workflow.field_refs`. Do NOT modify it — the new L3 resolution uses `METAPIPELINE_PATTERN` from `connector/refs.py`.

Add an import at the top of `engine/models.py`:
```python
from nf_meta.engine.connector.refs import METAPIPELINE_PATTERN
```

This is a no-op for now; it'll be used when we extend `Workflow.field_refs` to recognise transition refs in Task 9.

- [ ] **Step 6: Commit**

```bash
git add src/nf_meta/engine/connector/refs.py tests/connector/test_refs.py src/nf_meta/engine/models.py
git commit -m "connector: reference grammar for both namespaces"
```

---

## Task 3: Source primitives (FileGlob, TabularFile)

**Files:**
- Create: `src/nf_meta/engine/connector/sources.py`
- Create: `tests/connector/test_sources.py`

- [ ] **Step 1: Write failing tests**

Create `tests/connector/test_sources.py`:
```python
import pytest
from nf_meta.engine.connector.sources import FileGlob, TabularFile, build_source


class TestFileGlob:
    def test_per_file_iteration(self, fake_mhcquant_outdir):
        src = FileGlob(type="file_glob", pattern=str(fake_mhcquant_outdir / "*.tsv"))
        rows = list(src.rows())
        assert len(rows) == 3
        stems = sorted(r["_stem"] for r in rows)
        assert stems == ["HepG2_A_1", "HepG2_A_2", "HepG2_A_3"]
        for r in rows:
            assert "_path" in r
            assert r["_path"].endswith(".tsv")

    def test_empty_glob_raises(self, tmp_path):
        src = FileGlob(type="file_glob", pattern=str(tmp_path / "nothing_*.tsv"))
        with pytest.raises(ValueError, match="no files match"):
            list(src.rows())


class TestTabularFile:
    def test_reads_rows(self, tsv_factory):
        p = tsv_factory("meta.tsv", [
            {"Sample": "S1", "alleles": "HLA-A*02:01"},
            {"Sample": "S2", "alleles": "HLA-B*07:02"},
        ])
        src = TabularFile(type="tabular", path=str(p))
        rows = list(src.rows())
        assert rows == [
            {"Sample": "S1", "alleles": "HLA-A*02:01"},
            {"Sample": "S2", "alleles": "HLA-B*07:02"},
        ]

    def test_missing_file_raises(self, tmp_path):
        src = TabularFile(type="tabular", path=str(tmp_path / "nope.tsv"))
        with pytest.raises(FileNotFoundError):
            list(src.rows())


class TestBuildSource:
    def test_file_glob(self, tmp_path):
        s = build_source({"type": "file_glob", "pattern": str(tmp_path / "*.tsv")})
        assert isinstance(s, FileGlob)

    def test_tabular(self, tmp_path):
        s = build_source({"type": "tabular", "path": str(tmp_path / "x.tsv")})
        assert isinstance(s, TabularFile)

    def test_unknown_type_raises(self):
        with pytest.raises(ValueError, match="unknown source type"):
            build_source({"type": "magic", "path": "x"})
```

- [ ] **Step 2: Run to verify fail**

Run: `conda run -n nf-core pytest tests/connector/test_sources.py -v`
Expected: `ModuleNotFoundError: No module named 'nf_meta.engine.connector.sources'`

- [ ] **Step 3: Implement sources.py**

Create `src/nf_meta/engine/connector/sources.py`:
```python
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

from pydantic import BaseModel, Field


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
```

- [ ] **Step 4: Run tests to verify pass**

Run: `conda run -n nf-core pytest tests/connector/test_sources.py -v`
Expected: all 7 tests pass

- [ ] **Step 5: Commit**

```bash
git add src/nf_meta/engine/connector/sources.py tests/connector/test_sources.py
git commit -m "connector: FileGlob and TabularFile source primitives"
```

---

## Task 4: Op primitives (Join, Explode)

**Files:**
- Create: `src/nf_meta/engine/connector/ops.py`
- Create: `tests/connector/test_ops.py`

- [ ] **Step 1: Write failing tests**

Create `tests/connector/test_ops.py`:
```python
import pytest
from nf_meta.engine.connector.ops import Join, Explode, build_op


class TestJoin:
    def test_inner_join_one_to_one(self):
        streams = {
            "hits":    [{"_stem": "S1", "_path": "/x/S1.tsv"},
                        {"_stem": "S2", "_path": "/x/S2.tsv"}],
            "meta":    [{"Sample": "S1", "alleles": "HLA-A*02:01"},
                        {"Sample": "S2", "alleles": "HLA-B*07:02"}],
        }
        op = Join(type="join", left="hits", right="meta",
                  left_on="_stem", right_on="Sample", as_="joined")
        out = op.apply(streams)
        assert len(out) == 2
        assert out[0] == {"_stem": "S1", "_path": "/x/S1.tsv",
                          "Sample": "S1", "alleles": "HLA-A*02:01"}

    def test_unmatched_left_row_raises(self):
        streams = {
            "hits": [{"_stem": "S1"}, {"_stem": "S_missing"}],
            "meta": [{"Sample": "S1", "allele": "X"}],
        }
        op = Join(type="join", left="hits", right="meta",
                  left_on="_stem", right_on="Sample", as_="j")
        with pytest.raises(ValueError, match="no matching"):
            op.apply(streams)

    def test_duplicate_right_key_raises(self):
        streams = {
            "hits": [{"_stem": "S1"}],
            "meta": [{"Sample": "S1", "a": "1"}, {"Sample": "S1", "a": "2"}],
        }
        op = Join(type="join", left="hits", right="meta",
                  left_on="_stem", right_on="Sample", as_="j")
        with pytest.raises(ValueError, match="duplicate"):
            op.apply(streams)


class TestExplode:
    def test_expands_one_row_per_value(self):
        streams = {
            "hits": [{"sample": "S1", "alleles": "A;B;C"}],
        }
        op = Explode(type="explode", source="hits", column="alleles",
                     delimiter=";", as_="exploded")
        out = op.apply(streams)
        assert len(out) == 3
        assert [r["alleles"] for r in out] == ["A", "B", "C"]
        assert all(r["sample"] == "S1" for r in out)

    def test_strips_whitespace(self):
        streams = {"hits": [{"a": "x ;  y ;z"}]}
        op = Explode(type="explode", source="hits", column="a",
                     delimiter=";", as_="e")
        out = op.apply(streams)
        assert [r["a"] for r in out] == ["x", "y", "z"]


class TestBuildOp:
    def test_join(self):
        o = build_op({"type": "join", "left": "a", "right": "b",
                      "left_on": "x", "right_on": "y", "as": "c"})
        assert isinstance(o, Join)
        assert o.as_ == "c"

    def test_explode(self):
        o = build_op({"type": "explode", "source": "a", "column": "c",
                      "delimiter": ";", "as": "b"})
        assert isinstance(o, Explode)

    def test_unknown_type_raises(self):
        with pytest.raises(ValueError, match="unknown op type"):
            build_op({"type": "magic"})
```

- [ ] **Step 2: Run to verify fail**

Run: `conda run -n nf-core pytest tests/connector/test_ops.py -v`
Expected: `ModuleNotFoundError`

- [ ] **Step 3: Implement ops.py**

Create `src/nf_meta/engine/connector/ops.py`:
```python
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
```

- [ ] **Step 4: Run tests to verify pass**

Run: `conda run -n nf-core pytest tests/connector/test_ops.py -v`
Expected: all 8 tests pass

- [ ] **Step 5: Commit**

```bash
git add src/nf_meta/engine/connector/ops.py tests/connector/test_ops.py
git commit -m "connector: Join and Explode op primitives"
```

---

## Task 5: ConnectorDef + ConnectorUse + VersionRequirement models

**Files:**
- Create: `src/nf_meta/engine/connector/models.py`
- Create: `tests/connector/test_models.py`

- [ ] **Step 1: Write failing tests**

Create `tests/connector/test_models.py`:
```python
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
```

- [ ] **Step 2: Run to verify fail**

Run: `conda run -n nf-core pytest tests/connector/test_models.py -v`
Expected: `ModuleNotFoundError`

- [ ] **Step 3: Implement models.py**

Create `src/nf_meta/engine/connector/models.py`:
```python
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
    sources: Dict[str, Dict[str, Any]]              # raw source configs
    pipeline: List[Dict[str, Any]] = Field(default_factory=list)  # raw op configs
    columns: Dict[str, str]

    # Computed lazily in model_validator, but stored as a plain attr for reuse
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
        Every column template must reference exactly one stream (source name
        or op `as:` name) that exists. All columns must agree on that stream.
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
        # Fallback: no column-refs at all → exactly one source must exist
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
```

- [ ] **Step 4: Run tests to verify pass**

Run: `conda run -n nf-core pytest tests/connector/test_models.py -v`
Expected: all 11 tests pass

- [ ] **Step 5: Commit**

```bash
git add src/nf_meta/engine/connector/models.py tests/connector/test_models.py
git commit -m "connector: ConnectorDef + ConnectorUse + VersionRequirement"
```

---

## Task 6: Connector registry (load ./connectors/*.yaml)

**Files:**
- Create: `src/nf_meta/engine/connector/registry.py`
- Create: `tests/connector/test_registry.py`

- [ ] **Step 1: Write failing tests**

Create `tests/connector/test_registry.py`:
```python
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
        columns: {s: ${h._stem}}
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
        columns: {s: ${h._stem}}
    """)
    reg = ConnectorRegistry.from_dir(connector_dir)
    assert reg.all_ids() == ["one"]
```

- [ ] **Step 2: Run to verify fail**

Run: `conda run -n nf-core pytest tests/connector/test_registry.py -v`
Expected: `ModuleNotFoundError`

- [ ] **Step 3: Implement registry.py**

Create `src/nf_meta/engine/connector/registry.py`:
```python
"""
Scans ./connectors/*.yaml (or wherever the metapipeline YAML lives), returns
ConnectorDef instances indexed by id. Missing dir is treated as empty registry,
not an error — lets users adopt connectors incrementally.
"""
from pathlib import Path
from typing import Optional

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
```

- [ ] **Step 4: Run tests to verify pass**

Run: `conda run -n nf-core pytest tests/connector/test_registry.py -v`
Expected: all 5 tests pass

- [ ] **Step 5: Commit**

```bash
git add src/nf_meta/engine/connector/registry.py tests/connector/test_registry.py
git commit -m "connector: registry loading ./connectors/*.yaml"
```

---

## Task 7: ConnectorExecutor (sources → ops → columns → TSV, with identity hash)

**Files:**
- Create: `src/nf_meta/engine/connector/executor.py`
- Create: `tests/connector/test_executor.py`

- [ ] **Step 1: Write failing tests**

Create `tests/connector/test_executor.py`:
```python
import csv
from pathlib import Path
import pytest
from nf_meta.engine.connector.executor import ConnectorExecutor
from nf_meta.engine.connector.models import ConnectorDef, ConnectorUse


class FakeWorkflow:
    def __init__(self, name, version, params):
        self.name = name
        self.version = version
        self.params = params


def make_def(**overrides):
    base = dict(
        id="test_connector",
        version="0.1.0",
        requires={
            "source": {"name": "nf-core/mhcquant", "version": ">=2.7,<4.0"},
            "target": {"name": "nf-core/epitopeprediction", "version": ">=2.3"},
        },
        parameters={"metadata": {"type": "path", "required": True}},
        sources={
            "hits": {"type": "file_glob", "pattern": "${source:params:outdir}/*.tsv"},
            "meta": {"type": "tabular", "path": "${self.metadata}"},
        },
        pipeline=[{"type": "join", "left": "hits", "right": "meta",
                   "left_on": "_stem", "right_on": "Sample", "as": "joined"}],
        columns={
            "sample":    "${joined.Sample}",
            "alleles":   "${joined.alleles}",
            "mhc_class": "${joined.mhc_class}",
            "filename":  "${joined._path}",
        },
    )
    base.update(overrides)
    return ConnectorDef(**base)


def test_executor_runs_and_writes_samplesheet(fake_mhcquant_outdir, tsv_factory, tmp_path):
    meta = tsv_factory("sample_metadata.tsv", [
        {"Sample": "HepG2_A_1", "alleles": "HLA-A*02:01", "mhc_class": "I"},
        {"Sample": "HepG2_A_2", "alleles": "HLA-A*03:01", "mhc_class": "I"},
        {"Sample": "HepG2_A_3", "alleles": "HLA-B*07:02", "mhc_class": "I"},
    ])
    d = make_def()
    use = ConnectorUse(use="test_connector", **{"with": {"metadata": str(meta)}})
    src_wf = FakeWorkflow("nf-core/mhcquant", "dev",
                          {"outdir": str(fake_mhcquant_outdir)})
    tgt_wf = FakeWorkflow("nf-core/epitopeprediction", "dev", {})

    ex = ConnectorExecutor(cache_root=tmp_path / "cache", transition_id="e01")
    out_path = ex.execute(d, use, src_wf, tgt_wf)

    assert out_path.exists()
    rows = list(csv.DictReader(out_path.open(), delimiter="\t"))
    assert len(rows) == 3
    assert set(rows[0]) == {"sample", "alleles", "mhc_class", "filename"}
    samples = sorted(r["sample"] for r in rows)
    assert samples == ["HepG2_A_1", "HepG2_A_2", "HepG2_A_3"]


def test_cache_hit_on_second_call_same_inputs(fake_mhcquant_outdir, tsv_factory, tmp_path):
    meta = tsv_factory("m.tsv", [
        {"Sample": s, "alleles": "A", "mhc_class": "I"}
        for s in ("HepG2_A_1", "HepG2_A_2", "HepG2_A_3")
    ])
    d = make_def()
    use = ConnectorUse(use="test_connector", **{"with": {"metadata": str(meta)}})
    src_wf = FakeWorkflow("nf-core/mhcquant", "dev",
                          {"outdir": str(fake_mhcquant_outdir)})
    tgt_wf = FakeWorkflow("nf-core/epitopeprediction", "dev", {})

    ex = ConnectorExecutor(cache_root=tmp_path / "cache", transition_id="e01")
    p1 = ex.execute(d, use, src_wf, tgt_wf)
    mt1 = p1.stat().st_mtime_ns
    p2 = ex.execute(d, use, src_wf, tgt_wf)
    assert p1 == p2
    assert p2.stat().st_mtime_ns == mt1  # file wasn't rewritten


def test_cache_invalidates_on_param_change(fake_mhcquant_outdir, tsv_factory, tmp_path):
    meta1 = tsv_factory("m1.tsv", [
        {"Sample": s, "alleles": "A", "mhc_class": "I"}
        for s in ("HepG2_A_1", "HepG2_A_2", "HepG2_A_3")
    ])
    meta2 = tsv_factory("m2.tsv", [
        {"Sample": s, "alleles": "B", "mhc_class": "I"}
        for s in ("HepG2_A_1", "HepG2_A_2", "HepG2_A_3")
    ])
    d = make_def()
    src_wf = FakeWorkflow("nf-core/mhcquant", "dev",
                          {"outdir": str(fake_mhcquant_outdir)})
    tgt_wf = FakeWorkflow("nf-core/epitopeprediction", "dev", {})

    ex = ConnectorExecutor(cache_root=tmp_path / "cache", transition_id="e01")
    p1 = ex.execute(d, ConnectorUse(use="x", **{"with": {"metadata": str(meta1)}}),
                    src_wf, tgt_wf)
    p2 = ex.execute(d, ConnectorUse(use="x", **{"with": {"metadata": str(meta2)}}),
                    src_wf, tgt_wf)
    assert p1 != p2  # different metadata → different output path


def test_missing_required_parameter_fails(tmp_path, fake_mhcquant_outdir):
    d = make_def()
    use = ConnectorUse(use="test_connector")  # no 'with' → missing required 'metadata'
    src_wf = FakeWorkflow("nf-core/mhcquant", "dev",
                          {"outdir": str(fake_mhcquant_outdir)})
    tgt_wf = FakeWorkflow("nf-core/epitopeprediction", "dev", {})
    ex = ConnectorExecutor(cache_root=tmp_path / "cache", transition_id="e01")
    with pytest.raises(ValueError, match="required.*metadata"):
        ex.execute(d, use, src_wf, tgt_wf)
```

- [ ] **Step 2: Run to verify fail**

Run: `conda run -n nf-core pytest tests/connector/test_executor.py -v`
Expected: `ModuleNotFoundError`

- [ ] **Step 3: Implement executor.py**

Create `src/nf_meta/engine/connector/executor.py`:
```python
"""
ConnectorExecutor: given an ConnectorDef + ConnectorUse + source/target workflows,
materialize the output samplesheet and return its path. Handles caching
(skip when inputs+params+definition all unchanged) and the identity hash that
makes the resume cascade work.
"""
import csv
import hashlib
import json
from pathlib import Path
from typing import Any

from .models import ConnectorDef, ConnectorUse
from .refs import (
    ConnectorRefContext,
    parse_connector_refs,
    substitute_connector_refs,
    substitute_column_refs,
)
from .sources import build_source
from .ops import build_op

OUT_FILE = "samplesheet.tsv"
MARKER_OK = "OK"
MARKER_ERR = "ERROR"


class ConnectorExecutor:
    def __init__(self, cache_root: Path, transition_id: str):
        self.cache_root = Path(cache_root)
        self.transition_id = transition_id

    def execute(self, defn: ConnectorDef, use: ConnectorUse, src_wf, tgt_wf) -> Path:
        self._validate_parameters(defn, use)
        ctx = ConnectorRefContext(
            source_params=dict(src_wf.params or {}),
            target_params=dict(tgt_wf.params or {}),
            self_params=use.with_,
        )

        # 1. Resolve source configs (substitute source/target/self refs)
        resolved_sources = {
            name: self._substitute_dict(cfg, ctx)
            for name, cfg in defn.sources.items()
        }

        # 2. Materialize each source to a list of rows
        streams: dict[str, list[dict]] = {}
        for name, cfg in resolved_sources.items():
            streams[name] = list(build_source(cfg).rows())

        # 3. Compute identity hash BEFORE applying ops
        identity = self._identity_hash(defn, use, streams)
        cache_dir = (
            self.cache_root
            / f"connector_{self.transition_id}_{defn.id}_{defn.version}_{identity}"
        ).resolve()
        out_path = cache_dir / OUT_FILE

        if (cache_dir / MARKER_OK).exists() and out_path.exists():
            return out_path

        cache_dir.mkdir(parents=True, exist_ok=True)
        (cache_dir / MARKER_ERR).unlink(missing_ok=True)

        # 4. Apply ops in order
        current = streams
        for op_cfg in defn.pipeline:
            op = build_op(op_cfg)
            current = {**current, op.as_: op.apply(current)}

        # 5. Render columns from the pinned output stream
        output_rows = current[defn.output_stream]
        rendered = []
        for row in output_rows:
            rendered.append({
                col: substitute_column_refs(tmpl, row, defn.output_stream)
                for col, tmpl in defn.columns.items()
            })

        # 6. Write samplesheet
        with out_path.open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(defn.columns),
                               delimiter="\t")
            w.writeheader()
            w.writerows(rendered)

        (cache_dir / MARKER_OK).touch()
        return out_path

    # -- helpers -------------------------------------------------------------

    @staticmethod
    def _validate_parameters(defn: ConnectorDef, use: ConnectorUse) -> None:
        for name, spec in defn.parameters.items():
            if spec.required and name not in use.with_:
                raise ValueError(
                    f"connector {defn.id!r}: required parameter {name!r} not "
                    f"supplied by transition's `with:` block"
                )

    @staticmethod
    def _substitute_dict(cfg: dict, ctx: ConnectorRefContext) -> dict:
        out = {}
        for k, v in cfg.items():
            if isinstance(v, str):
                out[k] = substitute_connector_refs(v, ctx)
            else:
                out[k] = v
        return out

    @staticmethod
    def _identity_hash(defn: ConnectorDef, use: ConnectorUse,
                       streams: dict[str, list[dict]]) -> str:
        h = hashlib.sha256()
        h.update(defn.id.encode())
        h.update(defn.version.encode())
        h.update(json.dumps(defn.model_dump(), sort_keys=True, default=str).encode())
        h.update(json.dumps(use.with_, sort_keys=True, default=str).encode())
        # Fingerprint source rows (cheap — they're already in memory)
        for name in sorted(streams):
            h.update(name.encode())
            h.update(b"=")
            h.update(json.dumps(streams[name], sort_keys=True,
                                default=str).encode())
        return h.hexdigest()[:12]
```

- [ ] **Step 4: Run tests to verify pass**

Run: `conda run -n nf-core pytest tests/connector/test_executor.py -v`
Expected: all 4 tests pass

- [ ] **Step 5: Commit**

```bash
git add src/nf_meta/engine/connector/executor.py tests/connector/test_executor.py
git commit -m "connector: executor with cache + identity hash"
```

---

## Task 8: Wire ConnectorUse into Transition model

**Files:**
- Modify: `src/nf_meta/engine/models.py`
- Modify: `src/nf_meta/engine/connector/__init__.py`

- [ ] **Step 1: Add ConnectorUse to Transition**

Edit `src/nf_meta/engine/models.py`, find the `Transition` class and restore the connector field:

```python
from nf_meta.engine.connector.models import ConnectorUse

class Transition(BaseModel):
    id: str = Field(default_factory=lambda: "e" + create_id())
    target: str
    source: str
    connector: Optional[ConnectorUse] = None

    def model_dump_display(self) -> dict:
        return self.model_dump(exclude_none=False)
```

- [ ] **Step 2: Export public API from connector package**

Edit `src/nf_meta/engine/connector/__init__.py`:
```python
from .models import ConnectorDef, ConnectorUse, VersionRequirement, ConnectorParameter
from .registry import ConnectorRegistry
from .executor import ConnectorExecutor

__all__ = [
    "ConnectorDef",
    "ConnectorUse",
    "VersionRequirement",
    "ConnectorParameter",
    "ConnectorRegistry",
    "ConnectorExecutor",
]
```

- [ ] **Step 3: Verify it loads**

Run: `conda run -n nf-core python -c "from nf_meta.engine.connector import ConnectorDef, ConnectorUse, ConnectorRegistry, ConnectorExecutor; from nf_meta.engine.models import Transition; print('ok')"`
Expected: `ok`

- [ ] **Step 4: Write a YAML round-trip test**

Append to `tests/connector/test_models.py`:
```python
def test_transition_with_connector_use_roundtrip():
    from nf_meta.engine.models import Transition
    t = Transition(source="n01", target="n02",
                   connector=ConnectorUse(use="my_connector",
                                      **{"with": {"metadata": "./m.tsv"}}))
    dumped = t.model_dump(by_alias=True, exclude_none=True)
    assert dumped["connector"]["use"] == "my_connector"
    assert dumped["connector"]["with"] == {"metadata": "./m.tsv"}
```

- [ ] **Step 5: Run**

Run: `conda run -n nf-core pytest tests/connector/test_models.py::test_transition_with_connector_use_roundtrip -v`
Expected: pass

- [ ] **Step 6: Commit**

```bash
git add src/nf_meta/engine/models.py src/nf_meta/engine/connector/__init__.py tests/connector/test_models.py
git commit -m "connector: ConnectorUse attached to Transition"
```

---

## Task 9: Resolve `${transition_id}` refs in workflow params

**Files:**
- Modify: `src/nf_meta/engine/runner.py`
- Create: `tests/connector/test_transition_ref.py`

- [ ] **Step 1: Write failing test**

Create `tests/connector/test_transition_ref.py`:
```python
from nf_meta.engine.runner import substitute_transition_refs


def test_substitutes_single_ref():
    out = substitute_transition_refs("${e01}", {"e01": "/tmp/out.tsv"})
    assert out == "/tmp/out.tsv"


def test_leaves_unrelated_untouched():
    out = substitute_transition_refs("prefix/${e01}/suffix", {"e01": "X"})
    assert out == "prefix/X/suffix"


def test_leaves_workflow_param_refs_alone():
    out = substitute_transition_refs("${n01:params:outdir}",
                                     {"e01": "/tmp/out.tsv"})
    assert out == "${n01:params:outdir}"


def test_unknown_transition_ref_raises():
    import pytest
    with pytest.raises(KeyError, match="eXX"):
        substitute_transition_refs("${eXX}", {})
```

- [ ] **Step 2: Run to verify fail**

Run: `conda run -n nf-core pytest tests/connector/test_transition_ref.py -v`
Expected: `ImportError: cannot import name 'substitute_transition_refs'`

- [ ] **Step 3: Implement the helper**

Edit `src/nf_meta/engine/runner.py`, add at module level:

```python
from nf_meta.engine.connector.refs import METAPIPELINE_PATTERN


def substitute_transition_refs(value: str, bindings: dict[str, str]) -> str:
    """
    Replace ${transition_id} (bare, no colon) with the corresponding output
    path from `bindings`. Workflow param refs (${wf:params:key}) are left alone.
    """
    def repl(m):
        ident, param_key = m.group(1), m.group(2)
        if param_key is not None:
            return m.group(0)  # workflow-param form — leave alone
        if ident not in bindings:
            raise KeyError(f"unknown transition id in ref: {ident!r}")
        return str(bindings[ident])

    return METAPIPELINE_PATTERN.sub(repl, str(value))
```

- [ ] **Step 4: Run tests to verify pass**

Run: `conda run -n nf-core pytest tests/connector/test_transition_ref.py -v`
Expected: all 4 tests pass

- [ ] **Step 5: Commit**

```bash
git add src/nf_meta/engine/runner.py tests/connector/test_transition_ref.py
git commit -m "runner: substitute_transition_refs for \${e01}-style refs"
```

---

## Task 10: Runner integration — execute connectors + bind outputs into downstream

**Files:**
- Modify: `src/nf_meta/engine/runner.py`
- Create: `tests/test_resume_cascade.py`

- [ ] **Step 1: Write failing plumbing test**

Create `tests/test_resume_cascade.py`:
```python
"""
Plumbing-level verification of the L3 resume cascade.
Does NOT run Nextflow. Feeds SimplePythonRunner an existing mhcquant-shaped
outdir and drives _apply_connectors directly.

Verifies:
  1. Connector executes, produces a samplesheet, binds ${e01} to its path.
  2. Second call with identical inputs → same path, file untouched (cache hit).
  3. Changing connector params → different path → downstream Workflow.hash() changes.
"""
import csv
from pathlib import Path
import pytest
import shutil

from nf_meta.engine.graph import MetaworkflowGraph
from nf_meta.engine.models import (
    MetaworkflowConfig, Workflow, Transition,
)
from nf_meta.engine.connector import ConnectorUse, ConnectorRegistry
from nf_meta.engine.runner import SimplePythonRunner


@pytest.fixture
def connector_dir(tmp_path, fake_mhcquant_outdir):
    """Drop a working connector YAML at tmp_path/connectors/."""
    d = tmp_path / "connectors"
    d.mkdir()
    (d / "m2e.yaml").write_text("""
id: m2e
version: 0.1.0
requires:
  source: {name: nf-core/mhcquant, version: ">=2.7,<4.0"}
  target: {name: nf-core/epitopeprediction, version: ">=2.3,<4.0"}
parameters:
  metadata: {type: path, required: true}
sources:
  hits:
    type: file_glob
    pattern: ${source:params:outdir}/*.tsv
  meta:
    type: tabular
    path: ${self.metadata}
pipeline:
  - type: join
    left: hits
    right: meta
    left_on: _stem
    right_on: Sample
    as: joined
columns:
  sample: ${joined.Sample}
  alleles: ${joined.alleles}
  mhc_class: ${joined.mhc_class}
  filename: ${joined._path}
""")
    return d


@pytest.fixture
def metadata_tsv(tmp_path, tsv_factory):
    return tsv_factory("sample_metadata.tsv", [
        {"Sample": s, "alleles": "HLA-A*02:01", "mhc_class": "I"}
        for s in ("HepG2_A_1", "HepG2_A_2", "HepG2_A_3")
    ])


def make_graph(outdir, metadata_path):
    n01 = Workflow(id="n01", name="nf-core/mhcquant", version="dev",
                   params={"outdir": str(outdir)})
    n02 = Workflow(id="n02", name="nf-core/epitopeprediction", version="dev",
                   params={"input": "${e01}", "outdir": "results_epi"})
    tr = Transition(id="e01", source="n01", target="n02",
                    connector=ConnectorUse(use="m2e",
                                       **{"with": {"metadata": str(metadata_path)}}))
    cfg = MetaworkflowConfig(
        config_version="0.0.1",
        workflows=[n01, n02],
        transitions=[tr],
    )
    return MetaworkflowGraph.from_config(cfg)


def test_connector_runs_and_binds_transition_output(
    fake_mhcquant_outdir, connector_dir, metadata_tsv, tmp_path
):
    g = make_graph(fake_mhcquant_outdir, metadata_tsv)
    reg = ConnectorRegistry.from_dir(connector_dir)
    runner = SimplePythonRunner(tempdir=tmp_path / ".nf-meta-cache",
                                connector_registry=reg)
    wf_n02 = g.get_workflow_by_id("n02")
    resolved = runner._apply_connectors(wf_n02, g)
    input_path = Path(resolved.params["input"])
    assert input_path.exists()
    rows = list(csv.DictReader(input_path.open(), delimiter="\t"))
    assert len(rows) == 3


def test_second_call_is_cache_hit(
    fake_mhcquant_outdir, connector_dir, metadata_tsv, tmp_path
):
    g = make_graph(fake_mhcquant_outdir, metadata_tsv)
    reg = ConnectorRegistry.from_dir(connector_dir)
    runner = SimplePythonRunner(tempdir=tmp_path / ".nf-meta-cache",
                                connector_registry=reg)
    wf_n02 = g.get_workflow_by_id("n02")
    r1 = runner._apply_connectors(wf_n02, g)
    path1 = Path(r1.params["input"])
    mt1 = path1.stat().st_mtime_ns
    r2 = runner._apply_connectors(wf_n02, g)
    path2 = Path(r2.params["input"])
    assert path1 == path2
    assert path2.stat().st_mtime_ns == mt1  # not rewritten


def test_change_in_with_invalidates_cache_and_downstream_hash(
    fake_mhcquant_outdir, connector_dir, tmp_path, tsv_factory
):
    meta1 = tsv_factory("m1.tsv", [
        {"Sample": s, "alleles": "HLA-A*02:01", "mhc_class": "I"}
        for s in ("HepG2_A_1", "HepG2_A_2", "HepG2_A_3")
    ])
    meta2 = tsv_factory("m2.tsv", [
        {"Sample": s, "alleles": "HLA-B*07:02", "mhc_class": "I"}
        for s in ("HepG2_A_1", "HepG2_A_2", "HepG2_A_3")
    ])

    reg = ConnectorRegistry.from_dir(connector_dir)

    g1 = make_graph(fake_mhcquant_outdir, meta1)
    runner = SimplePythonRunner(tempdir=tmp_path / ".nf-meta-cache",
                                connector_registry=reg)
    r1 = runner._apply_connectors(g1.get_workflow_by_id("n02"), g1)
    h1 = r1.hash()

    g2 = make_graph(fake_mhcquant_outdir, meta2)
    r2 = runner._apply_connectors(g2.get_workflow_by_id("n02"), g2)
    h2 = r2.hash()

    assert r1.params["input"] != r2.params["input"]
    assert h1 != h2
```

- [ ] **Step 2: Run to verify fail**

Run: `conda run -n nf-core pytest tests/test_resume_cascade.py -v`
Expected: `TypeError` or similar — `connector_registry` argument not accepted, or `_apply_connectors` not found

- [ ] **Step 3: Implement runner integration**

Edit `src/nf_meta/engine/runner.py`:

First, extend `SimplePythonRunner.__init__` to accept an optional registry:
```python
def __init__(self, tempdir=".nf-meta-cache", connector_registry=None):
    self.tempdir = Path(tempdir)
    self.tempdir.mkdir(parents=True, exist_ok=True)
    self.executable = self._check_nextflow()
    self.connector_registry = connector_registry
```

Add the new `_apply_connectors` method. Place it above `run()`:

```python
def _apply_connectors(self, wf, graph):
    """
    Run all connectors on incoming transitions to `wf`, collect their output
    paths into a {transition_id -> path_str} bindings dict, then resolve
    `wf.params` — substituting both ${wf:params:key} (via
    _resolve_param_references, unchanged) and ${e01} (via
    substitute_transition_refs, new).

    Returns a clone of `wf` with params resolved. The caller should run
    this clone via _run_workflow — the clone's `hash()` will include the
    connector-driven path, so nf-meta's coarse skip invalidates correctly.
    """
    from nf_meta.engine.connector import ConnectorExecutor

    incoming = graph.incoming_transitions(wf.id)
    bindings: dict[str, str] = {}

    for tr in incoming:
        if tr.connector is None:
            continue
        if self.connector_registry is None:
            raise NfMetaRunnerError(
                f"transition {tr.id} uses connector but no registry was provided"
            )
        defn = self.connector_registry.get(tr.connector.use)
        src_wf = graph.get_workflow_by_id(tr.source)
        tgt_wf = graph.get_workflow_by_id(tr.target)

        # Envelope check
        for role, side_wf in (("source", src_wf), ("target", tgt_wf)):
            req = defn.requires.get(role)
            if req:
                ok, msg = req.accepts(side_wf)
                if not ok:
                    raise NfMetaRunnerError(
                        f"connector {defn.id!r} {role} envelope: {msg}"
                    )
                elif msg:
                    logger.warning(f"connector {defn.id!r} {role}: {msg}")

        ex = ConnectorExecutor(cache_root=self.tempdir, transition_id=tr.id)
        out_path = ex.execute(defn, tr.connector, src_wf, tgt_wf)
        bindings[tr.id] = str(out_path)

    clone = wf.model_copy(deep=True)
    if clone.params:
        clone.params = {
            k: substitute_transition_refs(str(v), bindings)
            for k, v in clone.params.items()
        }
    return clone
```

Then modify `run()` to call `_apply_connectors` before the existing `_resolve_param_references`:

```python
def run(self, graph: MetaworkflowGraph, resume=False):
    workflows = graph.get_workflows_sorted()
    for i, wf in enumerate(workflows):
        step_label = f"Step {i+1}/{len(workflows)} - {wf.name}"

        wf = self._apply_connectors(wf, graph)
        wf = self._resolve_param_references(wf, graph)

        if resume and self._check_run_success(run_dir=self._workflow_dir(wf)):
            console.print(f"[green]↩[/green] {step_label}: Skipping (already done)")
            continue

        console.print(f"[bold blue]▶[/bold blue] {step_label}")
        success = self._run_workflow(wf, graph.global_options, resume=resume)
        if not success:
            console.print(f"[bold red]✗[/bold red] {step_label}: Workflow failed")
            return
        console.print(f"[green]✓[/green] {step_label}: Done")

    console.print("[bold green]All workflows completed successfully[/bold green]")
```

- [ ] **Step 4: Run tests to verify pass**

Run: `conda run -n nf-core pytest tests/test_resume_cascade.py -v`
Expected: all 3 tests pass

- [ ] **Step 5: Wire registry into CLI entrypoints**

Edit `src/nf_meta/__main__.py` — the `run` command needs to load the registry from `./connectors/` relative to the config file:

```python
@click.command("run")
@click.argument("config", type=click.Path())
@click.option('--verbose', '-v', is_flag=True, help="Enables verbose mode")
@click.option("--runner", "-r", prompt=True,
              type=click.Choice([e.value for e in Runners]),
              default=Runners.PYTHON.value)
@click.option("--resume", is_flag=True, help="Resume a previous run")
def run(config, verbose, runner, resume):
    from nf_meta.engine.connector import ConnectorRegistry
    try:
        g = MetaworkflowGraph.from_file(config)
        connector_dir = Path(config).resolve().parent / "connectors"
        registry = ConnectorRegistry.from_dir(connector_dir)
        run_metapipeline(g, runner_name=runner, resume=resume,
                         verbose=verbose, connector_registry=registry)
    except (GraphValidationError, ValidationError) as e:
        click.echo(format_errors_for_cli(e))
        raise SystemExit(1)
    except NfMetaRunnerError as e:
        click.echo(click.style(e.message, fg="red"))
        raise SystemExit(1)
    except FileNotFoundError as e:
        click.echo(click.style(e, fg="red"))
        raise SystemExit(1)
```

Add `from pathlib import Path` at the top of `__main__.py`.

Then modify `run_metapipeline` in `runner.py` to accept and pass the registry:

```python
def run_metapipeline(
        g: MetaworkflowGraph,
        runner_name: Runners,
        resume=False,
        verbose=True,
        connector_registry=None,
    ) -> None:
    logger.info("Started runner")
    runner = None
    match runner_name:
        case Runners.PYTHON:
            runner = SimplePythonRunner(connector_registry=connector_registry)
        case _:
            raise NotImplementedError("Requested runner not implemented yet")
    if resume:
        runner.resume(g)
    else:
        runner.run(g)
```

- [ ] **Step 6: Smoke test the CLI wiring**

Run: `conda run -n nf-core nf-meta run --help`
Expected: shows the `--resume` flag and accepts a config positional arg

- [ ] **Step 7: Commit**

```bash
git add src/nf_meta/engine/runner.py src/nf_meta/__main__.py tests/test_resume_cascade.py
git commit -m "runner: execute L3 connectors and bind \${e01} into downstream params"
```

---

## Task 11: Canonical connector YAML + metapipeline example

**Files:**
- Create: `connectors/mhcquant_to_epitopeprediction.yaml`
- Create: `examples/mhcquant_to_epitopeprediction.yml`
- Create: `examples/sample_metadata.tsv`

- [ ] **Step 1: Create the connector YAML**

Create `connectors/mhcquant_to_epitopeprediction.yaml`:
```yaml
id: mhcquant_to_epitopeprediction
version: 0.1.0
requires:
  source: {name: nf-core/mhcquant,         version: ">=2.7,<4.0"}
  target: {name: nf-core/epitopeprediction, version: ">=2.3,<4.0"}

parameters:
  metadata:
    description: Per-sample TSV with `Sample`, `alleles`, `mhc_class` columns.
    type: path
    required: true

sources:
  hits:
    type: file_glob
    pattern: ${source:params:outdir}/*.tsv
  sample_meta:
    type: tabular
    path: ${self.metadata}

pipeline:
  - type: join
    left: hits
    right: sample_meta
    left_on: _stem
    right_on: Sample
    as: joined

columns:
  sample:    ${joined.Sample}
  alleles:   ${joined.alleles}
  mhc_class: ${joined.mhc_class}
  filename:  ${joined._path}
```

- [ ] **Step 2: Create the sample metadata drop-in**

Create `examples/sample_metadata.tsv`:
```
Sample	alleles	mhc_class
HepG2_A_1	HLA-A*02:01;HLA-B*07:02;HLA-C*07:01	I
HepG2_A_2	HLA-A*02:01;HLA-B*07:02;HLA-C*07:01	I
HepG2_A_3	HLA-A*02:01;HLA-B*07:02;HLA-C*07:01	I
```

(All three samples get the same alleles for the test; in real use each would differ.)

- [ ] **Step 3: Create the metapipeline YAML**

Create `examples/mhcquant_to_epitopeprediction.yml`:
```yaml
config_version: 0.0.1
globals:
  profile: docker

workflows:
  - id: n01
    name: nf-core/mhcquant
    version: dev
    profile: test,docker
    params:
      outdir: results_mhcquant

  - id: n02
    name: nf-core/epitopeprediction
    version: dev
    profile: docker
    params:
      input: ${e01}
      outdir: results_epitopeprediction
      tools: mhcnuggets
      mhc_class: I
      min_peptide_length_classI: 9
      max_peptide_length_classI: 10

transitions:
  - id: e01
    source: n01
    target: n02
    connector:
      use: mhcquant_to_epitopeprediction
      with:
        metadata: ./sample_metadata.tsv
```

- [ ] **Step 4: Symlink or copy the connector so examples/ finds it**

The CLI looks for `./connectors/` next to the metapipeline YAML. Two options:
(a) Run the metapipeline from the repo root (where `./connectors/` already sits).
(b) Copy connectors into `examples/connectors/` for self-contained examples.

Go with **(b)** — each example should be self-contained:

```bash
mkdir -p examples/connectors
cp connectors/mhcquant_to_epitopeprediction.yaml examples/connectors/
```

- [ ] **Step 5: Validate the example**

Run: `conda run -n nf-core nf-meta validate examples/mhcquant_to_epitopeprediction.yml`
Expected: `✓ Config is valid` (with the dev-version envelope-skip warnings)

- [ ] **Step 6: Commit**

```bash
git add connectors/ examples/
git commit -m "examples: mhcquant-to-epitopeprediction L3 connector + metapipeline"
```

---

## Task 12: End-to-end run — real pipelines

**Files:**
- No code changes; this task is a verification gate.

- [ ] **Step 1: Prepare a clean working directory outside /tmp**

```bash
rm -rf /mnt/volume/tmp/nfmeta-e2e
mkdir -p /mnt/volume/tmp/nfmeta-e2e
cp examples/mhcquant_to_epitopeprediction.yml /mnt/volume/tmp/nfmeta-e2e/
cp examples/sample_metadata.tsv /mnt/volume/tmp/nfmeta-e2e/
cp -r examples/connectors /mnt/volume/tmp/nfmeta-e2e/
```

- [ ] **Step 2: Run fresh — expect mhcquant + connector + epitopeprediction all fresh**

```bash
cd /mnt/volume/tmp/nfmeta-e2e
PYTHONUNBUFFERED=1 conda run --no-capture-output -n nf-core \
  nf-meta run mhcquant_to_epitopeprediction.yml -r python 2>&1 | tee run1.log
```

Expected in `run1.log`:
```
▶ Step 1/2 - nf-core/mhcquant
✓ Step 1/2 - nf-core/mhcquant: Done
▶ Step 2/2 - nf-core/epitopeprediction
✓ Step 2/2 - nf-core/epitopeprediction: Done
All workflows completed successfully
```

- [ ] **Step 3: Verify outputs**

```bash
ls /mnt/volume/tmp/nfmeta-e2e/results_mhcquant/*.tsv | head
ls /mnt/volume/tmp/nfmeta-e2e/.nf-meta-cache/connector_e01_*/samplesheet.tsv
ls /mnt/volume/tmp/nfmeta-e2e/results_epitopeprediction/predictions/*.tsv
head -3 /mnt/volume/tmp/nfmeta-e2e/results_epitopeprediction/predictions/*.tsv
```

Expected: predictions TSV with columns including `sequence`, `allele`, `BA`, `binder`, `predictor`.

- [ ] **Step 4: Re-run with --resume — all should skip**

```bash
cd /mnt/volume/tmp/nfmeta-e2e
PYTHONUNBUFFERED=1 conda run --no-capture-output -n nf-core \
  nf-meta run mhcquant_to_epitopeprediction.yml -r python --resume 2>&1 | tee run2.log
```

Expected in `run2.log`:
```
↩ Step 1/2 - nf-core/mhcquant: Skipping (already done)
↩ Step 2/2 - nf-core/epitopeprediction: Skipping (already done)
All workflows completed successfully
```

- [ ] **Step 5: Invalidate by editing sample_metadata.tsv, re-run --resume — connector + downstream rerun**

```bash
cd /mnt/volume/tmp/nfmeta-e2e
# Change HepG2_A_1's alleles
sed -i 's|HLA-A\*02:01;HLA-B\*07:02;HLA-C\*07:01|HLA-A*03:01;HLA-B*08:02|' sample_metadata.tsv
PYTHONUNBUFFERED=1 conda run --no-capture-output -n nf-core \
  nf-meta run mhcquant_to_epitopeprediction.yml -r python --resume 2>&1 | tee run3.log
```

Expected in `run3.log`:
```
↩ Step 1/2 - nf-core/mhcquant: Skipping (already done)
▶ Step 2/2 - nf-core/epitopeprediction
✓ Step 2/2 - nf-core/epitopeprediction: Done
```

mhcquant still skipped (its inputs didn't change), but epitopeprediction rerun because the connector produced a new output path → downstream hash changed.

- [ ] **Step 6: Capture results in a verification note**

```bash
echo "L3 connector e2e verified $(date)" >> docs/superpowers/plans/verification-log.md
head run1.log run2.log run3.log >> docs/superpowers/plans/verification-log.md
```

- [ ] **Step 7: Commit**

```bash
git add docs/superpowers/plans/verification-log.md
git commit -m "verify: L3 connector e2e with mhcquant + epitopeprediction"
```

---

## Task 13: Documentation

**Files:**
- Modify: `README.md`
- Modify: `CLAUDE.md`

- [ ] **Step 1: Update README with the connector section**

In `README.md`, after the "Representation" section, insert:

```markdown
## Connectors

Connectors bridge pipelines whose output/input schemas don't directly line up.
An connector is a small YAML in `./connectors/<id>.yaml` describing how to read
upstream outputs, optionally join with user-provided metadata, and produce a
downstream samplesheet. Connectors are referenced by id in the metapipeline.

```yaml
# connectors/mhcquant_to_epitopeprediction.yaml
id: mhcquant_to_epitopeprediction
version: 0.1.0
requires:
  source: {name: nf-core/mhcquant, version: ">=2.7,<4.0"}
  target: {name: nf-core/epitopeprediction, version: ">=2.3,<4.0"}
parameters:
  metadata: {type: path, required: true}
sources:
  hits:        {type: file_glob, pattern: "${source:params:outdir}/*.tsv"}
  sample_meta: {type: tabular,   path: "${self.metadata}"}
pipeline:
  - {type: join, left: hits, right: sample_meta, left_on: _stem, right_on: Sample, as: joined}
columns:
  sample:    ${joined.Sample}
  alleles:   ${joined.alleles}
  mhc_class: ${joined.mhc_class}
  filename:  ${joined._path}
```

```yaml
# metapipeline.yml
workflows:
  - {id: n01, name: nf-core/mhcquant,         version: dev, params: {outdir: out1}}
  - {id: n02, name: nf-core/epitopeprediction, version: dev, params: {input: ${e01}, outdir: out2}}
transitions:
  - id: e01
    source: n01
    target: n02
    connector:
      use: mhcquant_to_epitopeprediction
      with:
        metadata: ./sample_metadata.tsv
```

Primitives: `FileGlob` and `TabularFile` sources; `Join` and `Explode` ops.
Reference grammar: `${source:params:k}`, `${target:params:k}`, `${self.k}`,
`${stream.col}` inside connector YAML; `${wf:params:k}` and `${transition_id}`
inside metapipeline YAML.
```

- [ ] **Step 2: Update CLAUDE.md connector section**

Edit `CLAUDE.md` — replace the existing "L4 connectors" section with:

```markdown
### L3 connectors (declarative glue between pipelines)

Connectors live in `./connectors/<id>.yaml` (resolved relative to the metapipeline YAML). Each declares:
- `id`, `version`, `requires` (source/target envelopes, PEP440 specifiers)
- `parameters` (contract with the caller — required params must appear in the transition's `with:` block)
- `sources` — named row-streams (`FileGlob` → one row per matched file with `_stem`/`_path`/`_name`; `TabularFile` → one row per CSV/TSV row)
- `pipeline` — ordered list of ops (`Join` on left_on/right_on; `Explode` a column on a delimiter); each op names its result via `as:`
- `columns` — the output samplesheet schema; literals (`mhc_class: I`) or column refs (`sample: ${joined.Sample}`). All column refs must target exactly one stream — that stream becomes the output row source.

**Two reference grammars, two namespaces** (`engine/connector/refs.py`):
- Connector YAML: `${source:params:k}`, `${target:params:k}`, `${self.k}`, `${stream.col}`
- Metapipeline YAML: `${wf:params:k}` (unchanged) + `${transition_id}` (resolves to the connector's output samplesheet path — runtime only)

**Flow** (`engine/runner.SimplePythonRunner._apply_connectors`): before running each workflow, iterate incoming transitions; for each with an `ConnectorUse`, look up the `ConnectorDef` in `ConnectorRegistry`, envelope-check source/target, invoke `ConnectorExecutor.execute` to materialize the samplesheet, and collect `{transition_id → samplesheet_path}` bindings. Then clone the workflow, substitute `${transition_id}` refs in its params against those bindings, and run the clone. The clone's `hash()` includes the connector-driven path, so nf-meta's coarse skip invalidates correctly when upstream data changes.

**Caching** (`engine/connector/executor.ConnectorExecutor`): output dir is `{tempdir}/connector_{transition_id}_{connector_id}_{connector_version}_{identity}/` where identity hashes the ConnectorDef dump + `with:` params + a JSON of each source's rows (rows are already in memory — cheap). Skip when the dir has an `OK` marker and `samplesheet.tsv` exists.

**Things that silently break the resume cascade if you forget them:**
- Mutating `wf.params` in place instead of cloning → the original graph's `Workflow.hash()` is stale
- Adding a new attribute to `ConnectorDef` that affects the output but isn't covered by `model_dump()` → identity hash doesn't change → false cache hits
- Using `${e01}` in a workflow's params without wiring `_apply_connectors` to produce bindings → `substitute_transition_refs` raises
```

- [ ] **Step 3: Commit**

```bash
git add README.md CLAUDE.md
git commit -m "docs: L3 connector overview in README + architecture notes in CLAUDE.md"
```

---

## Task 14: Run the full test suite + final CI-like check

**Files:**
- No code changes.

- [ ] **Step 1: Run all connector unit tests**

Run: `conda run -n nf-core pytest tests/ -v`
Expected: all green.

- [ ] **Step 2: Run plumbing resume test**

Run: `conda run -n nf-core pytest tests/test_resume_cascade.py -v`
Expected: all 3 tests pass.

- [ ] **Step 3: Validate every example YAML**

Run:
```bash
for f in examples/*.yml; do
  echo "=== $f ==="
  conda run -n nf-core nf-meta validate "$f"
done
```
Expected: each prints `✓ Config is valid`.

- [ ] **Step 4: Confirm the L4 code is fully gone**

Run: `grep -rn "connector_dir\|_run_connector\|_hash_connector_inputs\|param_map" src/ tests/`
Expected: no matches (all references removed).

- [ ] **Step 5: Commit (if any)**

If the grep turned up residue, remove it, then:
```bash
git add -A && git commit -m "cleanup: residual L4 references"
```

---

## Self-Review Notes

- **Spec coverage.** The spec asked for: three primitives (FileGlob, TabularFile, Join, Explode — technically four but Explode can be deferred if unused by the test case — kept in Task 4 since the design approved all three ops); connector registry in `./connectors/`; `${e01}` transition ref; drop-in relative-path metadata TSVs; strict validation (unmatched/duplicate join keys, dangling column refs, missing required params); resume cascade preservation. Every one of these maps to a specific task with code + tests.
- **Placeholders.** Scanned — every "Step N" has either concrete code, a concrete command, or a concrete assertion. No TBDs.
- **Type consistency.** `ConnectorDef.requires: Dict[Literal["source","target"], VersionRequirement]` is used the same way in Tasks 5, 6, and 10. `ConnectorUse.with_` with alias `with` is consistent across Tasks 5, 7, 8, 10. `ConnectorExecutor.execute(defn, use, src_wf, tgt_wf)` signature matches Tasks 7 and 10.
- **Two things worth flagging as future follow-ups (NOT in this plan):**
  1. Editor UI support for browsing the connector registry + generating the `with:` form from `parameters:` — pure frontend work, should be its own plan.
  2. User-global connector path (`~/.config/nf-meta/connectors/`) — deferred as agreed; additive when it comes.

---

## Execution Handoff

Plan complete and saved to `docs/superpowers/plans/2026-04-23-l3-connector.md`.

**Two execution options:**

1. **Subagent-Driven (recommended)** — I dispatch a fresh subagent per task (Tasks 0–14), review between tasks, fast iteration. Best when you want to glance at each step as it lands.

2. **Inline Execution** — I execute tasks in this session using executing-plans, batch execution with checkpoints for review. Best when you want one long working session and will review the whole thing at the end.

Which approach?
