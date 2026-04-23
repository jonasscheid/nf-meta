"""
Two separate reference grammars — one for metapipeline YAML, one for connector YAML.

Metapipeline:
  ${<wf_id>:params:<key>}  — existing, cross-workflow param
  ${<transition_id>}       — NEW, resolves to a transition's connector output path

Connector:
  ${source:params:<key>}   — source workflow of the containing transition
  ${target:params:<key>}   — target workflow
  ${accepts.<name>}        — caller-supplied parameter declared in the connector's `accepts:` block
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
      'accepts'       for ${accepts.<name>}
      'column'        for ${<src>.<col>}
      'bare'          for ${<X>} with no suffix
    """
    out = []
    for m in CONNECTOR_PATTERN.finditer(str(value)):
        head = m.group(1)
        param_key = m.group(2)
        dot_key = m.group(3)
        if param_key is not None:
            out.append(("workflow_side", head, param_key))
        elif dot_key is not None:
            if head == "accepts":
                out.append(("accepts", dot_key, None))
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
    accepts_params: dict


def substitute_connector_refs(value: str, ctx: ConnectorRefContext) -> str:
    """
    Resolve ${source/target:params:…} and ${accepts.…} references against the context.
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
            return m.group(0)

        if dot_key is not None:
            if head == "accepts":
                if dot_key not in ctx.accepts_params:
                    raise KeyError(f"accepts.{dot_key} — not supplied by caller")
                return str(ctx.accepts_params[dot_key])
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
