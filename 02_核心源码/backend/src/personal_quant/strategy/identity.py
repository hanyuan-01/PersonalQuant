"""Deterministic strategy implementation and execution identity for M2 research runs.

The implementation fingerprint (v2) covers strategy class source, in-package base
classes, same-module helper functions (including helpers reached from nested code),
and module-level constants those classes/functions actually reference. It never
hashes unrelated files, so changing an unrelated module does not invalidate every
strategy. The legacy v1 computation remains available only to recognise rows
written before v0.7.2.

The execution identity adds a reproducible environment snapshot: Python version,
direct runtime dependency versions, the SHA-256 of ``uv.lock`` and the project
build Git commit. The project commit is provenance recorded per run. Conflict
checks use the source fingerprint and the behaviour-relevant runtime subset
(Python + dependencies + lock file); they deliberately exclude the project commit
so an unrelated commit does not block every strategy version.
"""

from __future__ import annotations

import ast
import hashlib
import importlib.metadata
import inspect
import json
import os
import platform
import subprocess
import sys
import textwrap
import types
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

FINGERPRINT_ALGORITHM = "sha256-strategy-source-v2"
LEGACY_FINGERPRINT_ALGORITHM = "sha256-strategy-source-v1"
EXECUTION_IDENTITY_SCHEMA = "m2-strategy-execution-identity-v1"
UNKNOWN_GIT_COMMIT = "unknown"
UNKNOWN_UV_LOCK_SHA256 = "unknown"
UV_LOCK_PATH_ENV = "PERSONAL_QUANT_UV_LOCK_PATH"

#: Direct runtime dependencies from backend/pyproject.toml. Keep this list in
#: sync deliberately; a lock-file change is also captured independently below.
RUNTIME_DEPENDENCIES: tuple[str, ...] = (
    "akshare",
    "alembic",
    "baostock",
    "duckdb",
    "fastapi",
    "numpy",
    "pandas",
    "pyarrow",
    "pydantic",
    "pydantic-settings",
    "sqlalchemy",
    "uvicorn",
)


def _normalize_source(source: str) -> str:
    normalized = source.replace("\r\n", "\n").replace("\r", "\n")
    dedented = textwrap.dedent(normalized)
    lines = [line.rstrip() for line in dedented.splitlines()]
    return "\n".join(lines).strip() + "\n"


def _source_text(obj: Any) -> str:
    try:
        return _normalize_source(inspect.getsource(obj))
    except (OSError, TypeError):
        # Dynamic classes/functions (for example created in a REPL) have no file
        # source. Their code object is still deterministic within one interpreter
        # build and lets registration fail closed rather than producing a vague id.
        code = getattr(obj, "__code__", None)
        if code is not None:
            return f"<code>{code.co_code.hex()}|{code.co_consts!r}|{code.co_names!r}|{code.co_varnames!r}</code>\n"
        if inspect.isclass(obj):
            members = "|".join(
                f"{name}:{_source_text(value)}" for name, value in sorted(vars(obj).items()) if name != "__dict__"
            )
            return f"<class>{obj.__module__}.{obj.__qualname__}|{members}</class>\n"
        return f"<unavailable>{type(obj).__module__}.{type(obj).__qualname__}</unavailable>\n"


def _class_functions(cls: type[Any]) -> list[types.FunctionType]:
    functions: list[types.FunctionType] = []
    for name, raw in vars(cls).items():
        if name.startswith("__") and name.endswith("__"):
            continue
        if isinstance(raw, types.FunctionType):
            functions.append(raw)
        elif isinstance(raw, (staticmethod, classmethod)):
            if isinstance(raw.__func__, types.FunctionType):
                functions.append(raw.__func__)
        elif isinstance(raw, property):
            for accessor in (raw.fget, raw.fset, raw.fdel):
                if isinstance(accessor, types.FunctionType):
                    functions.append(accessor)
    return functions


def _implementation_classes(strategy: Any) -> list[type[Any]]:
    cls = strategy if inspect.isclass(strategy) else type(strategy)
    selected: list[type[Any]] = []
    for base in cls.__mro__:
        if base is object:
            continue
        module = getattr(base, "__module__", "")
        if base is cls or module.startswith("personal_quant.strategy"):
            selected.append(base)
    return selected


# --- legacy v1 -------------------------------------------------------------


def _legacy_helper_functions(classes: list[type[Any]]) -> dict[tuple[str, str], types.FunctionType]:
    """The exact v1 helper traversal, kept only for historical-row compatibility."""
    pending = [function for cls in classes for function in _class_functions(cls)]
    seen: set[tuple[str, str, int]] = set()
    helpers: dict[tuple[str, str], types.FunctionType] = {}
    while pending:
        function = pending.pop()
        key = (function.__module__, function.__qualname__, id(function))
        if key in seen:
            continue
        seen.add(key)
        for name in function.__code__.co_names:
            referred = function.__globals__.get(name)
            if not isinstance(referred, types.FunctionType):
                continue
            # Only same-module helpers are strategy implementation. Shared
            # contract/engine functions have their own API version and commit.
            if referred.__module__ != function.__module__:
                continue
            helper_key = (referred.__module__, referred.__qualname__)
            if helper_key not in helpers:
                helpers[helper_key] = referred
                pending.append(referred)
    return helpers


def _legacy_v1_fingerprint_for_class(cls: Any) -> str:
    classes = _implementation_classes(cls)
    helpers = _legacy_helper_functions(classes)
    parts: list[str] = [LEGACY_FINGERPRINT_ALGORITHM]
    for base in classes:
        parts.append(f"class:{base.__module__}.{base.__qualname__}\n{_source_text(base)}")
    for module, qualname in sorted(helpers):
        helper = helpers[(module, qualname)]
        parts.append(f"function:{module}.{qualname}\n{_source_text(helper)}")
    payload = "\n".join(parts).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def legacy_strategy_implementation_fingerprint(strategy: Any) -> str:
    """Recompute the pre-v0.7.2 v1 fingerprint for a still-unchanged strategy."""
    cls: Any = strategy if inspect.isclass(strategy) else type(strategy)
    return _legacy_v1_fingerprint_for_class(cls)


# --- implementation fingerprint v2 ----------------------------------------


def _walk_code(code: types.CodeType) -> Iterator[types.CodeType]:
    yield code
    for constant in code.co_consts:
        if isinstance(constant, types.CodeType):
            yield from _walk_code(constant)


def _helper_functions_with_nested_dependencies(classes: list[type[Any]]) -> dict[tuple[str, str], types.FunctionType]:
    pending = [function for cls in classes for function in _class_functions(cls)]
    seen: set[tuple[str, str, int]] = set()
    helpers: dict[tuple[str, str], types.FunctionType] = {}
    while pending:
        function = pending.pop()
        key = (function.__module__, function.__qualname__, id(function))
        if key in seen:
            continue
        seen.add(key)
        for code in _walk_code(function.__code__):
            for name in code.co_names:
                referred = function.__globals__.get(name)
                if not isinstance(referred, types.FunctionType):
                    continue
                if referred.__module__ != function.__module__:
                    continue
                helper_key = (referred.__module__, referred.__qualname__)
                if helper_key not in helpers:
                    helpers[helper_key] = referred
                    pending.append(referred)
    return helpers


def _constant_text(value: Any, depth: int = 0) -> str | None:
    """Return deterministic text for builtin constants, or None for objects."""
    if depth > 8:
        return None
    if value is None or isinstance(value, (bool, int, float, str, bytes)):
        return repr(value)
    if isinstance(value, tuple):
        items = [_constant_text(item, depth + 1) for item in value]
        if any(item is None for item in items):
            return None
        texts = [item for item in items if item is not None]
        if len(texts) == 1:
            return f"({texts[0]},)"
        return "(" + ",".join(texts) + ")"
    if isinstance(value, list):
        items = [_constant_text(item, depth + 1) for item in value]
        if any(item is None for item in items):
            return None
        texts = [item for item in items if item is not None]
        return "[" + ",".join(texts) + "]"
    if isinstance(value, (set, frozenset)):
        items = [_constant_text(item, depth + 1) for item in value]
        if any(item is None for item in items):
            return None
        ordered = sorted(item for item in items if item is not None)
        body = "{" + ",".join(ordered) + "}" if ordered else ""
        return f"{type(value).__name__}({body})"
    if isinstance(value, dict):
        entries: list[tuple[str, str]] = []
        for key, item in value.items():
            key_text = _constant_text(key, depth + 1)
            item_text = _constant_text(item, depth + 1)
            if key_text is None or item_text is None:
                return None
            entries.append((key_text, item_text))
        entries.sort(key=lambda pair: pair[0])
        return "{" + ",".join(f"{key}:{item}" for key, item in entries) + "}"
    return None


def _class_scope_global_names(cls: type[Any]) -> set[str]:
    """Names referenced while constructing the class body, excluding methods."""
    try:
        tree = ast.parse(_source_text(cls))
    except (SyntaxError, ValueError):
        return set()
    class_nodes = [node for node in tree.body if isinstance(node, ast.ClassDef)]
    if not class_nodes:
        return set()
    names: set[str] = set()
    node = class_nodes[0]
    expressions = [*node.bases, *(keyword.value for keyword in node.keywords), *node.decorator_list]
    for expression in expressions:
        names.update(item.id for item in ast.walk(expression) if isinstance(item, ast.Name))
    for statement in node.body:
        if isinstance(statement, ast.ClassDef):
            continue
        if isinstance(statement, (ast.FunctionDef, ast.AsyncFunctionDef)):
            for expression in [*statement.decorator_list, *statement.args.defaults]:
                names.update(item.id for item in ast.walk(expression) if isinstance(item, ast.Name))
            for keyword_default in statement.args.kw_defaults:
                if keyword_default is not None:
                    names.update(item.id for item in ast.walk(keyword_default) if isinstance(item, ast.Name))
            continue
        names.update(item.id for item in ast.walk(statement) if isinstance(item, ast.Name))
    return names


def _function_global_names(function: types.FunctionType) -> set[str]:
    names: set[str] = set()
    for code in _walk_code(function.__code__):
        names.update(code.co_names)
    return names


def _module_globals(cls: type[Any]) -> Mapping[str, Any]:
    module = sys.modules.get(getattr(cls, "__module__", ""))
    return vars(module) if module is not None else {}


def _implementation_constants(
    classes: list[type[Any]], helpers: dict[tuple[str, str], types.FunctionType]
) -> dict[str, str]:
    constants: dict[str, str] = {}
    for cls in classes:
        module_name = getattr(cls, "__module__", "")
        globals_ = _module_globals(cls)
        names = _class_scope_global_names(cls)
        for function in _class_functions(cls):
            names.update(_function_global_names(function))
        for name in sorted(names):
            if name not in globals_:
                continue
            text = _constant_text(globals_[name])
            if text is not None:
                constants[f"{module_name}.{name}"] = text
    for module, qualname in sorted(helpers):
        helper = helpers[(module, qualname)]
        for name in sorted(_function_global_names(helper)):
            if name not in helper.__globals__:
                continue
            text = _constant_text(helper.__globals__[name])
            if text is not None:
                constants[f"{module}.{name}"] = text
    return constants


def _v2_fingerprint_for_class(cls: Any) -> str:
    classes = _implementation_classes(cls)
    helpers = _helper_functions_with_nested_dependencies(classes)
    constants = _implementation_constants(classes, helpers)
    parts: list[str] = [FINGERPRINT_ALGORITHM]
    for base in classes:
        parts.append(f"class:{base.__module__}.{base.__qualname__}\n{_source_text(base)}")
    for module, qualname in sorted(helpers):
        helper = helpers[(module, qualname)]
        parts.append(f"function:{module}.{qualname}\n{_source_text(helper)}")
    for name in sorted(constants):
        parts.append(f"constant:{name}\n{constants[name]}")
    payload = "\n".join(parts).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def strategy_implementation_fingerprint(strategy: Any) -> str:
    """Return a stable SHA-256 identity for one strategy implementation."""
    cls: Any = strategy if inspect.isclass(strategy) else type(strategy)
    return _v2_fingerprint_for_class(cls)


# --- runtime / build environment ------------------------------------------


def _find_git_root() -> Path | None:
    current = Path(__file__).resolve()
    for directory in current.parents:
        if (directory / ".git").exists():
            return directory
    return None


def build_git_commit() -> str:
    """Return the build Git commit, preferring an explicit build environment."""
    configured = os.environ.get("PERSONAL_QUANT_BUILD_GIT_COMMIT", "").strip()
    if configured:
        return configured
    root = _find_git_root()
    if root is None:
        return UNKNOWN_GIT_COMMIT
    try:
        result = subprocess.run(
            ["git", "-C", str(root), "rev-parse", "HEAD"],
            capture_output=True,
            check=False,
            text=True,
            timeout=5,
        )
    except (OSError, subprocess.SubprocessError):
        return UNKNOWN_GIT_COMMIT
    commit = result.stdout.strip()
    if result.returncode != 0 or not commit:
        return UNKNOWN_GIT_COMMIT
    return commit


def _python_version() -> str:
    return f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"


def _python_implementation() -> str:
    return platform.python_implementation()


def _dependency_version(name: str) -> str:
    try:
        return importlib.metadata.version(name)
    except importlib.metadata.PackageNotFoundError:
        return "not-installed"


def core_dependency_versions() -> dict[str, str]:
    """Record all direct runtime dependencies, including missing ones explicitly."""
    return {name: _dependency_version(name) for name in RUNTIME_DEPENDENCIES}


def _find_uv_lock() -> Path | None:
    configured = os.environ.get(UV_LOCK_PATH_ENV, "").strip()
    if configured:
        candidate = Path(configured)
        return candidate if candidate.is_file() else None
    current = Path(__file__).resolve()
    for directory in current.parents:
        lock = directory / "uv.lock"
        if lock.is_file() and (directory / "pyproject.toml").is_file():
            return lock
    return None


def uv_lock_sha256(uv_lock_path: str | Path | None = None) -> str:
    """Hash the lock file; missing lock files are explicit, never fabricated."""
    path = Path(uv_lock_path) if uv_lock_path is not None else _find_uv_lock()
    if path is None or not path.is_file():
        return UNKNOWN_UV_LOCK_SHA256
    digest = hashlib.sha256()
    try:
        with path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(chunk)
    except OSError:
        return UNKNOWN_UV_LOCK_SHA256
    return digest.hexdigest()


def strategy_execution_identity(
    strategy: Any, *, uv_lock_path: str | Path | None = None
) -> dict[str, Any]:
    """Return the complete, queryable execution identity of a strategy."""
    cls: Any = strategy if inspect.isclass(strategy) else type(strategy)
    strategy_id = getattr(cls, "strategy_id", "")
    strategy_version = getattr(cls, "version", "")
    return {
        "schema_version": EXECUTION_IDENTITY_SCHEMA,
        "strategy_id": str(strategy_id),
        "strategy_version": str(strategy_version),
        "implementation_fingerprint": strategy_implementation_fingerprint(cls),
        "implementation_fingerprint_algorithm": FINGERPRINT_ALGORITHM,
        "python_version": _python_version(),
        "python_implementation": _python_implementation(),
        "dependency_versions": core_dependency_versions(),
        "uv_lock_sha256": uv_lock_sha256(uv_lock_path),
        "build_git_commit": build_git_commit(),
    }


def _canonical_hash(value: Mapping[str, Any]) -> str:
    encoded = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def execution_identity_hash(identity: Mapping[str, Any]) -> str:
    """Hash every field of the structured execution identity."""
    return _canonical_hash(identity)


def runtime_identity_hash(identity: Mapping[str, Any]) -> str:
    """Hash the runtime subset used by the same-id/version conflict gate.

    ``build_git_commit`` is intentionally provenance, not a compatibility lock:
    otherwise every unrelated commit would change all strategy identities and
    prevent new runs under unchanged strategy versions.
    """
    subset = {
        "schema_version": identity.get("schema_version"),
        "python_version": identity.get("python_version"),
        "python_implementation": identity.get("python_implementation"),
        "dependency_versions": identity.get("dependency_versions"),
        "uv_lock_sha256": identity.get("uv_lock_sha256"),
    }
    return _canonical_hash(subset)
