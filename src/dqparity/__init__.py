"""Check that lakehouse tables match the tables they were loaded from."""

from importlib import import_module
from importlib.metadata import PackageNotFoundError, version
from typing import TYPE_CHECKING, Any

from .errors import CheckFailed, ConfigError, ConnectionFailed, DQParityError
from .model import NotChecked, RunResult

if TYPE_CHECKING:
    from .drafting import draft, draft_from_pipeline
    from .mapping import TableMap, load_map, map_tables
    from .rulebook import rules
    from .runner import run
    from .transform import Transformations, expect, transformations

try:
    __version__ = version("dqparity")
except PackageNotFoundError:  # the wheel is on sys.path without being installed
    __version__ = "0.7.0"

__all__ = [
    "CheckFailed",
    "ConfigError",
    "ConnectionFailed",
    "DQParityError",
    "NotChecked",
    "RunResult",
    "TableMap",
    "Transformations",
    "__version__",
    "draft",
    "draft_from_pipeline",
    "expect",
    "load_map",
    "map_tables",
    "rules",
    "run",
    "transformations",
]

_LAZY = {
    "run": ".runner",
    "rules": ".rulebook",
    "draft": ".drafting",
    "draft_from_pipeline": ".drafting",
    "map_tables": ".mapping",
    "load_map": ".mapping",
    "TableMap": ".mapping",
    "Transformations": ".transform",
    "expect": ".transform",
    "transformations": ".transform",
}


def __getattr__(name: str) -> Any:
    if name not in _LAZY:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(import_module(_LAZY[name], __name__), name)
    globals()[name] = value
    return value
