"""Topic filters, optionally with named levels: ``{site}/{line}/+/telemetry``. No I/O."""

from __future__ import annotations

import re
from dataclasses import dataclass

_NAMED_LEVEL_RE = re.compile(r"^\{([A-Za-z0-9_]+)\}$")
# Columns every row already has.
RESERVED_NAMES = frozenset({"message_key", "created_at"})


@dataclass(frozen=True)
class TopicPattern:
    """One subscription: the MQTT filter, and the name of each level that has one."""

    text: str
    filter: str
    names: tuple[str | None, ...]

    def __str__(self) -> str:
        return self.text

    def match(self, topic: str) -> dict[str, str] | None:
        """The named levels of ``topic``, or ``None`` if the filter does not match it."""
        levels = topic.split("/")
        wanted = self.filter.split("/")
        if topic.startswith("$") and wanted[0] in ("+", "#"):
            return None  # wildcards never match the broker's own $ topics
        if wanted[-1] == "#":
            wanted = wanted[:-1]
            if len(levels) < len(wanted):
                return None
        elif len(levels) != len(wanted):
            return None
        if any(w not in ("+", level) for w, level in zip(wanted, levels, strict=False)):
            return None
        return {n: level for n, level in zip(self.names, levels, strict=False) if n is not None}


def parse_topic(text: str) -> TopicPattern:
    """Parse one ``MQTT_TOPICS`` entry. Raises ``ValueError`` if it is not a valid filter."""
    text = text.strip()
    if not text or "\0" in text:
        raise ValueError(f"not a topic filter: {text!r}")
    if text.startswith("$share/"):
        raise ValueError(f"shared subscriptions are not supported: {text!r}")
    levels, names = [], []
    parts = text.split("/")
    for position, part in enumerate(parts):
        named = _NAMED_LEVEL_RE.match(part)
        if named:
            levels.append("+")
            names.append(named.group(1))
            continue
        if "{" in part or "}" in part:
            raise ValueError(f"a name must be a whole level, e.g. a/{{name}}/b: {text!r}")
        if "+" in part and part != "+":
            raise ValueError(f"+ must be a whole level: {text!r}")
        if "#" in part and (part != "#" or position != len(parts) - 1):
            raise ValueError(f"# must be the whole last level: {text!r}")
        levels.append(part)
        names.append(None)
    used = [n for n in names if n is not None]
    if len(set(used)) != len(used):
        raise ValueError(f"a level name is used twice: {text!r}")
    if reserved := sorted(RESERVED_NAMES & set(used)):
        raise ValueError(f"reserved level name {', '.join(reserved)}: {text!r}")
    return TopicPattern(text, "/".join(levels), tuple(names))
