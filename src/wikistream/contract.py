"""The upstream contract: Wikimedia's own JSON Schemas, pinned in this repository.

Every event Wikimedia publishes names its schema version in `$schema`. The producer checks each
raw event against the pinned copy of that version before normalizing it, and counts what it saw:
events per version, events that break their schema, and versions that are not pinned. The check
observes; it does not drop events. `slim()` and `slim_revert()` still decide what is published,
so a new optional field upstream cannot stop the pipeline, but it shows up in the run's stats.

`python -m wikistream.contract upstream` compares the pinned set with Wikimedia's schema repository
and reports new versions, deprecations and edits to pinned files.

Errors are recorded by JSON path and rule only, never by value, so no user name reaches the stats.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from collections import Counter
from pathlib import Path
from typing import Any

import jsonschema

SCHEMAS = Path(__file__).resolve().parent / "schemas"
REPOSITORY = "https://schema.wikimedia.org/repositories/primary/jsonschema/"
USER_AGENT = "wikistream-portfolio/1.0 (https://github.com/VasilenData)"
MAX_EXAMPLES = 5


def pinned() -> dict[str, dict[str, Any]]:
    """`$id` -> schema, for every pinned version listed in SOURCES.json."""
    sources = json.loads((SCHEMAS / "SOURCES.json").read_text("utf-8"))["schemas"]
    out = {}
    for schema_id, entry in sources.items():
        schema = json.loads((SCHEMAS / entry["file"]).read_text("utf-8"))
        if schema.get("$id") != schema_id:
            raise ValueError(f"{entry['file']} has $id {schema.get('$id')!r}, expected {schema_id!r}")
        out[schema_id] = schema
    return out


class Contract:
    """Counts each event against the pinned schema its `$schema` names."""

    def __init__(self, schemas: dict[str, dict[str, Any]] | None = None, expected: str | None = None):
        schemas = pinned() if schemas is None else schemas
        self.validators = {sid: jsonschema.Draft7Validator(s) for sid, s in schemas.items()}
        self.expected = expected  # family prefix the stream should carry, e.g. /mediawiki/recentchange/
        self.versions: Counter[str] = Counter()
        self.nonconforming: Counter[str] = Counter()
        self.unknown = 0
        self.examples: list[dict[str, str]] = []

    def check(self, raw: Any) -> str | None:
        """Record one raw event. Returns None if it conforms, else a short reason."""
        version = raw.get("$schema") if isinstance(raw, dict) else None
        if not isinstance(version, str) or version not in self.validators:
            self.unknown += 1
            label = version if isinstance(version, str) else "(missing)"
            self._example(label[:120], "", "unpinned version")
            return "unpinned version"
        self.versions[version] += 1
        if self.expected and not version.startswith(self.expected):
            self.nonconforming[version] += 1
            self._example(version, "$schema", "unexpected family")
            return "unexpected family"
        error = jsonschema.exceptions.best_match(self.validators[version].iter_errors(raw))
        if error is None:
            return None
        self.nonconforming[version] += 1
        path = "/".join(str(p) for p in error.absolute_path)
        if error.validator == "required" and isinstance(error.instance, dict):
            # Name the missing property (a schema key, never a value from the event).
            missing = [key for key in error.validator_value if key not in error.instance]
            path = "/".join(filter(None, [path, missing[0] if missing else ""]))
        self._example(version, path, str(error.validator))
        return f"{path or '(root)'}: {error.validator}"

    def _example(self, version: str, path: str, rule: str) -> None:
        if len(self.examples) < MAX_EXAMPLES:
            self.examples.append({"schema": version, "path": path, "rule": rule})

    def summary(self) -> dict[str, Any]:
        checked = sum(self.versions.values()) + self.unknown
        return {
            "checked": checked,
            "conforming": sum(self.versions.values()) - sum(self.nonconforming.values()),
            "nonconforming": sum(self.nonconforming.values()),
            "unpinned_version": self.unknown,
            "versions": dict(sorted(self.versions.items())),
            "examples": self.examples,
        }


def _get(url: str) -> bytes:
    import requests

    response = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=30)
    response.raise_for_status()
    return response.content


def upstream(get=_get) -> dict[str, Any]:
    """Compare the pinned schemas with what Wikimedia's schema repository publishes today."""
    sources = json.loads((SCHEMAS / "SOURCES.json").read_text("utf-8"))["schemas"]
    families: dict[str, set[str]] = {}
    for schema_id in sources:
        family, _, version = schema_id.strip("/").rpartition("/")
        families.setdefault(family, set()).add(version)
    report: dict[str, Any] = {"families": {}, "changed_files": [], "drift": False}
    for family, versions in sorted(families.items()):
        listing = json.loads(get(f"{REPOSITORY}{family}/"))
        names = {item["name"] for item in listing if isinstance(item, dict)}
        published = sorted(n for n in names if n[:1].isdigit() and "." in n and not n.endswith(".yaml"))
        new = sorted(set(published) - versions)
        deprecated = "DEPRECATED.md" in names
        report["families"][family] = {"pinned": sorted(versions), "published": published,
                                      "new_versions": new, "deprecated": deprecated}
    for schema_id, entry in sorted(sources.items()):
        if hashlib.sha256(get(entry["url"])).hexdigest() != entry["sha256"]:
            report["changed_files"].append(schema_id)
    report["drift"] = bool(report["changed_files"]) or any(f["new_versions"] for f in report["families"].values())
    return report


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = ap.add_subparsers(dest="command", required=True)
    up = sub.add_parser("upstream", help="compare pinned schemas with Wikimedia's schema repository")
    up.add_argument("--out", help="also write the report to this JSON file")
    up.add_argument("--strict", action="store_true", help="exit 1 on a new version or a changed pinned file")
    a = ap.parse_args()
    report = upstream()
    text = json.dumps(report, indent=2)
    print(text)
    if a.out:
        Path(a.out).write_text(text + "\n", encoding="utf-8")
    if a.strict and report["drift"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
