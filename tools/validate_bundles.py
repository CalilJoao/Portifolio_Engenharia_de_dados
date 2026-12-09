"""Valida os Declarative Automation Bundles sem precisar de workspace.

    databricks bundle schema > /tmp/bundle_schema.json
    python tools/validate_bundles.py --schema /tmp/bundle_schema.json

Mescla databricks.yml + resources/*.yml de cada projeto e valida contra o JSON Schema
exportado pelo próprio CLI. Pega chaves erradas e tipos inválidos antes do deploy.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import yaml
from jsonschema import Draft7Validator

ROOT = Path(__file__).resolve().parents[1]
PROJECTS = ["01-lakehouse-combustiveis", "02-ecommerce-dbt", "03-streaming-cdc"]


def load_schema(path: Path) -> dict:
    # O schema usa classes Unicode do Go (\p{L}, \p{N}) que o `re` do Python não aceita.
    text = path.read_text(encoding="utf-8").replace("\\\\p{L}", "A-Za-z").replace("\\\\p{N}", "0-9")
    return json.loads(text)


def merged_bundle(project: Path) -> dict:
    doc = yaml.safe_load((project / "databricks.yml").read_text(encoding="utf-8"))
    resources: dict = {}
    for f in sorted((project / "resources").glob("*.yml")):
        for kind, items in (yaml.safe_load(f.read_text(encoding="utf-8")) or {}).get("resources", {}).items():
            resources.setdefault(kind, {}).update(items)
    doc["resources"] = resources
    return doc


def leaves(error):
    if error.context:
        for child in error.context:
            yield from leaves(child)
    else:
        yield error


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--schema", type=Path, required=True)
    args = parser.parse_args()
    validator = Draft7Validator(load_schema(args.schema))
    failed = 0
    for name in PROJECTS:
        errors = list(validator.iter_errors(merged_bundle(ROOT / "projects" / name)))
        print(f"{name}: {'ok' if not errors else f'{len(errors)} erro(s)'}")
        for err in errors:
            for leaf in leaves(err):
                print(f"  - {'/'.join(map(str, leaf.absolute_path))}: {leaf.message[:200]}")
        failed += bool(errors)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
