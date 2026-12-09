"""CLI de extração: baixa ANP, BCB e IBGE para uma pasta de landing.

python ingestion/extract.py --dest .data/landing --semesters 4
python ingestion/extract.py --dest .data/landing --upload-to /Volumes/workspace/combustiveis/landing
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import UTC, date, datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "src"))

import sources  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dest", required=True, type=Path)
    parser.add_argument("--semesters", type=int, default=4, help="Quantos semestres ZIP da ANP baixar")
    parser.add_argument("--start", default="2020-01-01", help="Início das séries do BCB")
    parser.add_argument("--sources", default="anp,bcb,ibge")
    parser.add_argument("--upload-to", default=None, help="Caminho de Volume UC para enviar o landing")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args.dest.mkdir(parents=True, exist_ok=True)
    wanted = set(args.sources.split(","))
    manifest: list[dict] = []
    if "ibge" in wanted:
        manifest += sources.extract_ibge(args.dest)
    if "bcb" in wanted:
        manifest += sources.extract_bcb(args.dest, date.fromisoformat(args.start))
    if "anp" in wanted:
        manifest += sources.extract_anp(args.dest, args.semesters)

    summary = {"extraido_em": datetime.now(UTC).isoformat(timespec="seconds"), "arquivos": manifest}
    (args.dest / "_manifest.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    logging.info("Landing pronto: %s arquivos", len(manifest))

    if args.upload_to:
        from upload import upload_tree

        upload_tree(args.dest, args.upload_to)


if __name__ == "__main__":
    main()
