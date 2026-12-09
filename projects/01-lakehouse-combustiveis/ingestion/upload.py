"""Envia a pasta de landing para um Volume do Unity Catalog pela Files API.

Autenticação via variáveis DATABRICKS_HOST e DATABRICKS_TOKEN (secrets do GitHub).
Arquivos já existentes com o mesmo tamanho são pulados: o upload é idempotente e o
Auto Loader só enxerga o que for realmente novo.
"""

from __future__ import annotations

import logging
from pathlib import Path

log = logging.getLogger("ingestion.upload")


def upload_tree(local_root: Path, volume_root: str) -> int:
    from databricks.sdk import WorkspaceClient

    w = WorkspaceClient()
    sent = 0
    for path in sorted(p for p in local_root.rglob("*") if p.is_file()):
        remote = f"{volume_root.rstrip('/')}/{path.relative_to(local_root).as_posix()}"
        size = path.stat().st_size
        try:
            meta = w.files.get_metadata(remote)
            if (meta.content_length or 0) == size and not path.name.startswith("_") and path.suffix == ".csv":
                log.info("pulando (já existe): %s", remote)
                continue
        except Exception:  # noqa: BLE001 - não existe
            pass
        with path.open("rb") as fh:
            w.files.upload(remote, fh, overwrite=True)
        sent += 1
        log.info("enviado: %s (%.1f MB)", remote, size / 1e6)
    log.info("Upload concluído: %s arquivos enviados", sent)
    return sent
