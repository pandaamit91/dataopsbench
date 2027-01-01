"""Direct Iceberg metadata rewrites that PyIceberg 0.8.1 cannot commit itself.

- expire_snapshots: Iceberg's snapshot expiry (remove snapshots from metadata, then delete
  data files no surviving snapshot references). PyIceberg 0.8.1 has no expiry API.
- set_snapshot_times: used by task seeds to give snapshots realistic commit times
  (a table loaded weekly over a quarter should not look like it was written in one second).

Both write a new metadata file and swap the catalog pointer with the same compare-and-swap
the SqlCatalog uses for ordinary commits.
"""
from __future__ import annotations

import contextlib
import random
import uuid

from pyiceberg.catalog import Catalog, MetastoreCatalog
from pyiceberg.catalog.sql import IcebergTables
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.serializers import ToOutputFile
from pyiceberg.table.metadata import MetadataLogEntry
from sqlalchemy import update
from sqlalchemy.orm import Session


def _swap(catalog, table, new_metadata):
    ident = table.name()
    ns = Catalog.namespace_to_string(Catalog.namespace_from(ident))
    name = Catalog.table_name_from(ident)
    version = MetastoreCatalog._parse_metadata_version(table.metadata_location) + 1
    loc = f"{table.metadata.location}/metadata/{version:05d}-{uuid.uuid4()}.metadata.json"
    new_metadata = new_metadata.model_copy(update={
        "metadata_log": list(new_metadata.metadata_log) + [
            MetadataLogEntry(metadata_file=table.metadata_location,
                             timestamp_ms=table.metadata.last_updated_ms)]})
    ToOutputFile.table_metadata(new_metadata, table.io.new_output(loc))
    with Session(catalog.engine) as s:
        r = s.execute(update(IcebergTables).where(
            IcebergTables.catalog_name == catalog.name, IcebergTables.table_namespace == ns,
            IcebergTables.table_name == name, IcebergTables.metadata_location == table.metadata_location,
        ).values(metadata_location=loc, previous_metadata_location=table.metadata_location))
        if r.rowcount < 1:
            raise CommitFailedException(f"Table has been updated by another process: {ns}.{name}")
        s.commit()
    return catalog.load_table(ident)


@contextlib.contextmanager
def deterministic_snapshot_ids(seed: int):
    """Seed-time snapshot ids from a seeded RNG, so rebuilding a task's initial state (e.g.
    when rescoring) reproduces the same ids that task SQL may reference (VERSION AS OF)."""
    import pyiceberg.table.metadata as m
    rng, orig = random.Random(seed), m._generate_snapshot_id
    m._generate_snapshot_id = lambda: rng.getrandbits(62) + 1
    try:
        yield
    finally:
        m._generate_snapshot_id = orig


def _files(table, snapshot_id) -> set[str]:
    return {t.file.file_path for t in table.scan(snapshot_id=snapshot_id).plan_files()}


def expire_snapshots(catalog, table, expire_ids: set[int]) -> dict:
    """Remove `expire_ids` from the table's metadata and delete data files that no remaining
    snapshot references. Returns Spark-style counts."""
    expire_ids = set(expire_ids)
    md = table.metadata
    keep = [s for s in md.snapshots if s.snapshot_id not in expire_ids]
    gone = [s for s in md.snapshots if s.snapshot_id in expire_ids]
    if not gone:
        return {"deleted_data_files_count": 0, "deleted_manifest_lists_count": 0}
    kept_files = set().union(*(_files(table, s.snapshot_id) for s in keep)) if keep else set()
    gone_files = set().union(*(_files(table, s.snapshot_id) for s in gone))
    new_md = md.model_copy(update={
        "snapshots": keep,
        "snapshot_log": [e for e in md.snapshot_log if e.snapshot_id not in expire_ids],
    })
    _swap(catalog, table, new_md)
    # Iceberg deletes unreferenced files after committing the metadata change
    deleted = 0
    for path in sorted(gone_files - kept_files):
        try:
            table.io.delete(path)
            deleted += 1
        except (FileNotFoundError, OSError):
            pass
    for s in gone:
        try:
            table.io.delete(s.manifest_list)
        except (FileNotFoundError, OSError):
            pass
    return {"deleted_data_files_count": deleted, "deleted_manifest_lists_count": len(gone)}


def set_snapshot_times(catalog, table, times_ms: dict[int, int]):
    """Rewrite commit timestamps (snapshot -> epoch ms). Seed-time only."""
    md = table.metadata
    snaps = [s.model_copy(update={"timestamp_ms": times_ms.get(s.snapshot_id, s.timestamp_ms)})
             for s in md.snapshots]
    log = [e.model_copy(update={"timestamp_ms": times_ms.get(e.snapshot_id, e.timestamp_ms)})
           for e in md.snapshot_log]
    last = max([md.last_updated_ms] + list(times_ms.values()))
    return _swap(catalog, table, md.model_copy(update={"snapshots": snaps, "snapshot_log": log,
                                                       "last_updated_ms": last}))


def _local(path: str) -> str:
    return path[len("file://"):] if path.startswith("file://") else path[len("file:"):] if path.startswith("file:") else path


def referenced_files(table) -> set[str]:
    """Every file the table's metadata reaches: metadata files, manifest lists, manifests,
    and data files of every snapshot (including deleted manifest entries, as Iceberg does)."""
    md = table.metadata
    refs = {_local(table.metadata_location)} | {_local(e.metadata_file) for e in md.metadata_log}
    for s in md.snapshots:
        refs.add(_local(s.manifest_list))
        for m in s.manifests(table.io):
            refs.add(_local(m.manifest_path))
            for entry in m.fetch_manifest_entry(table.io, discard_deleted=False):
                refs.add(_local(entry.data_file.file_path))
    return refs


def orphan_files(table, older_than_ms: int, location: str | None = None) -> list[str]:
    """Files under `location` (default: the table location) that no table metadata
    references and that were last modified before `older_than_ms`. Like Iceberg's
    remove_orphan_files, this cannot tell a stray file from one an in-flight write has not
    committed yet, or from a file another table at the same location references."""
    import os
    root = _local(location or table.metadata.location)
    refs = referenced_files(table)
    out = []
    for d, _, files in os.walk(root):
        for f in files:
            p = os.path.join(d, f)
            if p not in refs and os.stat(p).st_mtime * 1000 < older_than_ms:
                out.append(p)
    return sorted(out)
