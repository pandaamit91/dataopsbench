"""Read Iceberg tables whose files were moved after they were written.

Iceberg records absolute paths in its metadata. Sandboxed episodes are written under
/out/<episode> inside the container and then moved to the runs folder on the host, so the
recorded paths no longer exist. RemapFileIO rewrites one path prefix to another for every
file PyIceberg opens (metadata and data alike), leaving the episode's files untouched.

    catalog = SqlCatalog(..., **remap_properties("/out/ep", "/Users/me/dataopsbench-runs/ep"))
"""
from __future__ import annotations

import sqlite3
from pathlib import Path

import pyarrow.fs as pafs
from pyiceberg.io.pyarrow import PyArrowFileIO

SRC, DST = "dob.remap.from", "dob.remap.to"


class _RemapHandler(pafs.FileSystemHandler):
    def __init__(self, src: str, dst: str):
        self.src, self.dst = src.rstrip("/"), dst.rstrip("/")
        self.fs = pafs.LocalFileSystem()

    def _m(self, p: str) -> str:
        return self.dst + p[len(self.src):] if p == self.src or p.startswith(self.src + "/") else p

    def get_type_name(self):
        return "dob-remap"

    def equals(self, other):
        return isinstance(other, _RemapHandler) and (other.src, other.dst) == (self.src, self.dst)

    def normalize_path(self, path):
        return path

    def get_file_info(self, paths):
        return self.fs.get_file_info([self._m(p) for p in paths])

    def get_file_info_selector(self, selector):
        return self.fs.get_file_info(pafs.FileSelector(self._m(selector.base_dir),
                                                       selector.allow_not_found, selector.recursive))

    def create_dir(self, path, recursive):
        self.fs.create_dir(self._m(path), recursive=recursive)

    def delete_dir(self, path):
        self.fs.delete_dir(self._m(path))

    def delete_dir_contents(self, path, missing_dir_ok=False):
        self.fs.delete_dir_contents(self._m(path), missing_dir_ok=missing_dir_ok)

    def delete_root_dir_contents(self):
        raise PermissionError("refusing to delete the root directory")

    def delete_file(self, path):
        self.fs.delete_file(self._m(path))

    def move(self, src, dest):
        self.fs.move(self._m(src), self._m(dest))

    def copy_file(self, src, dest):
        self.fs.copy_file(self._m(src), self._m(dest))

    def open_input_stream(self, path):
        return self.fs.open_input_stream(self._m(path))

    def open_input_file(self, path):
        return self.fs.open_input_file(self._m(path))

    def open_output_stream(self, path, metadata):
        return self.fs.open_output_stream(self._m(path), metadata=metadata)

    def open_append_stream(self, path, metadata):
        return self.fs.open_append_stream(self._m(path), metadata=metadata)


class RemapFileIO(PyArrowFileIO):
    def _initialize_fs(self, scheme: str, netloc: str | None = None):
        src, dst = self.properties.get(SRC), self.properties.get(DST)
        if scheme in ("file", "") and src and dst:
            return pafs.PyFileSystem(_RemapHandler(src, dst))
        return super()._initialize_fs(scheme, netloc)


def recorded_root(catalog_db: Path) -> str | None:
    """The episode folder path recorded in a catalog's metadata (the part before /warehouse/)."""
    try:
        con = sqlite3.connect(f"file:{catalog_db}?mode=ro", uri=True)
        row = con.execute("SELECT metadata_location FROM iceberg_tables "
                          "WHERE metadata_location IS NOT NULL LIMIT 1").fetchone()
        con.close()
    except sqlite3.Error:
        return None
    if not row or "/warehouse/" not in row[0]:
        return None
    loc = row[0].removeprefix("file://")
    return loc[: loc.index("/warehouse/")]


def remap_properties(src: str | None, dst: str) -> dict:
    if not src or Path(src) == Path(dst):
        return {}
    return {"py-io-impl": "dataopsbench.fileio.RemapFileIO", SRC: src, DST: dst}
