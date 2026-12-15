"""Write spilled structured results incrementally, keeping array and table data in files."""
from __future__ import annotations

import json
import shutil
import tempfile
import zipfile
from pathlib import Path

from pycloud_parallel.controlplane.config import validate_bytes_materialize_size, validate_object_size_bytes
from pycloud_parallel.controlplane.object_file_source import (
    write_dataframe_bundle_file, write_ndarray_file, write_series_bundle_file,
)
from pycloud_parallel.controlplane.serialization import (
    MAX_ARROW_RECURSION_DEPTH, _normalize_mapping_key, convert_dict_to_arrow, serialize_arrow_compatible,
)


def write_result_container(value, directory: Path, destination: Path) -> str:
    """Plain containers retain the old JSON format. Tabular leaves get archive members."""
    try:
        from numpy import ndarray
    except ImportError:
        ndarray = ()
    try:
        from pandas import DataFrame, Series
    except ImportError:
        DataFrame = Series = ()

    with tempfile.TemporaryDirectory(dir=directory) as work:
        root = Path(work)
        manifest = root / "value.json"
        parts = []

        def write(item, location, out):
            if len(location) > MAX_ARROW_RECURSION_DEPTH:
                raise ValueError("result exceeds maximum container depth")
            if isinstance(item, dict):
                seen = set()
                out.write("{")
                for key, child in item.items():
                    key = _normalize_mapping_key(key, path="result", existing_keys=seen)
                    if seen:
                        out.write(",")
                    seen.add(key)
                    out.write(json.dumps(key, ensure_ascii=False))
                    out.write(":")
                    write(child, [*location, key], out)
                out.write("}")
            elif isinstance(item, (list, tuple)):
                out.write("[")
                for i, child in enumerate(item):
                    if i:
                        out.write(",")
                    write(child, [*location, i], out)
                out.write("]")
            elif isinstance(item, str):
                out.write('"')
                for pos in range(0, len(item), 65536):
                    out.write(json.dumps(item[pos:pos + 65536], ensure_ascii=False)[1:-1])
                out.write('"')
            elif isinstance(item, (DataFrame, Series, ndarray, Path, bytes, bytearray, memoryview)):
                member = root / str(len(parts))
                if isinstance(item, (DataFrame, Series)):
                    kind = "dataframe" if isinstance(item, DataFrame) else "series"
                    writer = write_dataframe_bundle_file if kind == "dataframe" else write_series_bundle_file
                    try:
                        writer(member, item)
                    except (ImportError, ValueError, TypeError):
                        kind = "table-json-lines"
                        with member.open("w", encoding="utf-8") as rows:
                            for start in range(0, max(1, len(item)), 1024):
                                chunk = serialize_arrow_compatible(item.iloc[start:start + 1024])
                                json.dump(chunk, rows, ensure_ascii=False, separators=(",", ":"))
                                rows.write("\n")
                elif isinstance(item, ndarray):
                    kind = "ndarray"
                    write_ndarray_file(member, item)
                elif isinstance(item, Path):
                    kind = "path"
                    shutil.copyfile(item, member)
                else:
                    kind = "bytes"
                    member.write_bytes(item)
                parts.append((location, kind))
                out.write("null")
            else:
                out.write(json.dumps(serialize_arrow_compatible(item), ensure_ascii=False, separators=(",", ":")))

        with manifest.open("w", encoding="utf-8") as out:
            write(value, [], out)
        validate_object_size_bytes(manifest.stat().st_size, context="result object")
        if not parts:
            manifest.replace(destination)
            return "json"
        with zipfile.ZipFile(destination, "w") as archive:
            archive.write(manifest, "value.json")
            archive.writestr("parts.json", json.dumps(parts, ensure_ascii=False).encode())
            for i in range(len(parts)):
                archive.write(root / str(i), str(i))
        validate_object_size_bytes(destination.stat().st_size, context="result object")
        return "resultbundle"


def load_result_bundle(path: Path):
    from pycloud_parallel.controlplane.client_transport import _read_tabular_result

    formats = {"dataframe": "dfbundle", "series": "seriesbundle", "ndarray": "npy", "bytes": "bin", "path": "bin",
               "table-json-lines": "jsonl"}
    owned = []
    try:
        with zipfile.ZipFile(path) as archive:
            with archive.open("value.json") as fp:
                container = [json.load(fp)]
            with archive.open("parts.json") as fp:
                parts = json.load(fp)
            # Apply the same in-memory ceiling to the aggregate binary payload
            # before extracting any member. File-only downloads bypass decoding.
            binary_size = sum(archive.getinfo(str(i)).file_size for i, (_, kind) in enumerate(parts) if kind == "bytes")
            validate_bytes_materialize_size(binary_size, context="result bundle bytes")
            for i, (location, kind) in enumerate(parts):
                parent = container
                keys = [0, *location]
                for key in keys[:-1]:
                    parent = parent[key]
                fmt = formats[kind]
                with tempfile.NamedTemporaryFile(suffix=f".{fmt}", delete=False) as fp:
                    member = Path(fp.name)
                    owned.append(member)
                    with archive.open(str(i)) as source:
                        shutil.copyfileobj(source, fp)
                if kind == "path":
                    parent[keys[-1]] = member
                elif kind == "table-json-lines":
                    import pandas as pd

                    with member.open(encoding="utf-8") as rows:
                        parent[keys[-1]] = pd.concat([convert_dict_to_arrow(json.loads(line)) for line in rows])
                    member.unlink()
                elif kind == "bytes":
                    parent[keys[-1]] = member.read_bytes()
                    member.unlink()
                else:
                    parent[keys[-1]] = _read_tabular_result(member, fmt, kind)
                    member.unlink()
            return convert_dict_to_arrow(container[0])
    except BaseException:
        for member in owned:
            member.unlink(missing_ok=True)
        raise
