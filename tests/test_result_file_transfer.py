from __future__ import annotations

import hashlib
import io
from pathlib import Path

import pandas as pd
import pytest

from pycloud_parallel.controlplane.client_transport import _materialize_temporary_result
from pycloud_parallel.controlplane.node.results import _normalize_result_value, _resolve_single_data_ref
from pycloud_parallel.controlplane.result_download import write_download
from pycloud_parallel.controlplane.data_store import DataStore
from pycloud_parallel.data.ref import DataRef, object_storage_path


class Chunked(io.BytesIO):
    def __init__(self, data, length):
        super().__init__(data)
        self.headers = {"Content-Length": str(length)}

    def read(self, size=-1):
        assert size > 0
        return super().read(min(size, 2))


@pytest.mark.parametrize("body", [b"abc", b"badbytes", b"correct!"])
def test_atomic_download(tmp_path, body):
    expected = b"correct!"
    digest = "sha256:" + hashlib.sha256(expected).hexdigest()
    dest = tmp_path / "out"
    dest.write_bytes(b"original")
    response = Chunked(body, len(expected))
    if body == expected:
        assert write_download(response, dest, object_id=digest).read_bytes() == expected
    else:
        with pytest.raises(IOError):
            write_download(response, dest, object_id=digest)
        assert dest.read_bytes() == b"original"
    assert list(tmp_path.iterdir()) == [dest]


def test_nested_spill_remote_and_local_preserve_types(tmp_path):
    frame = pd.DataFrame({"v": range(200)}, index=pd.Index(range(3, 203), name="day"))
    value = {"nested": [frame, frame["v"], frame.to_numpy()]}
    artifact = _normalize_result_value(value, object_dir=str(tmp_path), result_limits=(100, 200))
    assert artifact.format == "resultbundle"
    ref = DataStore(str(tmp_path)).result_ref_from_stored_artifact(artifact)
    stored = object_storage_path(tmp_path, object_id=ref.object_id, fmt=ref.format)
    downloaded = tmp_path / "download"
    downloaded.write_bytes(stored.read_bytes())
    for restored in [_materialize_temporary_result(downloaded, result_ref=ref),
                     _resolve_single_data_ref(ref, object_dir=str(tmp_path))]:
        f, series, array = restored["nested"]
        pd.testing.assert_frame_equal(f, frame)
        pd.testing.assert_series_equal(series, frame["v"])
        assert (array == frame.to_numpy()).all()
    assert not downloaded.exists() and stored.exists()


def test_file_result_lifetime_and_legacy_json(tmp_path):
    p = tmp_path / "out"
    p.write_text('{"x":{"__type__":"int64","value":"9007199254740993"}}')
    ref = DataRef(ref_id="test", format="json", materialize_as="json")
    assert _materialize_temporary_result(p, result_ref=ref) == {"x": 9007199254740993}
    assert not p.exists()
    p.write_bytes(b"x")
    assert _materialize_temporary_result(p, result_ref=DataRef(ref_id="p", materialize_as="path")) == p
    assert p.exists()


def test_discovery_ref_released_only_after_verified_download(tmp_path, monkeypatch):
    from unittest.mock import Mock
    from pycloud_parallel.controlplane.discovery_client import DiscoveryServiceClient

    payload = b"complete"
    ref = DataRef(ref_id="job-ref", storage_id="sha256:" + hashlib.sha256(payload).hexdigest(),
                  format="bin", materialize_as="path", size_bytes=len(payload),
                  locator_kind="service_http", locator_token="http://service.invalid")
    client = DiscoveryServiceClient.__new__(DiscoveryServiceClient)
    client.timeout_sec = 1
    client._touch_data_ref = Mock()
    client._release_data_ref_if_consumed = Mock()
    responses = iter([Chunked(b"cut", len(payload)), Chunked(payload, len(payload))])
    monkeypatch.setattr("pycloud_parallel.controlplane.discovery_client.urlopen", lambda *a, **kw: next(responses))
    dest = tmp_path / "target"
    with pytest.raises(IOError, match="incomplete"):
        client.download_result_to_file(ref, target_path=str(dest))
    client._release_data_ref_if_consumed.assert_not_called()
    assert not dest.exists()
    assert client.download_result_to_file(ref, target_path=str(dest)).read_bytes() == payload
    client._release_data_ref_if_consumed.assert_called_once_with(ref)


def test_nested_table_fallback_without_parquet_engine(tmp_path, monkeypatch):
    from pycloud_parallel.controlplane.result_container import load_result_bundle, write_result_container

    def unavailable(*args):
        raise ImportError("no parquet engine")

    monkeypatch.setattr("pycloud_parallel.controlplane.result_container.write_dataframe_bundle_file", unavailable)
    frame = pd.DataFrame({"x": range(2200)})
    destination = tmp_path / "result"
    assert write_result_container({"table": frame}, tmp_path, destination) == "resultbundle"
    pd.testing.assert_frame_equal(load_result_bundle(destination)["table"], frame)


def test_mounted_service_spills_and_serves_file_in_chunks(tmp_path, monkeypatch):
    from pycloud_parallel.controlplane.startup_service_node import StartupServiceNode
    from pycloud_parallel.controlplane.http_gateway import StreamingHttpResponse

    (tmp_path / "file_result_mount.py").write_text(
        "def run(): return {'value': 'v' * (5 * 1024 * 1024)}\n", encoding="utf-8"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    node = StartupServiceNode(node_id="mount-file-test", artifact_dir=str(tmp_path / "objects-root"), service_http_bind="")
    try:
        mount = node.mount_python_module_service(service_name="files", entry_module="file_result_mount", policy_id="default_safe")
        status, body = node._invoke_mounted_startup_service(mount.service_id, "run", {}, "", 5)
        assert status == 200
        ref = body["data"]
        assert isinstance(ref, DataRef)
        response = node._extra_get_mounted_startup_service(mount.service_id, ["objects", ref.object_id], {})
        assert isinstance(response, StreamingHttpResponse)
        digest = hashlib.sha256()
        for chunk in response.body_iter:
            assert len(chunk) <= 1024 * 1024
            digest.update(chunk)
        assert ref.object_id == "sha256:" + digest.hexdigest()
    finally:
        node.close()
