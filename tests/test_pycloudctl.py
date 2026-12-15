from __future__ import annotations

"""Tests for the pycloudctl CLI surface."""

import hashlib
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from pycloud_parallel.controlplane import ctl
from pycloud_parallel.controlplane import server as controlplane_server
from pycloud_parallel.data.ref import DataRef, object_id_from_sha256_hex, data_ref_to_payload
from pycloud_parallel.controlplane.node.filesystem import (
    _code_content_dir,
    _code_index_link_path,
    _code_index_meta_path,
    _code_variant_dir,
    _ensure_code_index_entry,
    _managed_globals_scope_dir,
)


def _mock_public_host(host: str, *, remote_hint: str = "") -> str:
    del remote_hint
    text = str(host or "").strip()
    if text in {"", "0.0.0.0", "::", "[::]"}:
        return "10.0.0.9"
    return text.strip("[]")


def test_default_node_worker_capacity_is_positive(monkeypatch):
    monkeypatch.setattr(ctl.os, "cpu_count", lambda: 8)
    assert ctl._default_node_worker_capacity() == 4


def test_default_node_worker_capacity_handles_single_cpu(monkeypatch):
    monkeypatch.setattr(ctl.os, "cpu_count", lambda: 1)
    assert ctl._default_node_worker_capacity() == 1


def test_node_registration_match_requires_control_addr_and_instance_id():
    row = {
        "node_id": "node-a",
        "node_instance_id": "node-a-new",
        "control_addr": "http://10.0.0.9:50061",
    }

    assert ctl._node_registration_matches(
        row,
        node_id="node-a",
        control_addr="10.0.0.9:50061",
        node_instance_id="node-a-new",
    )
    assert not ctl._node_registration_matches(
        row,
        node_id="node-a",
        control_addr="10.0.0.8:50061",
        node_instance_id="node-a-new",
    )
    assert not ctl._node_registration_matches(
        row,
        node_id="node-a",
        control_addr="10.0.0.9:50062",
        node_instance_id="node-a-new",
    )
    assert not ctl._node_registration_matches(
        row,
        node_id="node-a",
        control_addr="10.0.0.9:50061",
        node_instance_id="node-a-old",
    )


def test_ctl_parser_accepts_start_command():
    parser = ctl.build_parser()
    args = parser.parse_args(["start"])
    assert args.command == "start"
    assert args.local is False
    assert args.controlplane_port == 50051
    assert not hasattr(args, "node_worker_capacity")
    assert args.env == []


def test_ctl_parser_accepts_dev_profile_commands():
    parser = ctl.build_parser()
    args = parser.parse_args(["dev-start", "--nodes", "3"])
    assert args.command == "dev-start"
    assert args.nodes == 3
    args = parser.parse_args(["stack-start", "--nodes", "2", "--loopback"])
    assert args.command == "stack-start"
    assert args.nodes == 2
    assert args.local is True
    args = parser.parse_args(["dev-restart", "--nodes", "0"])
    assert args.command == "dev-restart"
    assert args.nodes == 0
    args = parser.parse_args(["dev-stop"])
    assert args.command == "dev-stop"
    args = parser.parse_args(["stopall"])
    assert args.command == "stopall"


def test_ctl_parser_accepts_upgrade_nodes_command(tmp_path):
    wheel = tmp_path / "pycloud_parallel-1.0.0-py3-none-any.whl"
    wheel.write_bytes(b"wheel")
    parser = ctl.build_parser()

    args = parser.parse_args(["upgrade-nodes", "--target", "10.0.0.1:50051", "--wheel", str(wheel), "--restart"])

    assert args.command == "upgrade-nodes"
    assert args.target == "10.0.0.1:50051"
    assert args.wheel == str(wheel)
    assert args.restart is True


def test_ctl_parser_accepts_install_node_packages_command():
    parser = ctl.build_parser()

    args = parser.parse_args([
        "install-node-packages",
        "--target",
        "10.0.0.1:50051",
        "--node-ids",
        "node-a",
        "--requirement",
        "setuptools==65.5.0",
        "--restart",
    ])

    assert args.command == "install-node-packages"
    assert args.target == "10.0.0.1:50051"
    assert args.node_ids == "node-a"
    assert args.requirement == ["setuptools==65.5.0"]
    assert args.restart is True


def test_ctl_parser_accepts_admin_token_command():
    parser = ctl.build_parser()

    args = parser.parse_args(["admin-token", "--target", "10.0.0.1:50051", "--old-token", "old", "--token", "new"])

    assert args.command == "admin-token"
    assert args.target == "10.0.0.1:50051"
    assert args.old_token == "old"
    assert args.token == "new"


def test_cmd_admin_token_generate_only(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(ctl, "_generate_admin_token", lambda: "generated-token")
    parser = ctl.build_parser()
    args = parser.parse_args(["--runtime-root", str(tmp_path), "admin-token", "--generate-only"])

    assert ctl._cmd_admin_token(args) == 0
    assert capsys.readouterr().out.strip() == "generated-token"
    assert json.loads((tmp_path / "admin_token").read_text(encoding="utf-8")) == {
        "current_token": "generated-token",
        "previous_tokens": [],
    }


def test_local_admin_token_window_preserves_previous_two(tmp_path):
    (tmp_path / "admin_token").write_text("legacy-current\n", encoding="utf-8")
    assert ctl._load_local_admin_token_window(tmp_path) == ("legacy-current", [])

    ctl._write_local_admin_token_window(tmp_path, "token-new", ["legacy-current", "prev-1", "prev-2"])

    assert ctl._load_local_admin_token_window(tmp_path) == ("token-new", ["legacy-current", "prev-1"])
    assert ctl._load_local_admin_token(tmp_path) == "token-new"


def test_cmd_admin_token_sets_selected_nodes(tmp_path, monkeypatch):
    calls = []
    (tmp_path / "admin_token").write_text(
        json.dumps({"current_token": "old-local", "previous_tokens": ["prev-1", "prev-2"]}),
        encoding="utf-8",
    )
    monkeypatch.setattr(ctl, "_ensure_controlplane_host_command_allowed", lambda *_args, **_kwargs: None)

    class FakeInfoCenterClient:
        def __init__(self, target, *, timeout_sec=10.0):
            calls.append(("infocenter", target, timeout_sec))

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def list_selected_nodes(self, **kwargs):
            calls.append(("list_nodes", kwargs))
            return [
                SimpleNamespace(node_id="node-a", node_instance_id="node-a-inst", control_addr="http://10.0.0.2:50061"),
                SimpleNamespace(node_id="node-b", node_instance_id="node-b-inst", control_addr="http://10.0.0.2:50062"),
            ]

    class FakeNodeControlClient:
        def __init__(self, target, **_kwargs):
            self.target = target
            calls.append(("nodeclient", target))

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def set_admin_token(self, **kwargs):
            calls.append(("set_admin_token", self.target, kwargs))
            return {"ok": True, "updated": True}

    monkeypatch.setattr(ctl, "InfoCenterClient", FakeInfoCenterClient)
    monkeypatch.setattr(ctl, "NodeControlClient", FakeNodeControlClient)
    parser = ctl.build_parser()
    args = parser.parse_args(["--runtime-root", str(tmp_path), "admin-token", "--target", "10.0.0.1:50051", "--token", "new"])

    assert ctl._cmd_admin_token(args) == 0
    assert calls[0] == ("infocenter", "10.0.0.1:50051", 30.0)
    assert [item for item in calls if item[0] == "nodeclient"] == [
        ("nodeclient", "http://10.0.0.2:50061"),
        ("nodeclient", "http://10.0.0.2:50062"),
    ]
    assert [item for item in calls if item[0] == "set_admin_token"] == [
        (
            "set_admin_token",
            "http://10.0.0.2:50061",
            {"admin_token": "new", "old_admin_tokens": ["old-local", "prev-1", "prev-2"]},
        ),
        (
            "set_admin_token",
            "http://10.0.0.2:50062",
            {"admin_token": "new", "old_admin_tokens": ["old-local", "prev-1", "prev-2"]},
        ),
    ]
    assert json.loads((tmp_path / "admin_token").read_text(encoding="utf-8")) == {
        "current_token": "new",
        "previous_tokens": ["old-local", "prev-1"],
    }


def test_cmd_admin_token_persists_generated_token_after_partial_success(tmp_path, monkeypatch):
    calls = []
    (tmp_path / "admin_token").write_text("old-local\n", encoding="utf-8")
    monkeypatch.setattr(ctl, "_generate_admin_token", lambda: "generated-token")
    monkeypatch.setattr(ctl, "_ensure_controlplane_host_command_allowed", lambda *_args, **_kwargs: None)

    class FakeInfoCenterClient:
        def __init__(self, *_args, **_kwargs):
            return None

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def list_selected_nodes(self, **_kwargs):
            return [
                SimpleNamespace(node_id="node-a", node_instance_id="node-a-inst", control_addr="http://10.0.0.2:50061"),
                SimpleNamespace(node_id="node-b", node_instance_id="node-b-inst", control_addr="http://10.0.0.3:50061"),
            ]

    class FakeNodeControlClient:
        def __init__(self, target, **_kwargs):
            self.target = target

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def set_admin_token(self, **_kwargs):
            calls.append(self.target)
            if self.target.endswith("10.0.0.3:50061"):
                raise RuntimeError("node unavailable")
            return {"ok": True, "updated": True}

    monkeypatch.setattr(ctl, "InfoCenterClient", FakeInfoCenterClient)
    monkeypatch.setattr(ctl, "NodeControlClient", FakeNodeControlClient)
    parser = ctl.build_parser()
    args = parser.parse_args(["--runtime-root", str(tmp_path), "admin-token", "--target", "10.0.0.1:50051"])

    assert ctl._cmd_admin_token(args) == 1
    assert calls == ["http://10.0.0.2:50061", "http://10.0.0.3:50061"]
    assert ctl._load_local_admin_token_window(tmp_path) == ("generated-token", ["old-local"])


def test_cmd_admin_token_requires_controlplane_host_by_default(monkeypatch):
    monkeypatch.setattr(ctl, "detect_local_ip", lambda *, remote_hint="": "10.0.0.9")

    with pytest.raises(RuntimeError, match="ControlPlane host"):
        ctl._ensure_controlplane_host_command_allowed("10.0.0.1:50051")

    ctl._ensure_controlplane_host_command_allowed("10.0.0.1:50051", allow_remote=True)


def test_cmd_upgrade_nodes_uses_infocenter_and_node_clients(tmp_path, monkeypatch):
    wheel = tmp_path / "pycloud_parallel-1.0.0-py3-none-any.whl"
    wheel.write_bytes(b"wheel")
    calls = []
    (tmp_path / "admin_token").write_text("admin-token-a\n", encoding="utf-8")

    class FakeInfoCenterClient:
        def __init__(self, target, *, timeout_sec=10.0):
            calls.append(("infocenter", target, timeout_sec))

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def list_selected_nodes(self, **kwargs):
            calls.append(("list_nodes", kwargs))
            return [
                SimpleNamespace(
                    node_id="node-a",
                    node_instance_id="node-a-inst",
                    control_addr="http://10.0.0.2:50061",
                )
            ]

    class FakeNodeControlClient:
        def __init__(self, target, *, timeout_sec=10.0, api_token=""):
            calls.append(("nodeclient", target, timeout_sec, api_token))

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def upgrade_from_wheel_bytes(self, **kwargs):
            calls.append(("upgrade", kwargs))
            return {"ok": True, "returncode": 0, "restart_scheduled": True}

    monkeypatch.setattr(ctl, "InfoCenterClient", FakeInfoCenterClient)
    monkeypatch.setattr(ctl, "NodeControlClient", FakeNodeControlClient)
    parser = ctl.build_parser()
    args = parser.parse_args(["--runtime-root", str(tmp_path), "upgrade-nodes", "--target", "10.0.0.1:50051", "--wheel", str(wheel), "--restart"])

    assert ctl._cmd_upgrade_nodes(args) == 0
    assert calls[0] == ("infocenter", "10.0.0.1:50051", 300.0)
    assert calls[1][0] == "list_nodes"
    assert calls[2] == ("nodeclient", "http://10.0.0.2:50061", 300.0, "admin-token-a")
    assert calls[3][0] == "upgrade"
    assert calls[3][1]["wheel_name"] == wheel.name
    assert calls[3][1]["wheel_bytes"] == b"wheel"
    assert calls[3][1]["restart"] is True


def test_cmd_install_node_packages_uses_infocenter_and_node_clients(tmp_path, monkeypatch):
    calls = []
    (tmp_path / "admin_token").write_text("admin-token-a\n", encoding="utf-8")

    class FakeInfoCenterClient:
        def __init__(self, target, *, timeout_sec=10.0):
            calls.append(("infocenter", target, timeout_sec))

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def list_selected_nodes(self, **kwargs):
            calls.append(("list_nodes", kwargs))
            return [
                SimpleNamespace(
                    node_id="node-a",
                    node_instance_id="node-a-inst",
                    control_addr="http://10.0.0.2:50061",
                )
            ]

    class FakeNodeControlClient:
        def __init__(self, target, *, timeout_sec=10.0, api_token=""):
            calls.append(("nodeclient", target, timeout_sec, api_token))

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def install_packages(self, **kwargs):
            calls.append(("install_packages", kwargs))
            return {"ok": True, "returncode": 0}

        def restart_node(self, **kwargs):
            calls.append(("restart_node", kwargs))
            return {"ok": True, "restart_scheduled": True}

    monkeypatch.setattr(ctl, "InfoCenterClient", FakeInfoCenterClient)
    monkeypatch.setattr(ctl, "NodeControlClient", FakeNodeControlClient)
    parser = ctl.build_parser()
    args = parser.parse_args([
        "--runtime-root",
        str(tmp_path),
        "install-node-packages",
        "--target",
        "10.0.0.1:50051",
        "--node-ids",
        "node-a",
        "--requirement",
        "setuptools==65.5.0",
        "--pip-arg=--index-url=https://example.invalid/simple",
        "--restart",
    ])

    assert ctl._cmd_install_node_packages(args) == 0
    assert calls[0] == ("infocenter", "10.0.0.1:50051", 300.0)
    assert calls[1][0] == "list_nodes"
    assert calls[1][1]["node_ids"] == ["node-a"]
    assert calls[2] == ("nodeclient", "http://10.0.0.2:50061", 300.0, "admin-token-a")
    assert calls[3] == (
        "install_packages",
        {
            "requirements": ["setuptools==65.5.0"],
            "pip_args": ["--index-url=https://example.invalid/simple"],
            "timeout_sec": 300.0,
        },
    )
    assert calls[4] == ("nodeclient", "http://10.0.0.2:50061", 300.0, "admin-token-a")
    assert calls[5] == ("restart_node", {"delay_sec": 1.0, "api_token": "admin-token-a"})


def test_cmd_install_node_packages_does_not_restart_duplicate_after_install_failure(monkeypatch):
    selected = SimpleNamespace(node_id="node-a", node_instance_id="node-a-inst", control_addr="http://10.0.0.2:50061")
    skipped = {
        "node_id": "node-b",
        "node_instance_id": "node-b-inst",
        "control_addr": "http://10.0.0.2:50062",
        "host_key": "10.0.0.2",
        "selected_node_instance_id": "node-a-inst",
    }
    monkeypatch.setattr(ctl, "_select_nodecontrol_nodes_for_ctl", lambda *_args: ([selected], [skipped]))

    class FakeNodeControlClient:
        def __init__(self, *_args, **_kwargs):
            return None

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def install_packages(self, **_kwargs):
            return {"ok": False, "returncode": 1, "error": "install failed"}

        def restart_node(self, **_kwargs):
            raise AssertionError("duplicate node must not restart after install failure")

    monkeypatch.setattr(ctl, "NodeControlClient", FakeNodeControlClient)
    parser = ctl.build_parser()
    args = parser.parse_args([
        "install-node-packages",
        "--target",
        "10.0.0.1:50051",
        "--requirement",
        "demo-package",
        "--restart",
    ])

    assert ctl._cmd_install_node_packages(args) == 1


def test_cmd_upgrade_nodes_explicit_admin_token_overrides_local(tmp_path, monkeypatch):
    wheel = tmp_path / "pycloud_parallel-1.0.0-py3-none-any.whl"
    wheel.write_bytes(b"wheel")
    calls = []
    (tmp_path / "admin_token").write_text("local-admin-token\n", encoding="utf-8")

    class FakeInfoCenterClient:
        def __init__(self, *_args, **_kwargs):
            return None

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def list_selected_nodes(self, **_kwargs):
            return [SimpleNamespace(node_id="node-a", node_instance_id="node-a-inst", control_addr="http://10.0.0.2:50061")]

    class FakeNodeControlClient:
        def __init__(self, target, *, timeout_sec=10.0, api_token=""):
            calls.append(("nodeclient", target, api_token))

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def upgrade_from_wheel_bytes(self, **_kwargs):
            return {"ok": True, "returncode": 0, "restart_scheduled": False}

    monkeypatch.setattr(ctl, "InfoCenterClient", FakeInfoCenterClient)
    monkeypatch.setattr(ctl, "NodeControlClient", FakeNodeControlClient)
    parser = ctl.build_parser()
    args = parser.parse_args([
        "--runtime-root",
        str(tmp_path),
        "upgrade-nodes",
        "--target",
        "10.0.0.1:50051",
        "--wheel",
        str(wheel),
        "--api-token",
        "explicit-admin-token",
    ])

    assert ctl._cmd_upgrade_nodes(args) == 0
    assert calls == [("nodeclient", "http://10.0.0.2:50061", "explicit-admin-token")]


def test_cmd_upgrade_nodes_uses_empty_token_when_no_local_admin_token(tmp_path, monkeypatch):
    wheel = tmp_path / "pycloud_parallel-1.0.0-py3-none-any.whl"
    wheel.write_bytes(b"wheel")
    calls = []
    monkeypatch.setenv("PYCLOUD_API_TOKEN", "owner-token-should-not-be-used")

    class FakeInfoCenterClient:
        def __init__(self, *_args, **_kwargs):
            return None

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def list_selected_nodes(self, **_kwargs):
            return [SimpleNamespace(node_id="node-a", node_instance_id="node-a-inst", control_addr="http://10.0.0.2:50061")]

    class FakeNodeControlClient:
        def __init__(self, target, *, timeout_sec=10.0, api_token=""):
            calls.append(("nodeclient", target, api_token))

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def upgrade_from_wheel_bytes(self, **_kwargs):
            return {"ok": True, "returncode": 0, "restart_scheduled": False}

    monkeypatch.setattr(ctl, "InfoCenterClient", FakeInfoCenterClient)
    monkeypatch.setattr(ctl, "NodeControlClient", FakeNodeControlClient)
    parser = ctl.build_parser()
    args = parser.parse_args(["--runtime-root", str(tmp_path), "upgrade-nodes", "--target", "10.0.0.1:50051", "--wheel", str(wheel)])

    assert ctl._cmd_upgrade_nodes(args) == 0
    assert calls == [("nodeclient", "http://10.0.0.2:50061", "")]


def test_cmd_upgrade_nodes_dedupes_same_host_by_default(tmp_path, monkeypatch):
    wheel = tmp_path / "pycloud_parallel-1.0.0-py3-none-any.whl"
    wheel.write_bytes(b"wheel")
    calls = []

    class FakeInfoCenterClient:
        def __init__(self, *_args, **_kwargs):
            return None

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def list_selected_nodes(self, **_kwargs):
            return [
                SimpleNamespace(node_id="node-a", node_instance_id="node-a-inst", control_addr="http://10.0.0.2:50061"),
                SimpleNamespace(node_id="node-b", node_instance_id="node-b-inst", control_addr="http://10.0.0.2:50062"),
                SimpleNamespace(node_id="node-c", node_instance_id="node-c-inst", control_addr="http://10.0.0.3:50061"),
            ]

    class FakeNodeControlClient:
        def __init__(self, target, **_kwargs):
            calls.append(("nodeclient", target))

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def upgrade_from_wheel_bytes(self, **_kwargs):
            calls.append(("upgrade", None))
            return {"ok": True, "returncode": 0, "restart_scheduled": False}

    monkeypatch.setattr(ctl, "InfoCenterClient", FakeInfoCenterClient)
    monkeypatch.setattr(ctl, "NodeControlClient", FakeNodeControlClient)
    parser = ctl.build_parser()
    args = parser.parse_args(["upgrade-nodes", "--target", "10.0.0.1:50051", "--wheel", str(wheel)])

    assert ctl._cmd_upgrade_nodes(args) == 0
    assert [item for item in calls if item[0] == "nodeclient"] == [
        ("nodeclient", "http://10.0.0.2:50061"),
        ("nodeclient", "http://10.0.0.3:50061"),
    ]


def test_cmd_upgrade_nodes_restarts_same_host_duplicates_without_reinstall(tmp_path, monkeypatch):
    wheel = tmp_path / "pycloud_parallel-1.0.0-py3-none-any.whl"
    wheel.write_bytes(b"wheel")
    calls = []

    class FakeInfoCenterClient:
        def __init__(self, *_args, **_kwargs):
            return None

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def list_selected_nodes(self, **_kwargs):
            return [
                SimpleNamespace(node_id="node-a", node_instance_id="node-a-inst", control_addr="http://10.0.0.2:50061"),
                SimpleNamespace(node_id="node-b", node_instance_id="node-b-inst", control_addr="http://10.0.0.2:50062"),
            ]

    class FakeNodeControlClient:
        def __init__(self, target, **_kwargs):
            self.target = target
            calls.append(("nodeclient", target))

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def upgrade_from_wheel_bytes(self, **_kwargs):
            calls.append(("upgrade", self.target))
            return {"ok": True, "returncode": 0, "restart_scheduled": True}

        def restart_node(self, **_kwargs):
            calls.append(("restart", self.target))
            return {"ok": True, "restart_scheduled": True}

    monkeypatch.setattr(ctl, "InfoCenterClient", FakeInfoCenterClient)
    monkeypatch.setattr(ctl, "NodeControlClient", FakeNodeControlClient)
    parser = ctl.build_parser()
    args = parser.parse_args(["upgrade-nodes", "--target", "10.0.0.1:50051", "--wheel", str(wheel), "--restart"])

    assert ctl._cmd_upgrade_nodes(args) == 0
    assert [item for item in calls if item[0] == "upgrade"] == [("upgrade", "http://10.0.0.2:50061")]
    assert [item for item in calls if item[0] == "restart"] == [("restart", "http://10.0.0.2:50062")]


def test_cmd_upgrade_nodes_does_not_restart_duplicate_after_upgrade_failure(tmp_path, monkeypatch):
    wheel = tmp_path / "pycloud_parallel-1.0.0-py3-none-any.whl"
    wheel.write_bytes(b"wheel")
    selected = SimpleNamespace(node_id="node-a", node_instance_id="node-a-inst", control_addr="http://10.0.0.2:50061")
    skipped = {
        "node_id": "node-b",
        "node_instance_id": "node-b-inst",
        "control_addr": "http://10.0.0.2:50062",
        "host_key": "10.0.0.2",
        "selected_node_instance_id": "node-a-inst",
    }
    monkeypatch.setattr(ctl, "_select_nodecontrol_nodes_for_ctl", lambda *_args: ([selected], [skipped]))

    class FakeNodeControlClient:
        def __init__(self, *_args, **_kwargs):
            return None

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def upgrade_from_wheel_bytes(self, **_kwargs):
            return {"ok": False, "returncode": 1, "restart_scheduled": False, "error": "upgrade failed"}

        def restart_node(self, **_kwargs):
            raise AssertionError("duplicate node must not restart after upgrade failure")

    monkeypatch.setattr(ctl, "NodeControlClient", FakeNodeControlClient)
    parser = ctl.build_parser()
    args = parser.parse_args(["upgrade-nodes", "--target", "10.0.0.1:50051", "--wheel", str(wheel), "--restart"])

    assert ctl._cmd_upgrade_nodes(args) == 1


def test_cmd_upgrade_nodes_can_upgrade_every_node_on_same_host(tmp_path, monkeypatch):
    wheel = tmp_path / "pycloud_parallel-1.0.0-py3-none-any.whl"
    wheel.write_bytes(b"wheel")
    calls = []

    class FakeInfoCenterClient:
        def __init__(self, *_args, **_kwargs):
            return None

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def list_selected_nodes(self, **_kwargs):
            return [
                SimpleNamespace(node_id="node-a", node_instance_id="node-a-inst", control_addr="http://10.0.0.2:50061"),
                SimpleNamespace(node_id="node-b", node_instance_id="node-b-inst", control_addr="http://10.0.0.2:50062"),
            ]

    class FakeNodeControlClient:
        def __init__(self, target, **_kwargs):
            calls.append(("nodeclient", target))

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def upgrade_from_wheel_bytes(self, **_kwargs):
            calls.append(("upgrade", None))
            return {"ok": True, "returncode": 0, "restart_scheduled": False}

    monkeypatch.setattr(ctl, "InfoCenterClient", FakeInfoCenterClient)
    monkeypatch.setattr(ctl, "NodeControlClient", FakeNodeControlClient)
    parser = ctl.build_parser()
    args = parser.parse_args(["upgrade-nodes", "--target", "10.0.0.1:50051", "--wheel", str(wheel), "--no-dedupe-host"])

    assert ctl._cmd_upgrade_nodes(args) == 0
    assert [item for item in calls if item[0] == "nodeclient"] == [
        ("nodeclient", "http://10.0.0.2:50061"),
        ("nodeclient", "http://10.0.0.2:50062"),
    ]


def test_upgrade_node_host_key_ignores_port():
    assert ctl._upgrade_node_host_key("http://10.0.0.2:50061") == "10.0.0.2"
    assert ctl._upgrade_node_host_key("10.0.0.2:50062") == "10.0.0.2"


def test_ctl_parser_accepts_target_alias_for_core_and_dev_start_commands():
    parser = ctl.build_parser()
    args = parser.parse_args(["start", "--target", "127.0.0.1:51051"])
    assert args.command == "start"
    assert args.target == "127.0.0.1:51051"
    args = parser.parse_args(["dev-start", "--infocenter-addr", "127.0.0.1:51051", "--nodes", "0"])
    assert args.command == "dev-start"
    assert args.target == "127.0.0.1:51051"
    args = parser.parse_args(["restart", "--target", "127.0.0.1:51051"])
    assert args.command == "restart"
    assert args.target == "127.0.0.1:51051"
    args = parser.parse_args(["dev-restart", "--infocenter-addr", "127.0.0.1:51051", "--nodes", "0"])
    assert args.command == "dev-restart"
    assert args.target == "127.0.0.1:51051"


def test_ctl_parser_accepts_local_flag_after_start_command():
    parser = ctl.build_parser()
    args = parser.parse_args(["start", "--local"])
    assert args.command == "start"
    assert args.local is True


def test_ctl_parser_accepts_loopback_alias_after_start_command():
    parser = ctl.build_parser()
    args = parser.parse_args(["start", "--loopback"])
    assert args.command == "start"
    assert args.local is True


def test_ctl_parser_accepts_local_flag_before_restart_command():
    parser = ctl.build_parser()
    args = parser.parse_args(["--local", "restart"])
    assert args.command == "restart"
    assert args.local is True


def test_ctl_parser_accepts_restart_scan_ports():
    parser = ctl.build_parser()
    args = parser.parse_args(["restart", "--scan-ports", "--ports", "50051,50061"])
    assert args.command == "restart"
    assert args.scan_ports is True
    assert args.ports == "50051,50061"

    args = parser.parse_args(["dev-restart", "--scan-ports", "--ports", "50051,50061"])
    assert args.command == "dev-restart"
    assert args.scan_ports is True
    assert args.ports == "50051,50061"


def test_terminate_pid_on_windows_kills_process_tree(monkeypatch):
    calls: list[list[str]] = []
    monkeypatch.setattr(ctl.os, "name", "nt", raising=False)
    monkeypatch.setattr(ctl, "_is_pid_running", lambda pid: True)
    monkeypatch.setattr(
        ctl.subprocess,
        "run",
        lambda cmd, check=False, capture_output=True, **_kwargs: calls.append(list(cmd)) or SimpleNamespace(stdout=""),
    )

    ctl._terminate_pid(123, force=False)
    ctl._terminate_pid(456, force=True)

    assert calls == [
        ["taskkill", "/PID", "123", "/T"],
        ["taskkill", "/F", "/PID", "456", "/T"],
    ]


def test_stop_named_process_on_windows_force_kills_descendant_snapshot(tmp_path, monkeypatch):
    calls: list[list[str]] = []
    pid_file = tmp_path / "node-1.pid"
    pid_file.write_text("123\n", encoding="utf-8")

    monkeypatch.setattr(ctl.os, "name", "nt", raising=False)
    monkeypatch.setattr(ctl, "_pid_file", lambda _root, name: tmp_path / f"{name}.pid")
    monkeypatch.setattr(ctl, "_windows_descendant_pids", lambda pid: [456, 789] if pid == 123 else [])
    running_checks: dict[int, int] = {}

    def fake_is_pid_running(pid):
        running_checks[pid] = running_checks.get(pid, 0) + 1
        if pid == 123:
            return running_checks[pid] == 1
        return pid in {456, 789}

    monkeypatch.setattr(ctl, "_is_pid_running", fake_is_pid_running)
    monkeypatch.setattr(ctl.time, "sleep", lambda *_args: None)
    monkeypatch.setattr(ctl, "_log", lambda *_args: None)
    monkeypatch.setattr(
        ctl.subprocess,
        "run",
        lambda cmd, check=False, capture_output=True, **_kwargs: calls.append(list(cmd)) or SimpleNamespace(stdout=""),
    )

    ctl._stop_named_process(tmp_path, "node-1")

    assert ["taskkill", "/PID", "123", "/T"] in calls
    assert ["taskkill", "/F", "/PID", "789", "/T"] in calls
    assert ["taskkill", "/F", "/PID", "456", "/T"] in calls
    assert not pid_file.exists()


def test_ctl_parser_accepts_env_overrides_for_start_commands():
    parser = ctl.build_parser()
    args = parser.parse_args(
        [
            "start-controlplane",
            "--env",
            "PYCLOUD_INLINE_PAYLOAD_THRESHOLD_BYTES=1048576",
            "--env",
            "PYCLOUD_CONTROL_HTTP_MAX_SEND_BYTES=16777216",
        ]
    )
    assert args.command == "start-controlplane"
    assert args.env == [
        "PYCLOUD_INLINE_PAYLOAD_THRESHOLD_BYTES=1048576",
        "PYCLOUD_CONTROL_HTTP_MAX_SEND_BYTES=16777216",
    ]


def test_ctl_parser_accepts_debug_flag():
    parser = ctl.build_parser()

    args = parser.parse_args(["start", "--debug"])
    assert args.command == "start"
    assert args.debug is True


def test_ctl_parser_rejects_debug_typo_alias():
    parser = ctl.build_parser()
    with pytest.raises(SystemExit):
        parser.parse_args(["start-node", "--dubug"])


def test_ctl_parser_accepts_stop_node_command():
    parser = ctl.build_parser()
    args = parser.parse_args(["stop-node", "node-1"])
    assert args.command == "stop-node"
    assert args.node_name == "node-1"


def test_ctl_parser_accepts_start_node_command():
    parser = ctl.build_parser()
    args = parser.parse_args(["start-node", "--node-id", "node-a", "--bind", "0.0.0.0:51061"])
    assert args.command == "start-node"
    assert args.node_id == "node-a"
    assert args.bind == "0.0.0.0:51061"


def test_ctl_parser_accepts_optional_api_token_for_resource_creation():
    parser = ctl.build_parser()
    args = parser.parse_args(["start-node", "--target", "127.0.0.1:50051", "--api-token", "owner-secret"])
    assert args.command == "start-node"
    assert args.api_token == "owner-secret"

    args = parser.parse_args(["start-job-orchestrator", "--target", "127.0.0.1:50051", "--api-token", "owner-secret"])
    assert args.command == "start-job-orchestrator"
    assert args.api_token == "owner-secret"


def test_ctl_start_node_help_mentions_canonical_bind_options():
    parser = ctl.build_parser()
    help_text = parser.format_help()
    start_node = parser._subparsers._group_actions[0].choices["start-node"]
    start_node_help = start_node.format_help()
    assert "--bind" in start_node_help
    assert "--service-http-bind" in start_node_help
    assert "--advertise-addr" in start_node_help
    assert "start-node" in help_text


def test_ctl_parser_accepts_start_gateway_command():
    parser = ctl.build_parser()
    args = parser.parse_args(["start-gateway", "--bind", "0.0.0.0:50052", "--target", "127.0.0.1:50051"])
    assert args.command == "start-gateway"
    assert args.bind == "0.0.0.0:50052"
    assert args.target == "127.0.0.1:50051"


def test_ctl_parser_accepts_start_job_orchestrator_command():
    parser = ctl.build_parser()
    args = parser.parse_args(["start-job-orchestrator", "--bind", "0.0.0.0:50053", "--target", "127.0.0.1:50051", "--force"])
    assert args.command == "start-job-orchestrator"
    assert args.bind == "0.0.0.0:50053"
    assert args.target == "127.0.0.1:50051"
    assert args.force is True


def test_ctl_parser_accepts_target_for_start_commands():
    parser = ctl.build_parser()
    args = parser.parse_args(["start-gateway", "--target", "local"])
    assert args.command == "start-gateway"
    assert args.target == "local"
    args = parser.parse_args(["start-job-orchestrator", "--target", "local"])
    assert args.command == "start-job-orchestrator"
    assert args.target == "local"
    args = parser.parse_args(["start-node", "--target", "local"])
    assert args.command == "start-node"
    assert args.target == "local"


def test_ctl_parser_accepts_target_alias_for_start_commands():
    parser = ctl.build_parser()
    args = parser.parse_args(["start-gateway", "--infocenter-addr", "127.0.0.1:50051"])
    assert args.command == "start-gateway"
    assert args.target == "127.0.0.1:50051"
    args = parser.parse_args(["start-job-orchestrator", "--infocenter-addr", "127.0.0.1:50051"])
    assert args.command == "start-job-orchestrator"
    assert args.target == "127.0.0.1:50051"
    args = parser.parse_args(["start-node", "--infocenter-addr", "127.0.0.1:50051"])
    assert args.command == "start-node"
    assert args.target == "127.0.0.1:50051"





def test_server_role_prefixes_normalize_to_canonical_names():
    assert controlplane_server._normalize_role("info") == "infocenter"
    assert controlplane_server._normalize_role("gateway") == "gateway"
    assert controlplane_server._normalize_role("job-runner") == "joborchestrator"
    assert controlplane_server._normalize_role("node-local") == "nodecontrol"
    assert controlplane_server._normalize_role("controlplane") == "controlplane"


def test_ctl_role_from_command_normalizes_prefixes():
    assert ctl._role_from_command("python -m pycloud_parallel.controlplane.server --role info") == "infocenter"
    assert ctl._role_from_command("python -m pycloud_parallel.controlplane.server --role gate-http") == "gateway"
    assert ctl._role_from_command("python -m pycloud_parallel.controlplane.server --role job-main") == "joborchestrator"
    assert ctl._role_from_command("python -m pycloud_parallel.controlplane.server --role node-blue") == "nodecontrol"


def test_ctl_parser_accepts_status_target_option():
    parser = ctl.build_parser()
    args = parser.parse_args(["status", "--target", "127.0.0.1:50071"])
    assert args.command == "status"
    assert args.target == "127.0.0.1:50071"


def test_ctl_parser_accepts_doctor_command():
    parser = ctl.build_parser()
    args = parser.parse_args(["doctor", "--ports", "50051,50061"])
    assert args.command == "doctor"
    assert args.ports == "50051,50061"


def test_ctl_parser_accepts_cache_list_command():
    parser = ctl.build_parser()
    args = parser.parse_args(["cache-list", "--match", "demo"])
    assert args.command == "cache-list"
    assert args.match == "demo"


def test_ctl_parser_accepts_gc_command():
    parser = ctl.build_parser()
    args = parser.parse_args(["gc", "--dry-run"])
    assert args.command == "gc"
    assert args.dry_run is True


def test_ctl_parser_accepts_gc_force_flag():
    parser = ctl.build_parser()
    args = parser.parse_args(["gc", "--force"])
    assert args.command == "gc"
    assert args.force is True


def test_assert_bind_available_rejects_in_use_port():
    import socket

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    try:
        with pytest.raises(RuntimeError, match="already in use|unavailable"):
            ctl._assert_bind_available(f"127.0.0.1:{port}")
    finally:
        sock.close()


def test_wait_ready_with_pid_fails_when_process_exits(monkeypatch):
    monkeypatch.setattr(ctl, "_is_pid_running", lambda _pid: False)
    assert ctl._wait_ready_with_pid(12345, 0.2, lambda: False) is False


def test_wait_service_registered_accepts_running_service_in_node_report(monkeypatch):
    class _Response:
        def __init__(self, payload: dict[str, object]) -> None:
            self._payload = payload

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return None

        def read(self) -> bytes:
            return json.dumps(self._payload).encode("utf-8")

    def _fake_urlopen(url, timeout=0.0):  # noqa: ARG001
        text = str(url)
        if "/services/routes" in text:
            return _Response({"routes": []})
        if "/nodes" in text:
            return _Response(
                {
                    "nodes": [
                        {
                            "healthy": True,
                            "services": [
                                {
                                    "service_name": "job-orchestrator",
                                    "status": 2,
                                    "resource_health": "running",
                                    "alive_workers": 1,
                                    "http_base_url": "http://127.0.0.1:50053/svc/svc-1",
                                }
                            ],
                        }
                    ]
                }
            )
        raise AssertionError(text)

    monkeypatch.setattr(ctl, "urlopen", _fake_urlopen)

    assert ctl._wait_service_registered("127.0.0.1:50051", "job-orchestrator", 0.1) is True


def test_wait_service_registered_rejects_stopped_service_in_node_report(monkeypatch):
    class _Response:
        def __init__(self, payload: dict[str, object]) -> None:
            self._payload = payload

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return None

        def read(self) -> bytes:
            return json.dumps(self._payload).encode("utf-8")

    def _fake_urlopen(url, timeout=0.0):  # noqa: ARG001
        text = str(url)
        if "/services/routes" in text:
            return _Response({"routes": []})
        if "/nodes" in text:
            return _Response(
                {
                    "nodes": [
                        {
                            "healthy": True,
                            "services": [
                                {
                                    "service_name": "job-orchestrator",
                                    "status": 4,
                                    "resource_health": "stopped",
                                    "alive_workers": 0,
                                    "http_base_url": "http://127.0.0.1:50053/svc/svc-1",
                                }
                            ],
                        }
                    ]
                }
            )
        raise AssertionError(text)

    monkeypatch.setattr(ctl, "urlopen", _fake_urlopen)
    monkeypatch.setattr(ctl.time, "sleep", lambda *_args: None)

    assert ctl._wait_service_registered("127.0.0.1:50051", "job-orchestrator", 0.1) is False


def test_cmd_dev_start_uses_env_override_for_node_worker_capacity(tmp_path, monkeypatch):
    parser = ctl.build_parser()
    args = parser.parse_args(
        [
            "--runtime-root",
            str(tmp_path),
            "dev-start",
            "--env",
            "PYCLOUD_NODE_WORKER_CAPACITY=10",
        ]
    )
    started_nodes: list[dict[str, object]] = []

    monkeypatch.setattr(ctl, "detect_local_ip", lambda *, remote_hint="": "10.0.0.9")
    monkeypatch.setattr(ctl, "resolve_public_host", _mock_public_host)
    monkeypatch.setattr(ctl, "_ensure_runtime_dirs", lambda _root: None)
    monkeypatch.setattr(ctl, "_stop_all_managed_processes", lambda _root: None)
    monkeypatch.setattr(ctl.time, "sleep", lambda *_args: None)
    monkeypatch.setattr(ctl, "_start_controlplane", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(ctl, "_start_job_orchestrator", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(
        ctl,
        "_start_node",
        lambda root, name, port, http_port, infocenter_target, worker_capacity, **kwargs: started_nodes.append(
            {
                "root": root,
                "name": name,
                "port": port,
                "http_port": http_port,
                "infocenter_target": infocenter_target,
                "worker_capacity": worker_capacity,
                **kwargs,
            }
        ),
    )

    assert ctl._cmd_dev_start(args) == 0
    assert [item["worker_capacity"] for item in started_nodes] == [10, 10]


def test_cmd_dev_start_propagates_host_overrides(tmp_path, monkeypatch):
    parser = ctl.build_parser()
    args = parser.parse_args(
        [
            "--runtime-root",
            str(tmp_path),
            "--controlplane-host",
            "127.0.0.1",
            "--controlplane-port",
            "51051",
            "dev-start",
            "--node-host",
            "0.0.0.0",
            "--node-control-port",
            "51061",
            "--node-service-http-host",
            "0.0.0.0",
            "--node-service-http-port",
            "18181",
            "--nodes",
            "2",
        ]
    )
    controlplane_calls: list[dict[str, object]] = []
    job_orchestrator_calls: list[dict[str, object]] = []
    started_nodes: list[dict[str, object]] = []

    monkeypatch.setattr(ctl, "detect_local_ip", lambda *, remote_hint="": "10.0.0.9")
    monkeypatch.setattr(ctl, "resolve_public_host", _mock_public_host)
    monkeypatch.setattr(ctl, "_ensure_runtime_dirs", lambda _root: None)
    monkeypatch.setattr(ctl, "_stop_all_managed_processes", lambda _root: None)
    monkeypatch.setattr(ctl.time, "sleep", lambda *_args: None)
    monkeypatch.setattr(
        ctl,
        "_start_controlplane",
        lambda root, port, **kwargs: controlplane_calls.append({"root": root, "port": port, **kwargs}),
    )
    monkeypatch.setattr(
        ctl,
        "_start_job_orchestrator",
        lambda root, **kwargs: job_orchestrator_calls.append({"root": root, **kwargs}),
    )
    monkeypatch.setattr(
        ctl,
        "_start_node",
        lambda root, name, port, http_port, infocenter_target, worker_capacity, **kwargs: started_nodes.append(
            {
                "root": root,
                "name": name,
                "port": port,
                "http_port": http_port,
                "infocenter_target": infocenter_target,
                "worker_capacity": worker_capacity,
                **kwargs,
            }
        ),
    )

    assert ctl._cmd_dev_start(args) == 0
    assert controlplane_calls == [
        {
            "root": tmp_path.resolve(),
            "port": 51051,
            "bind_host": "127.0.0.1",
            "remote_hint": "127.0.0.1:51051",
            "extra_env": {},
        }
    ]
    assert job_orchestrator_calls == [
        {
            "root": tmp_path.resolve(),
            "bind": "0.0.0.0:50053",
            "infocenter_addr": "127.0.0.1:51051",
            "extra_env": {},
            "api_token": "",
        }
    ]
    assert started_nodes[0]["bind_host"] == "0.0.0.0"
    assert started_nodes[0]["service_http_host"] == "0.0.0.0"
    assert started_nodes[0]["advertise_host"] == "10.0.0.9"
    assert started_nodes[0]["infocenter_target"] == "127.0.0.1:51051"
    assert started_nodes[1]["name"] == "node-2"
    assert started_nodes[1]["port"] == 51062
    assert started_nodes[1]["http_port"] == 18182


def test_cmd_dev_start_defaults_bind_hosts_to_wildcard_but_advertises_reachable_host(tmp_path, monkeypatch):
    parser = ctl.build_parser()
    args = parser.parse_args(["--runtime-root", str(tmp_path), "dev-start", "--nodes", "1"])
    controlplane_calls: list[dict[str, object]] = []
    job_orchestrator_calls: list[dict[str, object]] = []
    started_nodes: list[dict[str, object]] = []

    monkeypatch.setattr(ctl, "detect_local_ip", lambda *, remote_hint="": "10.0.0.9")
    monkeypatch.setattr(ctl, "resolve_public_host", _mock_public_host)
    monkeypatch.setattr(ctl, "_ensure_runtime_dirs", lambda _root: None)
    monkeypatch.setattr(ctl, "_stop_all_managed_processes", lambda _root: None)
    monkeypatch.setattr(ctl.time, "sleep", lambda *_args: None)
    monkeypatch.setattr(
        ctl,
        "_start_controlplane",
        lambda root, port, **kwargs: controlplane_calls.append({"root": root, "port": port, **kwargs}),
    )
    monkeypatch.setattr(
        ctl,
        "_start_job_orchestrator",
        lambda root, **kwargs: job_orchestrator_calls.append({"root": root, **kwargs}),
    )
    monkeypatch.setattr(
        ctl,
        "_start_node",
        lambda root, name, port, http_port, infocenter_target, worker_capacity, **kwargs: started_nodes.append(
            {
                "root": root,
                "name": name,
                "port": port,
                "http_port": http_port,
                "infocenter_target": infocenter_target,
                "worker_capacity": worker_capacity,
                **kwargs,
            }
        ),
    )

    assert ctl._cmd_dev_start(args) == 0
    assert controlplane_calls[0]["bind_host"] == "0.0.0.0"
    assert controlplane_calls[0]["remote_hint"] == "10.0.0.9:50051"
    assert job_orchestrator_calls[0]["bind"] == "0.0.0.0:50053"
    assert job_orchestrator_calls[0]["infocenter_addr"] == "10.0.0.9:50051"
    assert started_nodes[0]["bind_host"] == "0.0.0.0"
    assert started_nodes[0]["service_http_host"] == "0.0.0.0"
    assert started_nodes[0]["advertise_host"] == "10.0.0.9"


def test_cmd_dev_start_uses_explicit_target_for_controlplane_and_registered_components(tmp_path, monkeypatch):
    parser = ctl.build_parser()
    args = parser.parse_args(
        [
            "--runtime-root",
            str(tmp_path),
            "dev-start",
            "--target",
            "10.8.0.5:50051",
            "--nodes",
            "1",
        ]
    )
    controlplane_calls: list[dict[str, object]] = []
    job_orchestrator_calls: list[dict[str, object]] = []
    started_nodes: list[dict[str, object]] = []

    monkeypatch.setattr(ctl, "detect_local_ip", lambda *, remote_hint="": "10.0.0.9")
    monkeypatch.setattr(ctl, "resolve_public_host", _mock_public_host)
    monkeypatch.setattr(ctl, "_ensure_runtime_dirs", lambda _root: None)
    monkeypatch.setattr(ctl, "_stop_all_managed_processes", lambda _root: None)
    monkeypatch.setattr(ctl.time, "sleep", lambda *_args: None)
    monkeypatch.setattr(
        ctl,
        "_start_controlplane",
        lambda root, port, **kwargs: controlplane_calls.append({"root": root, "port": port, **kwargs}),
    )
    monkeypatch.setattr(
        ctl,
        "_start_job_orchestrator",
        lambda root, **kwargs: job_orchestrator_calls.append({"root": root, **kwargs}),
    )
    monkeypatch.setattr(
        ctl,
        "_start_node",
        lambda root, name, port, http_port, infocenter_target, worker_capacity, **kwargs: started_nodes.append(
            {
                "root": root,
                "name": name,
                "port": port,
                "http_port": http_port,
                "infocenter_target": infocenter_target,
                "worker_capacity": worker_capacity,
                **kwargs,
            }
        ),
    )

    assert ctl._cmd_dev_start(args) == 0
    assert controlplane_calls[0]["bind_host"] == "10.8.0.5"
    assert controlplane_calls[0]["port"] == 50051
    assert controlplane_calls[0]["remote_hint"] == "10.8.0.5:50051"
    assert job_orchestrator_calls[0]["infocenter_addr"] == "10.8.0.5:50051"
    assert started_nodes[0]["infocenter_target"] == "10.8.0.5:50051"


def test_cmd_start_uses_loopback_defaults_when_local_enabled(tmp_path, monkeypatch):
    parser = ctl.build_parser()
    args = parser.parse_args(
        [
            "--runtime-root",
            str(tmp_path),
            "start",
            "--local",
        ]
    )
    controlplane_calls: list[dict[str, object]] = []
    job_orchestrator_calls: list[dict[str, object]] = []

    monkeypatch.setattr(ctl, "detect_local_ip", lambda *, remote_hint="": "10.0.0.9")
    monkeypatch.setattr(ctl, "resolve_public_host", _mock_public_host)
    monkeypatch.setattr(ctl, "_ensure_runtime_dirs", lambda _root: None)
    monkeypatch.setattr(ctl, "_stop_core_processes", lambda _root: None)
    monkeypatch.setattr(ctl.time, "sleep", lambda *_args: None)
    monkeypatch.setattr(
        ctl,
        "_start_controlplane",
        lambda root, port, **kwargs: controlplane_calls.append({"root": root, "port": port, **kwargs}),
    )
    monkeypatch.setattr(
        ctl,
        "_start_job_orchestrator",
        lambda root, **kwargs: job_orchestrator_calls.append({"root": root, **kwargs}),
    )
    monkeypatch.setattr(ctl, "_start_node", lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("start must not launch nodes")))

    assert ctl._cmd_start(args) == 0
    assert controlplane_calls[0]["bind_host"] == "127.0.0.1"
    assert controlplane_calls[0]["remote_hint"] == "127.0.0.1:50051"
    assert job_orchestrator_calls == [
        {
            "root": tmp_path.resolve(),
            "bind": "127.0.0.1:50053",
            "infocenter_addr": "127.0.0.1:50051",
            "extra_env": {},
            "api_token": "",
        }
    ]
    assert controlplane_calls[0]["bind_host"] == "127.0.0.1"


def test_cmd_start_uses_explicit_target_for_controlplane_and_job_orchestrator(tmp_path, monkeypatch):
    parser = ctl.build_parser()
    args = parser.parse_args(
        [
            "--runtime-root",
            str(tmp_path),
            "start",
            "--infocenter-addr",
            "http://10.8.0.5:50051",
        ]
    )
    controlplane_calls: list[dict[str, object]] = []
    job_orchestrator_calls: list[dict[str, object]] = []

    monkeypatch.setattr(ctl, "detect_local_ip", lambda *, remote_hint="": "10.0.0.9")
    monkeypatch.setattr(ctl, "resolve_public_host", _mock_public_host)
    monkeypatch.setattr(ctl, "_ensure_runtime_dirs", lambda _root: None)
    monkeypatch.setattr(ctl, "_stop_core_processes", lambda _root: None)
    monkeypatch.setattr(ctl.time, "sleep", lambda *_args: None)
    monkeypatch.setattr(
        ctl,
        "_start_controlplane",
        lambda root, port, **kwargs: controlplane_calls.append({"root": root, "port": port, **kwargs}),
    )
    monkeypatch.setattr(
        ctl,
        "_start_job_orchestrator",
        lambda root, **kwargs: job_orchestrator_calls.append({"root": root, **kwargs}),
    )

    assert ctl._cmd_start(args) == 0
    assert controlplane_calls[0]["bind_host"] == "10.8.0.5"
    assert controlplane_calls[0]["port"] == 50051
    assert controlplane_calls[0]["remote_hint"] == "10.8.0.5:50051"
    assert job_orchestrator_calls[0]["infocenter_addr"] == "10.8.0.5:50051"


def _write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")


def test_gc_objects_keeps_current_globals_refs_and_deletes_stale_others(tmp_path, capsys):
    artifact_dir = tmp_path / "code_cache"
    object_dir = artifact_dir / "objects"
    meta_dir = object_dir / "meta"
    object_dir.mkdir(parents=True, exist_ok=True)
    meta_dir.mkdir(parents=True, exist_ok=True)

    live_digest = "a" * 64
    stale_digest = "b" * 64
    live_id = object_id_from_sha256_hex(live_digest)
    stale_id = object_id_from_sha256_hex(stale_digest)
    live_path = object_dir / f"{live_digest}.bin"
    stale_path = object_dir / f"{stale_digest}.bin"
    live_path.write_bytes(b"live")
    stale_path.write_bytes(b"stale")

    old_time = (datetime.now(timezone.utc) - timedelta(days=8)).isoformat()
    _write_json(
        meta_dir / f"{live_digest}.json",
        {
            "object_id": live_id,
            "format": "bin",
            "size_bytes": 4,
            "created_at": old_time,
            "last_at": old_time,
        },
    )
    _write_json(
        meta_dir / f"{stale_digest}.json",
        {
            "object_id": stale_id,
            "format": "bin",
            "size_bytes": 5,
            "created_at": old_time,
            "last_at": old_time,
        },
    )

    code_sha = "c" * 64
    scopes_dir = artifact_dir / "codes" / code_sha / "subversions" / "subv-1" / "globals"
    scope_dir = _managed_globals_scope_dir(scopes_dir, scope_kind="service", scope_key="svc-1")
    globals_digest = "d" * 64
    value_digest = "e" * 64
    _write_json(scope_dir / "current.json", {"globals_digest": f"sha256:{globals_digest}"})
    _write_json(
        scope_dir / "manifests" / f"{globals_digest}.json",
        {
            "scope_kind": "service",
            "scope_key": "svc-1",
            "allowed_names": ["MODEL"],
            "values": {"MODEL": {"sha256": f"sha256:{value_digest}"}},
        },
    )
    _write_json(
        scope_dir / "values" / f"{value_digest}.json",
        data_ref_to_payload(
            DataRef(
                ref_id=live_id,
                storage_id=live_id,
                logical_type="bytes",
                format="bin",
                size_bytes=0,
                materialize_as="bytes",
                locator_kind="node_local",
                locator_token="",
            )
        ),
    )

    parser = ctl.build_parser()
    dry_args = parser.parse_args([
        "--runtime-root",
        str(tmp_path),
        "gc",
        "--artifact-dir",
        str(artifact_dir),
        "--older-than-hours",
        "168",
        "--dry-run",
    ])
    assert ctl._cmd_gc(dry_args) == 0
    dry_payload = json.loads(capsys.readouterr().out)
    deleted_ids = {row["object_id"] for row in dry_payload["deleted_objects"]}
    kept_ids = {row["object_id"] for row in dry_payload["kept_objects"]}
    assert stale_id in deleted_ids
    assert live_id in kept_ids
    assert stale_path.exists()

    run_args = parser.parse_args([
        "--runtime-root",
        str(tmp_path),
        "gc",
        "--artifact-dir",
        str(artifact_dir),
        "--older-than-hours",
        "168",
    ])
    assert ctl._cmd_gc(run_args) == 0
    assert not stale_path.exists()
    assert live_path.exists()


def test_gc_objects_keeps_active_data_ref_objects(tmp_path, monkeypatch, capsys):
    artifact_dir = tmp_path / "code_cache"
    object_dir = artifact_dir / "objects"
    meta_dir = object_dir / "meta"
    object_dir.mkdir(parents=True, exist_ok=True)
    meta_dir.mkdir(parents=True, exist_ok=True)

    kept_digest = "1" * 64
    stale_digest = "2" * 64
    kept_id = object_id_from_sha256_hex(kept_digest)
    stale_id = object_id_from_sha256_hex(stale_digest)
    kept_path = object_dir / f"{kept_digest}.bin"
    stale_path = object_dir / f"{stale_digest}.bin"
    kept_path.write_bytes(b"keep")
    stale_path.write_bytes(b"stale")

    old_time = (datetime.now(timezone.utc) - timedelta(days=8)).isoformat()
    _write_json(
        meta_dir / f"{kept_digest}.json",
        {
            "object_id": kept_id,
            "format": "bin",
            "size_bytes": 4,
            "created_at": old_time,
            "last_at": old_time,
        },
    )
    _write_json(
        meta_dir / f"{stale_digest}.json",
        {
            "object_id": stale_id,
            "format": "bin",
            "size_bytes": 5,
            "created_at": old_time,
            "last_at": old_time,
        },
    )

    monkeypatch.setattr(
        ctl,
        "_collect_active_data_ref_object_ids",
        lambda target: {kept_id} if target == "http://127.0.0.1:50051" else set(),
    )

    parser = ctl.build_parser()
    args = parser.parse_args([
        "--runtime-root",
        str(tmp_path),
        "gc",
        "--artifact-dir",
        str(artifact_dir),
        "--target",
        "http://127.0.0.1:50051",
        "--older-than-hours",
        "168",
    ])
    assert ctl._cmd_gc(args) == 0
    payload = json.loads(capsys.readouterr().out)

    kept_reasons = {row["object_id"]: row["reason"] for row in payload["kept_objects"]}
    deleted_ids = {row["object_id"] for row in payload["deleted_objects"]}
    assert kept_reasons[kept_id] == "referenced_by_active_data_ref"
    assert stale_id in deleted_ids
    assert kept_path.exists()
    assert not stale_path.exists()


def test_gc_segments_compacts_live_segment_and_deletes_orphan_segment(tmp_path, capsys):
    artifact_dir = tmp_path / "code_cache"
    object_dir = artifact_dir / "objects"
    meta_dir = object_dir / "meta"
    segments_dir = object_dir / "segments"
    meta_dir.mkdir(parents=True, exist_ok=True)
    segments_dir.mkdir(parents=True, exist_ok=True)

    stale_id = object_id_from_sha256_hex("3" * 64)
    orphan_segment = segments_dir / "segment-orphan.bin"
    orphan_segment.write_bytes(b"orphan")
    segment_path = segments_dir / "segment-live.bin"
    stale_blob = b"dead"
    live_blob = b"live-data"
    live_id = object_id_from_sha256_hex(hashlib.sha256(live_blob).hexdigest())
    segment_path.write_bytes(stale_blob + live_blob)
    old_time = (datetime.now(timezone.utc) - timedelta(days=8)).isoformat()
    recent_time = datetime.now(timezone.utc).isoformat()

    _write_json(
        meta_dir / f"{stale_id.replace('sha256:', '')}.json",
        {
            "object_id": stale_id,
            "format": "bin",
            "size_bytes": len(stale_blob),
            "created_at": old_time,
            "last_at": old_time,
            "storage_backend": "segment",
            "segment_relpath": "segments/segment-live.bin",
            "segment_offset": 0,
            "segment_length": len(stale_blob),
        },
    )
    _write_json(
        meta_dir / f"{live_id.replace('sha256:', '')}.json",
        {
            "object_id": live_id,
            "format": "bin",
            "size_bytes": len(live_blob),
            "created_at": old_time,
            "last_at": recent_time,
            "storage_backend": "segment",
            "segment_relpath": "segments/segment-live.bin",
            "segment_offset": len(stale_blob),
            "segment_length": len(live_blob),
        },
    )

    parser = ctl.build_parser()
    args = parser.parse_args([
        "--runtime-root",
        str(tmp_path),
        "gc",
        "--artifact-dir",
        str(artifact_dir),
        "--scope",
        "objects",
        "--older-than-hours",
        "168",
    ])
    assert ctl._cmd_gc(args) == 0
    payload = json.loads(capsys.readouterr().out)

    deleted_ids = {row["object_id"] for row in payload["deleted_objects"]}
    assert stale_id in deleted_ids
    assert orphan_segment.exists() is False
    assert any(row["segment_relpath"] == "segments/segment-orphan.bin" for row in payload["deleted_segments"])
    assert any(row["segment_relpath"] == "segments/segment-live.bin" for row in payload["compacted_segments"])

    meta = json.loads((meta_dir / f"{live_id.replace('sha256:', '')}.json").read_text(encoding="utf-8"))
    assert int(meta["segment_offset"]) == 0
    assert int(meta["segment_length"]) == len(live_blob)
    assert not segment_path.exists()
    assert (object_dir / meta["segment_relpath"]).read_bytes() == live_blob


def test_gc_codes_deletes_stale_code_dirs(tmp_path, capsys):
    artifact_dir = tmp_path / "code_cache"
    code_version = f"sha256:{'f' * 64}"
    code_dir = _code_content_dir(artifact_dir, code_version=code_version)
    variant_dir = _code_variant_dir(artifact_dir, code_version=code_version)
    variant_dir.mkdir(parents=True, exist_ok=True)
    old_time = (datetime.now(timezone.utc) - timedelta(days=8)).isoformat()
    _write_json(
        variant_dir / "meta.json",
        {
            "code_version": code_version,
            "runtime": "py3",
            "entry_module": "demo.gc_cleanup",
            "entry_callable": "run",
            "package_format": "py",
            "artifact_path": str(code_dir / "pkg" / "artifact.py"),
            "created_at": old_time,
            "last_at": old_time,
        },
    )
    (code_dir / "pkg").mkdir(parents=True, exist_ok=True)
    (code_dir / "pkg" / "artifact.py").write_text("def run():\n    return 1\n", encoding="utf-8")
    assert _ensure_code_index_entry(artifact_dir, code_version=code_version) is True
    index_path = _code_index_link_path(
        artifact_dir,
        code_version=code_version,
        entry_module="demo.gc_cleanup",
        entry_callable="run",
    )
    index_meta_path = _code_index_meta_path(
        artifact_dir,
        code_version=code_version,
        entry_module="demo.gc_cleanup",
        entry_callable="run",
    )
    assert index_meta_path.exists()

    parser = ctl.build_parser()
    args = parser.parse_args([
        "--runtime-root",
        str(tmp_path),
        "gc",
        "--artifact-dir",
        str(artifact_dir),
        "--scope",
        "codes",
        "--older-than-hours",
        "168",
    ])
    assert ctl._cmd_gc(args) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["deleted_codes"]
    assert not code_dir.exists()
    assert not index_path.exists()
    assert not index_meta_path.exists()


def test_gc_refuses_destructive_run_when_managed_processes_are_running(tmp_path, monkeypatch, capsys):
    parser = ctl.build_parser()
    args = parser.parse_args([
        "--runtime-root",
        str(tmp_path),
        "gc",
        "--artifact-dir",
        str(tmp_path / "code_cache"),
    ])
    monkeypatch.setattr(ctl, "_running_managed_processes", lambda _root: [("node-1", 1234), ("controlplane", 5678)])

    assert ctl._cmd_gc(args) == 2
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is False
    assert "refused" in payload["error"]
    assert payload["running_processes"] == [
        {"name": "node-1", "pid": 1234},
        {"name": "controlplane", "pid": 5678},
    ]


def test_gc_allows_dry_run_when_managed_processes_are_running(tmp_path, monkeypatch, capsys):
    artifact_dir = tmp_path / "code_cache"
    (artifact_dir / "codes").mkdir(parents=True, exist_ok=True)
    parser = ctl.build_parser()
    args = parser.parse_args([
        "--runtime-root",
        str(tmp_path),
        "gc",
        "--artifact-dir",
        str(artifact_dir),
        "--dry-run",
    ])
    monkeypatch.setattr(ctl, "_running_managed_processes", lambda _root: [("node-1", 1234)])

    assert ctl._cmd_gc(args) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is True
    assert payload["dry_run"] is True


def test_gc_allows_force_when_managed_processes_are_running(tmp_path, monkeypatch, capsys):
    artifact_dir = tmp_path / "code_cache"
    (artifact_dir / "codes").mkdir(parents=True, exist_ok=True)
    parser = ctl.build_parser()
    args = parser.parse_args([
        "--runtime-root",
        str(tmp_path),
        "gc",
        "--artifact-dir",
        str(artifact_dir),
        "--force",
    ])
    monkeypatch.setattr(ctl, "_running_managed_processes", lambda _root: [("node-1", 1234)])

    assert ctl._cmd_gc(args) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is True
    assert payload["dry_run"] is False


def test_cache_list_rebuilds_index_and_returns_readable_paths(tmp_path, capsys):
    artifact_dir = tmp_path / "code_cache"
    code_version = f"sha256:{'1' * 64}.{'2' * 16}"
    code_dir = _code_content_dir(artifact_dir, code_version=code_version)
    variant_dir = _code_variant_dir(artifact_dir, code_version=code_version)
    variant_dir.mkdir(parents=True, exist_ok=True)
    created_at = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
    last_at = datetime.now(timezone.utc).isoformat()
    _write_json(
        variant_dir / "meta.json",
        {
            "code_version": code_version,
            "runtime": "py3",
            "entry_module": "calc_asset_ratio.calc_asset_ratio",
            "entry_callable": "run_sync",
            "package_format": "py",
            "artifact_path": str(code_dir / "pkg" / "artifact.py"),
            "dependency_path": "",
            "size_bytes": 128,
            "created_at": created_at,
            "last_at": last_at,
        },
    )
    (code_dir / "pkg").mkdir(parents=True, exist_ok=True)
    (code_dir / "pkg" / "artifact.py").write_text("def run_sync():\n    return 1\n", encoding="utf-8")

    parser = ctl.build_parser()
    args = parser.parse_args([
        "--runtime-root",
        str(tmp_path),
        "cache-list",
        "--artifact-dir",
        str(artifact_dir),
        "--match",
        "calc_asset_ratio",
        "--json",
    ])
    assert ctl._cmd_cache_list(args) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["count"] == 1
    item = payload["items"][0]
    assert item["entry_module"] == "calc_asset_ratio.calc_asset_ratio"
    assert item["entry_callable"] == "run_sync"
    assert item["code_digest"] == "1" * 64
    assert item["code_key"] == code_dir.name
    assert item["subversion_key"] == variant_dir.name
    assert item["code_dir"] == str(variant_dir)
    assert item["content_dir"] == str(code_dir)
    assert "calc_asset_ratio.calc_asset_ratio__run_sync__" in item["index_path"]
    index_path = Path(item["index_path"])
    assert index_path.exists() or index_path.is_symlink()


def test_cmd_stop_node_only_stops_requested_node(tmp_path, monkeypatch):
    parser = ctl.build_parser()
    args = parser.parse_args(["--runtime-root", str(tmp_path), "stop-node", "node-blue"])
    stopped: list[tuple[Path, str]] = []
    logs: list[tuple[str, str]] = []
    cleaned: list[tuple[str, str]] = []

    monkeypatch.setattr(ctl, "_stop_named_process", lambda root, name: stopped.append((root, name)))
    monkeypatch.setattr(ctl, "_best_effort_mark_node_lost", lambda target, name: cleaned.append((target, name)) or True)
    monkeypatch.setattr(ctl, "_log", lambda label, message: logs.append((label, message)))

    assert ctl._cmd_stop_node(args) == 0
    assert stopped == [(tmp_path.resolve(), "node-blue")]
    assert cleaned == [("127.0.0.1:50051", "node-blue")]
    assert logs == [("OK", "node-blue stopped")]


def test_cmd_stop_stops_only_core_processes(tmp_path, monkeypatch):
    pids_dir = tmp_path / "pids"
    pids_dir.mkdir(parents=True, exist_ok=True)
    for name in ("gateway", "node-blue"):
        (pids_dir / f"{name}.pid").write_text("123\n", encoding="utf-8")
    parser = ctl.build_parser()
    args = parser.parse_args(["--runtime-root", str(tmp_path), "stop"])
    stopped: list[tuple[Path, str]] = []

    monkeypatch.setattr(ctl, "_stop_named_process", lambda root, name: stopped.append((root, name)))
    monkeypatch.setattr(ctl, "_log", lambda *_args: None)

    assert ctl._cmd_stop(args) == 0
    assert [name for _, name in stopped] == ["job-orchestrator", "controlplane"]


def test_cmd_stopall_stops_pid_backed_and_local_ipc_processes(tmp_path, monkeypatch):
    pids_dir = tmp_path / "pids"
    pids_dir.mkdir(parents=True, exist_ok=True)
    for name in ("gateway", "node-blue"):
        (pids_dir / f"{name}.pid").write_text("123\n", encoding="utf-8")
    parser = ctl.build_parser()
    args = parser.parse_args(["--runtime-root", str(tmp_path), "stopall"])
    stopped: list[tuple[Path, str]] = []
    cleaned: list[tuple[str, str]] = []
    machine_scan_calls: list[tuple[Path, str]] = []
    local_calls: list[tuple[float, bool]] = []

    monkeypatch.setattr(ctl, "_stop_named_process", lambda root, name: stopped.append((root, name)))
    monkeypatch.setattr(ctl, "_best_effort_mark_node_lost", lambda target, name: cleaned.append((target, name)) or True)
    monkeypatch.setattr(ctl, "_kill_machine_pycloud_processes", lambda *, root, target: machine_scan_calls.append((root, target)) or [])
    monkeypatch.setattr(ctl, "_stop_local_ipc_services", lambda *, timeout_sec, force: local_calls.append((timeout_sec, force)) or (2, 0))
    monkeypatch.setattr(ctl, "_log", lambda *_args: None)

    assert ctl._cmd_stopall(args) == 0
    assert "node-blue" in [name for _, name in stopped]
    assert "gateway" in [name for _, name in stopped]
    assert cleaned == [("127.0.0.1:50051", "node-blue")]
    assert machine_scan_calls == [(tmp_path.resolve(), "127.0.0.1:50051")]
    assert local_calls == [(3.0, True)]


def test_cmd_dev_stop_scans_machine_processes_and_ports(tmp_path, monkeypatch):
    pids_dir = tmp_path / "pids"
    pids_dir.mkdir(parents=True, exist_ok=True)
    (pids_dir / "node-blue.pid").write_text("123\n", encoding="utf-8")
    parser = ctl.build_parser()
    args = parser.parse_args(["--runtime-root", str(tmp_path), "dev-stop", "--scan-ports", "--ports", "50051,50061"])
    stopped: list[tuple[Path, str]] = []
    cleaned: list[tuple[str, str]] = []
    machine_scan_calls: list[tuple[Path, str]] = []
    port_scan_calls: list[tuple[str, tuple[int, ...]]] = []
    logs: list[tuple[str, str]] = []

    monkeypatch.setattr(ctl, "_stop_named_process", lambda root, name: stopped.append((root, name)))
    monkeypatch.setattr(ctl, "_best_effort_mark_node_lost", lambda target, name: cleaned.append((target, name)) or True)
    monkeypatch.setattr(ctl, "_kill_machine_pycloud_processes", lambda *, root, target: machine_scan_calls.append((root, target)) or [{"pid": 301}])
    monkeypatch.setattr(ctl, "_kill_scanned_port_processes", lambda *, target, ports: port_scan_calls.append((target, tuple(ports))) or [{"pid": 302, "port": 50061}])
    monkeypatch.setattr(ctl, "_log", lambda label, message: logs.append((label, message)))

    assert ctl._cmd_dev_stop(args) == 0
    assert ("127.0.0.1:50051", "node-blue") in cleaned
    assert (tmp_path.resolve(), "node-blue") in stopped
    assert machine_scan_calls == [(tmp_path.resolve(), "127.0.0.1:50051")]
    assert port_scan_calls == [("127.0.0.1:50051", (50051, 50061))]
    assert ("OK", "Stopped 1 additional machine-wide pycloud process(es)") in logs
    assert ("OK", "Stopped 1 additional scanned listener process(es)") in logs


def test_kill_machine_pycloud_processes_stops_discovered_server_processes(tmp_path, monkeypatch):
    target = "127.0.0.1:50051"
    killed: list[tuple[int, bool]] = []
    cleaned: list[tuple[str, str]] = []
    removed: list[Path] = []
    logs: list[tuple[str, str]] = []

    monkeypatch.setattr(
        ctl,
        "_inspect_machine_processes",
        lambda: [
            {
                "pid": 301,
                "command": "python -m pycloud_parallel.controlplane.server --role nodecontrol --node-id node-blue",
                "matches_pycloud": True,
                "matches_stoppable_server": True,
                "role": "nodecontrol",
                "node_name": "node-blue",
            },
            {
                "pid": 302,
                "command": "python -m pycloud_parallel.controlplane.server --role gateway",
                "matches_pycloud": True,
                "matches_stoppable_server": True,
                "role": "gateway",
                "node_name": "",
            },
            {
                "pid": 303,
                "command": "python -m pycloud_parallel.controlplane.server --role job-orchestrator",
                "matches_pycloud": True,
                "matches_stoppable_server": True,
                "role": "joborchestrator",
                "node_name": "",
            },
            {
                "pid": 304,
                "command": "python -m something_else",
                "matches_pycloud": False,
                "matches_stoppable_server": False,
                "role": "",
                "node_name": "",
            },
            {
                "pid": 305,
                "command": "python -m pycloud_parallel.controlplane.server --role weird",
                "matches_pycloud": True,
                "matches_stoppable_server": True,
                "role": "weird",
                "node_name": "",
            },
            {
                "pid": 306,
                "command": "python -m pycloudctl",
                "matches_pycloud": True,
                "matches_stoppable_server": False,
                "role": "",
                "node_name": "",
            },
        ],
    )
    monkeypatch.setattr(ctl, "_terminate_pid", lambda pid, *, force=False: killed.append((pid, force)))
    monkeypatch.setattr(ctl, "_is_pid_running", lambda _pid: False)
    monkeypatch.setattr(ctl, "_best_effort_mark_node_lost", lambda target, name: cleaned.append((target, name)) or True)
    monkeypatch.setattr(ctl, "_remove_pid", lambda path: removed.append(path))
    monkeypatch.setattr(ctl, "_log", lambda label, message: logs.append((label, message)))

    rows = ctl._kill_machine_pycloud_processes(root=tmp_path.resolve(), target=target)

    assert [int(item["pid"]) for item in rows] == [301, 303, 302]
    assert killed == [(301, False), (303, False), (302, False)]
    assert cleaned == [(target, "node-blue")]
    assert removed == [
        tmp_path.resolve() / "pids" / "node-blue.pid",
        tmp_path.resolve() / "pids" / "job-orchestrator.pid",
        tmp_path.resolve() / "pids" / "gateway.pid",
    ]
    assert logs == [
        ("INFO", "Stopping discovered process PID 301 (node-blue)..."),
        ("INFO", "Stopping discovered process PID 303 (job-orchestrator)..."),
        ("INFO", "Stopping discovered process PID 302 (gateway)..."),
    ]


def test_inspect_machine_processes_returns_empty_when_windows_shell_missing(monkeypatch):
    monkeypatch.setattr(ctl.os, "name", "nt", raising=False)
    monkeypatch.setattr(ctl, "_run_windows_shell", lambda _command: None)

    assert ctl._inspect_machine_processes() == []


def test_command_for_pid_on_windows_falls_back_to_tasklist_when_shell_missing(monkeypatch):
    monkeypatch.setattr(ctl.os, "name", "nt", raising=False)
    monkeypatch.setattr(ctl, "_run_windows_shell", lambda _command: None)
    monkeypatch.setattr(
        ctl.subprocess,
        "run",
        lambda cmd, capture_output, text, check, **_kwargs: SimpleNamespace(stdout='"python.exe","4321","Console","1","12,000 K"\n')
        if cmd[:3] == ["tasklist", "/FO", "CSV"]
        else (_ for _ in ()).throw(AssertionError(f"unexpected command: {cmd!r}")),
    )

    assert '"python.exe","4321","Console","1","12,000 K"' in ctl._command_for_pid(4321)


def test_cmd_stop_scan_ports_invokes_listener_cleanup(tmp_path, monkeypatch):
    parser = ctl.build_parser()
    args = parser.parse_args(["--runtime-root", str(tmp_path), "stop", "--scan-ports", "--ports", "50051,50061"])
    scanned: list[tuple[str, tuple[int, ...]]] = []
    logs: list[tuple[str, str]] = []

    monkeypatch.setattr(ctl, "_managed_process_names", lambda _root: [])
    monkeypatch.setattr(ctl, "_stop_core_processes", lambda _root: None)
    monkeypatch.setattr(ctl, "_kill_scanned_port_processes", lambda *, target, ports: scanned.append((target, tuple(ports))) or [{"pid": 11, "port": 50051}])
    monkeypatch.setattr(ctl, "_log", lambda label, message: logs.append((label, message)))

    assert ctl._cmd_stop(args) == 0
    assert scanned == [("127.0.0.1:50051", (50051, 50061))]
    assert logs == [
        ("OK", "Stopped 1 additional scanned listener process(es)"),
        ("OK", "Core services stopped"),
    ]


def test_cmd_doctor_uses_default_ports(tmp_path, monkeypatch, capsys):
    parser = ctl.build_parser()
    args = parser.parse_args(["--runtime-root", str(tmp_path), "doctor"])

    monkeypatch.setattr(ctl, "_managed_process_names", lambda _root: ["controlplane"])
    monkeypatch.setattr(ctl, "_read_pid", lambda _path: 123)
    monkeypatch.setattr(ctl, "_is_pid_running", lambda pid: pid == 123)
    monkeypatch.setattr(
        ctl,
        "_inspect_listening_ports",
        lambda ports: [
            {"port": list(ports)[0], "pid": 123, "command": "python -m pycloud_parallel.controlplane.server --role controlplane", "matches_pycloud": True, "role": "controlplane", "node_name": ""},
            {"port": list(ports)[1], "pid": 0, "command": "", "matches_pycloud": False, "role": "", "node_name": ""},
        ],
    )

    assert ctl._cmd_doctor(args) == 0
    out = capsys.readouterr().out
    assert "PyCloud Doctor" in out
    assert "Runtime Root:" in out
    assert "50051 (controlplane): pid=123 pycloud=yes role=controlplane node=-" in out
    assert "50053 (job-orchestrator): no listener" in out


def test_cmd_start_node_requires_explicit_target(tmp_path, monkeypatch):
    parser = ctl.build_parser()
    args = parser.parse_args([
        "--runtime-root",
        str(tmp_path),
        "start-node",
        "--node-id",
        "node-blue",
        "--bind",
        "0.0.0.0:51061",
        "--service-http-bind",
        "127.0.0.1:18181",
    ])

    monkeypatch.setattr(ctl, "detect_local_ip", lambda *, remote_hint="": "10.0.0.9")
    monkeypatch.setattr(ctl, "resolve_public_host", _mock_public_host)
    monkeypatch.setattr(ctl, "_ensure_runtime_dirs", lambda _root: None)
    monkeypatch.setattr(ctl, "_stop_named_process", lambda *_args: None)

    with pytest.raises(RuntimeError, match="requires an explicit --target"):
        ctl._cmd_start_node(args)


def test_cmd_start_node_uses_explicit_target_and_local_advertise(tmp_path, monkeypatch):
    parser = ctl.build_parser()
    args = parser.parse_args([
        "--runtime-root",
        str(tmp_path),
        "start-node",
        "--node-id",
        "node-blue",
        "--bind",
        "0.0.0.0:51061",
        "--service-http-bind",
        "127.0.0.1:18181",
        "--target",
        "10.0.0.8:51051",
    ])
    started: list[dict[str, object]] = []

    monkeypatch.setattr(ctl, "detect_local_ip", lambda *, remote_hint="": "10.0.0.9")
    monkeypatch.setattr(ctl, "resolve_public_host", _mock_public_host)
    monkeypatch.setattr(ctl, "_ensure_runtime_dirs", lambda _root: None)
    monkeypatch.setattr(ctl, "_stop_named_process", lambda *_args: None)
    monkeypatch.setattr(ctl, "_default_node_worker_capacity", lambda: 6)
    monkeypatch.setattr(
        ctl,
        "_start_standalone_node",
        lambda root, **kwargs: started.append({"root": root, **kwargs}),
    )

    assert ctl._cmd_start_node(args) == 0
    assert started == [
        {
            "root": tmp_path.resolve(),
            "node_id": "node-blue",
                "bind": "0.0.0.0:51061",
            "service_http_bind": "127.0.0.1:18181",
            "infocenter_addr": "10.0.0.8:51051",
            "advertise_addr": "10.0.0.9:51061",
            "worker_capacity": 6,
            "queue_capacity": 4000,
            "max_workers": 64,
            "service_default_workers": 10,
            "service_heartbeat_timeout_sec": 30,
            "node_tags": "compute",
            "node_version": "v1",
            "extra_env": {},
            "api_token": "",
        }
    ]


def test_start_standalone_node_does_not_enable_managed_fence_exit(tmp_path, monkeypatch):
    captured: dict[str, object] = {}

    monkeypatch.setattr(ctl, "_assert_bind_available", lambda _bind: None)
    monkeypatch.setattr(ctl, "_wait_http_ready", lambda *_args, **_kwargs: True)
    monkeypatch.setattr(ctl, "_wait_node_registered", lambda *_args, **_kwargs: True)
    monkeypatch.setattr(ctl, "_write_pid", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(ctl, "_log", lambda *_args, **_kwargs: None)

    def fake_spawn(root, log_path, args, *, extra_env=None, debug=False):
        captured["root"] = root
        captured["log_path"] = log_path
        captured["args"] = list(args)
        captured["extra_env"] = dict(extra_env or {})
        captured["debug"] = debug
        return 12345

    monkeypatch.setattr(ctl, "_spawn_server", fake_spawn)

    ctl._start_standalone_node(
        tmp_path,
        node_id="node-blue",
        bind="127.0.0.1:51061",
        service_http_bind="127.0.0.1:18181",
        infocenter_addr="127.0.0.1:50051",
        advertise_addr="127.0.0.1:51061",
        worker_capacity=2,
        queue_capacity=4000,
        max_workers=64,
        service_default_workers=10,
        service_heartbeat_timeout_sec=30,
        node_tags="compute",
        node_version="v1",
    )

    extra_env = captured["extra_env"]
    assert "PYCLOUD_NODE_EXIT_ON_FENCE" not in extra_env
    assert "PYCLOUD_NODE_RESTART_ON_FENCE" not in extra_env


def test_start_dev_node_does_not_enable_managed_fence_restart(tmp_path, monkeypatch):
    captured: dict[str, object] = {}

    monkeypatch.setattr(ctl, "_assert_bind_available", lambda _bind: None)
    monkeypatch.setattr(ctl, "_wait_node_registered", lambda *_args, **_kwargs: True)
    monkeypatch.setattr(ctl, "_write_pid", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(ctl, "_log", lambda *_args, **_kwargs: None)

    def fake_spawn(root, log_path, args, *, extra_env=None, debug=False):
        captured["root"] = root
        captured["log_path"] = log_path
        captured["args"] = list(args)
        captured["extra_env"] = dict(extra_env or {})
        captured["debug"] = debug
        return 12345

    monkeypatch.setattr(ctl, "_spawn_server", fake_spawn)

    ctl._start_node(
        tmp_path,
        "node-blue",
        51061,
        18181,
        "127.0.0.1:50051",
        2,
        bind_host="127.0.0.1",
        service_http_host="127.0.0.1",
        advertise_host="127.0.0.1",
    )

    extra_env = captured["extra_env"]
    assert "PYCLOUD_NODE_EXIT_ON_FENCE" not in extra_env
    assert "PYCLOUD_NODE_RESTART_ON_FENCE" not in extra_env


def test_cmd_start_node_passes_api_token_to_server(tmp_path, monkeypatch):
    parser = ctl.build_parser()
    args = parser.parse_args([
        "--runtime-root",
        str(tmp_path),
        "start-node",
        "--node-id",
        "node-blue",
        "--target",
        "10.0.0.8:51051",
        "--api-token",
        "owner-secret",
    ])
    started: list[dict[str, object]] = []

    monkeypatch.setattr(ctl, "detect_local_ip", lambda *, remote_hint="": "10.0.0.9")
    monkeypatch.setattr(ctl, "resolve_public_host", _mock_public_host)
    monkeypatch.setattr(ctl, "_ensure_runtime_dirs", lambda _root: None)
    monkeypatch.setattr(ctl, "_stop_named_process", lambda *_args: None)
    monkeypatch.setattr(ctl, "_default_node_worker_capacity", lambda: 6)
    monkeypatch.setattr(
        ctl,
        "_start_standalone_node",
        lambda root, **kwargs: started.append({"root": root, **kwargs}),
    )

    assert ctl._cmd_start_node(args) == 0
    assert started[0]["api_token"] == "owner-secret"


def test_cmd_start_node_uses_env_api_token_when_flag_absent(tmp_path, monkeypatch):
    parser = ctl.build_parser()
    args = parser.parse_args([
        "--runtime-root",
        str(tmp_path),
        "start-node",
        "--node-id",
        "node-blue",
        "--target",
        "10.0.0.8:51051",
        "--env",
        "PYCLOUD_API_TOKEN=env-owner-secret",
    ])
    started: list[dict[str, object]] = []

    monkeypatch.setattr(ctl, "detect_local_ip", lambda *, remote_hint="": "10.0.0.9")
    monkeypatch.setattr(ctl, "resolve_public_host", _mock_public_host)
    monkeypatch.setattr(ctl, "_ensure_runtime_dirs", lambda _root: None)
    monkeypatch.setattr(ctl, "_stop_named_process", lambda *_args: None)
    monkeypatch.setattr(ctl, "_default_node_worker_capacity", lambda: 6)
    monkeypatch.setattr(
        ctl,
        "_start_standalone_node",
        lambda root, **kwargs: started.append({"root": root, **kwargs}),
    )

    assert ctl._cmd_start_node(args) == 0
    assert started[0]["api_token"] == "env-owner-secret"


def test_cmd_start_node_uses_auth_toml_api_token_when_flag_and_env_absent(tmp_path, monkeypatch):
    (tmp_path / "auth.toml").write_text('[owner]\napi_token = "file-owner-secret"\n', encoding="utf-8")
    parser = ctl.build_parser()
    args = parser.parse_args([
        "--runtime-root",
        str(tmp_path),
        "start-node",
        "--node-id",
        "node-blue",
        "--target",
        "10.0.0.8:51051",
    ])
    started: list[dict[str, object]] = []

    monkeypatch.delenv("PYCLOUD_API_TOKEN", raising=False)
    monkeypatch.setattr(ctl, "detect_local_ip", lambda *, remote_hint="": "10.0.0.9")
    monkeypatch.setattr(ctl, "resolve_public_host", _mock_public_host)
    monkeypatch.setattr(ctl, "_ensure_runtime_dirs", lambda _root: None)
    monkeypatch.setattr(ctl, "_stop_named_process", lambda *_args: None)
    monkeypatch.setattr(ctl, "_default_node_worker_capacity", lambda: 6)
    monkeypatch.setattr(
        ctl,
        "_start_standalone_node",
        lambda root, **kwargs: started.append({"root": root, **kwargs}),
    )

    assert ctl._cmd_start_node(args) == 0
    assert started[0]["api_token"] == "file-owner-secret"


def test_cmd_start_node_api_token_precedence_cli_env_auth_file(tmp_path, monkeypatch):
    (tmp_path / "auth.toml").write_text('[owner]\napi_token = "file-owner-secret"\n', encoding="utf-8")
    parser = ctl.build_parser()
    args = parser.parse_args([
        "--runtime-root",
        str(tmp_path),
        "start-node",
        "--node-id",
        "node-blue",
        "--target",
        "10.0.0.8:51051",
        "--env",
        "PYCLOUD_API_TOKEN=env-owner-secret",
        "--api-token",
        "cli-owner-secret",
    ])
    started: list[dict[str, object]] = []

    monkeypatch.setenv("PYCLOUD_API_TOKEN", "process-owner-secret")
    monkeypatch.setattr(ctl, "detect_local_ip", lambda *, remote_hint="": "10.0.0.9")
    monkeypatch.setattr(ctl, "resolve_public_host", _mock_public_host)
    monkeypatch.setattr(ctl, "_ensure_runtime_dirs", lambda _root: None)
    monkeypatch.setattr(ctl, "_stop_named_process", lambda *_args: None)
    monkeypatch.setattr(ctl, "_default_node_worker_capacity", lambda: 6)
    monkeypatch.setattr(
        ctl,
        "_start_standalone_node",
        lambda root, **kwargs: started.append({"root": root, **kwargs}),
    )

    assert ctl._cmd_start_node(args) == 0
    assert started[0]["api_token"] == "cli-owner-secret"


@pytest.mark.parametrize(
    ("argv", "expected_bind", "expected_target"),
    [
        (["start-infocenter", "--local"], "127.0.0.1:50051", None),
        (["start-controlplane", "--local"], "127.0.0.1:50051", None),
        (["start-gateway", "--local", "--target", "127.0.0.1:50051"], "127.0.0.1:50052", "127.0.0.1:50051"),
        (["start-job-orchestrator", "--local", "--target", "127.0.0.1:50051"], "127.0.0.1:50053", "127.0.0.1:50051"),
    ],
)
def test_standalone_start_commands_use_loopback_defaults_when_local_enabled(
    tmp_path,
    monkeypatch,
    argv,
    expected_bind,
    expected_target,
):
    parser = ctl.build_parser()
    args = parser.parse_args(["--runtime-root", str(tmp_path), *argv])
    infocenter_calls: list[dict[str, object]] = []
    controlplane_calls: list[dict[str, object]] = []
    gateway_calls: list[dict[str, object]] = []
    job_orchestrator_calls: list[dict[str, object]] = []

    monkeypatch.setattr(ctl, "detect_local_ip", lambda *, remote_hint="": "10.0.0.9")
    monkeypatch.setattr(ctl, "resolve_public_host", _mock_public_host)
    monkeypatch.setattr(ctl, "_ensure_runtime_dirs", lambda _root: None)
    monkeypatch.setattr(ctl, "_stop_named_process", lambda *_args: None)
    monkeypatch.setattr(
        ctl,
        "_start_infocenter",
        lambda root, **kwargs: infocenter_calls.append({"root": root, **kwargs}),
    )
    monkeypatch.setattr(
        ctl,
        "_start_standalone_controlplane",
        lambda root, **kwargs: controlplane_calls.append({"root": root, **kwargs}),
    )
    monkeypatch.setattr(
        ctl,
        "_start_gateway",
        lambda root, **kwargs: gateway_calls.append({"root": root, **kwargs}),
    )
    monkeypatch.setattr(
        ctl,
        "_start_job_orchestrator",
        lambda root, **kwargs: job_orchestrator_calls.append({"root": root, **kwargs}),
    )

    if args.command == "start-infocenter":
        assert ctl._cmd_start_infocenter(args) == 0
        assert infocenter_calls == [{"root": tmp_path.resolve(), "bind": expected_bind, "extra_env": {}}]
        return

    if args.command == "start-controlplane":
        assert ctl._cmd_start_controlplane(args) == 0
        assert controlplane_calls == [
            {
                "root": tmp_path.resolve(),
                "bind": expected_bind,
                "gateway_refresh_interval_sec": 3.0,
                "gateway_failure_threshold": 3,
                "gateway_open_sec": 5.0,
                "extra_env": {},
            }
        ]
        return

    if args.command == "start-job-orchestrator":
        assert ctl._cmd_start_job_orchestrator(args) == 0
        assert job_orchestrator_calls == [
            {
                "root": tmp_path.resolve(),
                "bind": expected_bind,
                "infocenter_addr": expected_target,
                "node_id": "job-orchestrator-01",
                "service_name": "job-orchestrator",
                "queue_capacity": 4000,
                "node_tags": "job",
                "node_version": "v1",
                "extra_env": {},
                "force": False,
                "api_token": "",
            }
        ]
        return

    assert ctl._cmd_start_gateway(args) == 0
    assert gateway_calls == [
        {
            "root": tmp_path.resolve(),
            "bind": expected_bind,
            "infocenter_addr": expected_target,
            "gateway_refresh_interval_sec": 3.0,
            "gateway_failure_threshold": 3,
            "gateway_open_sec": 5.0,
            "extra_env": {},
        }
    ]


def test_cmd_start_node_uses_loopback_defaults_when_local_enabled(tmp_path, monkeypatch):
    parser = ctl.build_parser()
    args = parser.parse_args([
        "--runtime-root",
        str(tmp_path),
        "start-node",
        "--local",
        "--node-id",
        "node-blue",
        "--target",
        "127.0.0.1:50051",
    ])
    started: list[dict[str, object]] = []

    monkeypatch.setattr(ctl, "detect_local_ip", lambda *, remote_hint="": "10.0.0.9")
    monkeypatch.setattr(ctl, "resolve_public_host", _mock_public_host)
    monkeypatch.setattr(ctl, "_ensure_runtime_dirs", lambda _root: None)
    monkeypatch.setattr(ctl, "_stop_named_process", lambda *_args: None)
    monkeypatch.setattr(ctl, "_default_node_worker_capacity", lambda: 6)
    monkeypatch.setattr(
        ctl,
        "_start_standalone_node",
        lambda root, **kwargs: started.append({"root": root, **kwargs}),
    )

    assert ctl._cmd_start_node(args) == 0
    assert started == [
        {
            "root": tmp_path.resolve(),
            "node_id": "node-blue",
            "bind": "127.0.0.1:50061",
            "service_http_bind": "127.0.0.1:18081",
            "infocenter_addr": "127.0.0.1:50051",
            "advertise_addr": "127.0.0.1:50061",
            "worker_capacity": 6,
            "queue_capacity": 4000,
            "max_workers": 64,
            "service_default_workers": 10,
            "service_heartbeat_timeout_sec": 30,
            "node_tags": "compute",
            "node_version": "v1",
            "extra_env": {},
            "api_token": "",
        }
    ]


def test_cmd_start_node_derives_default_service_http_port_from_node_bind(tmp_path, monkeypatch):
    parser = ctl.build_parser()
    args = parser.parse_args([
        "--runtime-root",
        str(tmp_path),
        "start-node",
        "--node-id",
        "node-2",
        "--target",
        "10.168.70.123:50051",
        "--bind",
        "10.168.30.154:50062",
    ])
    started: list[dict[str, object]] = []

    monkeypatch.setattr(ctl, "detect_local_ip", lambda *, remote_hint="": "10.168.30.154")
    monkeypatch.setattr(ctl, "resolve_public_host", _mock_public_host)
    monkeypatch.setattr(ctl, "_ensure_runtime_dirs", lambda _root: None)
    monkeypatch.setattr(ctl, "_stop_named_process", lambda *_args: None)
    monkeypatch.setattr(ctl, "_default_node_worker_capacity", lambda: 6)
    monkeypatch.setattr(
        ctl,
        "_start_standalone_node",
        lambda root, **kwargs: started.append({"root": root, **kwargs}),
    )

    assert ctl._cmd_start_node(args) == 0
    assert started[0]["bind"] == "10.168.30.154:50062"
    assert started[0]["service_http_bind"] == "10.168.30.154:18082"


def test_cmd_start_node_can_disable_registration(tmp_path, monkeypatch):
    parser = ctl.build_parser()
    args = parser.parse_args([
        "--runtime-root",
        str(tmp_path),
        "start-node",
        "--node-id",
        "node-standalone",
        "--target",
        "",
    ])
    started: list[dict[str, object]] = []

    monkeypatch.setattr(ctl, "detect_local_ip", lambda *, remote_hint="": "10.0.0.9")
    monkeypatch.setattr(ctl, "resolve_public_host", _mock_public_host)
    monkeypatch.setattr(ctl, "_ensure_runtime_dirs", lambda _root: None)
    monkeypatch.setattr(ctl, "_stop_named_process", lambda *_args: None)
    monkeypatch.setattr(ctl, "_default_node_worker_capacity", lambda: 4)
    monkeypatch.setattr(
        ctl,
        "_start_standalone_node",
        lambda root, **kwargs: started.append({"root": root, **kwargs}),
    )

    assert ctl._cmd_start_node(args) == 0
    assert started[0]["infocenter_addr"] == ""
    assert started[0]["advertise_addr"] == ""


def test_cmd_start_node_canonical_addresses(tmp_path, monkeypatch):
    parser = ctl.build_parser()
    args = parser.parse_args(
        [
            "--runtime-root",
            str(tmp_path),
            "start-node",
            "--node-id",
            "node-green",
            "--bind",
            "0.0.0.0:52061",
            "--service-http-bind",
            "0.0.0.0:19181",
            "--advertise-addr",
            "10.0.0.9:62061",
            "--target",
            "10.0.0.8:51051",
        ]
    )
    started: list[dict[str, object]] = []

    monkeypatch.setattr(ctl, "detect_local_ip", lambda *, remote_hint="": "10.0.0.9")
    monkeypatch.setattr(ctl, "resolve_public_host", _mock_public_host)
    monkeypatch.setattr(ctl, "_ensure_runtime_dirs", lambda _root: None)
    monkeypatch.setattr(ctl, "_stop_named_process", lambda *_args: None)
    monkeypatch.setattr(ctl, "_default_node_worker_capacity", lambda: 3)
    monkeypatch.setattr(
        ctl,
        "_start_standalone_node",
        lambda root, **kwargs: started.append({"root": root, **kwargs}),
    )

    assert ctl._cmd_start_node(args) == 0
    assert started == [
        {
            "root": tmp_path.resolve(),
            "node_id": "node-green",
                "bind": "0.0.0.0:52061",
                "service_http_bind": "0.0.0.0:19181",
            "infocenter_addr": "10.0.0.8:51051",
            "advertise_addr": "10.0.0.9:62061",
            "worker_capacity": 3,
            "queue_capacity": 4000,
            "max_workers": 64,
            "service_default_workers": 10,
            "service_heartbeat_timeout_sec": 30,
            "node_tags": "compute",
            "node_version": "v1",
            "extra_env": {},
            "api_token": "",
        }
    ]


def test_cmd_start_gateway_requires_explicit_target(tmp_path, monkeypatch):
    parser = ctl.build_parser()
    args = parser.parse_args([
        "--runtime-root",
        str(tmp_path),
        "start-gateway",
    ])

    monkeypatch.setattr(ctl, "_ensure_runtime_dirs", lambda _root: None)
    monkeypatch.setattr(ctl, "_stop_named_process", lambda *_args: None)

    with pytest.raises(RuntimeError, match="start-gateway requires --target"):
        ctl._cmd_start_gateway(args)


def test_cmd_start_job_orchestrator_requires_explicit_target(tmp_path, monkeypatch):
    parser = ctl.build_parser()
    args = parser.parse_args([
        "--runtime-root",
        str(tmp_path),
        "start-job-orchestrator",
    ])

    monkeypatch.setattr(ctl, "_ensure_runtime_dirs", lambda _root: None)
    monkeypatch.setattr(ctl, "_stop_named_process", lambda *_args: None)

    with pytest.raises(RuntimeError, match="start-job-orchestrator requires --target"):
        ctl._cmd_start_job_orchestrator(args)


def test_cmd_start_job_orchestrator_passes_api_token_to_server(tmp_path, monkeypatch):
    parser = ctl.build_parser()
    args = parser.parse_args([
        "--runtime-root",
        str(tmp_path),
        "start-job-orchestrator",
        "--target",
        "10.0.0.8:51051",
        "--api-token",
        "owner-secret",
    ])
    started: list[dict[str, object]] = []

    monkeypatch.setattr(ctl, "detect_local_ip", lambda *, remote_hint="": "10.0.0.9")
    monkeypatch.setattr(ctl, "resolve_public_host", _mock_public_host)
    monkeypatch.setattr(ctl, "_ensure_runtime_dirs", lambda _root: None)
    monkeypatch.setattr(ctl, "_stop_named_process", lambda *_args: None)
    monkeypatch.setattr(
        ctl,
        "_start_job_orchestrator",
        lambda root, **kwargs: started.append({"root": root, **kwargs}),
    )

    assert ctl._cmd_start_job_orchestrator(args) == 0
    assert started[0]["api_token"] == "owner-secret"


def test_cmd_start_job_orchestrator_uses_env_api_token_when_flag_absent(tmp_path, monkeypatch):
    parser = ctl.build_parser()
    args = parser.parse_args([
        "--runtime-root",
        str(tmp_path),
        "start-job-orchestrator",
        "--target",
        "10.0.0.8:51051",
        "--env",
        "PYCLOUD_API_TOKEN=env-owner-secret",
    ])
    started: list[dict[str, object]] = []

    monkeypatch.setattr(ctl, "detect_local_ip", lambda *, remote_hint="": "10.0.0.9")
    monkeypatch.setattr(ctl, "resolve_public_host", _mock_public_host)
    monkeypatch.setattr(ctl, "_ensure_runtime_dirs", lambda _root: None)
    monkeypatch.setattr(ctl, "_stop_named_process", lambda *_args: None)
    monkeypatch.setattr(
        ctl,
        "_start_job_orchestrator",
        lambda root, **kwargs: started.append({"root": root, **kwargs}),
    )

    assert ctl._cmd_start_job_orchestrator(args) == 0
    assert started[0]["api_token"] == "env-owner-secret"


def test_cmd_start_job_orchestrator_uses_auth_toml_api_token_when_flag_and_env_absent(tmp_path, monkeypatch):
    (tmp_path / "auth.toml").write_text('[owner]\napi_token = "file-owner-secret"\n', encoding="utf-8")
    parser = ctl.build_parser()
    args = parser.parse_args([
        "--runtime-root",
        str(tmp_path),
        "start-job-orchestrator",
        "--target",
        "10.0.0.8:51051",
    ])
    started: list[dict[str, object]] = []

    monkeypatch.delenv("PYCLOUD_API_TOKEN", raising=False)
    monkeypatch.setattr(ctl, "detect_local_ip", lambda *, remote_hint="": "10.0.0.9")
    monkeypatch.setattr(ctl, "resolve_public_host", _mock_public_host)
    monkeypatch.setattr(ctl, "_ensure_runtime_dirs", lambda _root: None)
    monkeypatch.setattr(ctl, "_stop_named_process", lambda *_args: None)
    monkeypatch.setattr(
        ctl,
        "_start_job_orchestrator",
        lambda root, **kwargs: started.append({"root": root, **kwargs}),
    )

    assert ctl._cmd_start_job_orchestrator(args) == 0
    assert started[0]["api_token"] == "file-owner-secret"


def test_start_job_orchestrator_local_target_waits_for_local_ipc(tmp_path, monkeypatch):
    ready_calls: list[tuple[str, float]] = []
    spawned: list[list[str]] = []
    written_pids: list[tuple[Path, int]] = []

    monkeypatch.setattr(ctl, "_assert_bind_available", lambda _bind: None)
    monkeypatch.setattr(ctl, "_logs_dir", lambda root: root / "logs")
    monkeypatch.setattr(ctl, "_pid_file", lambda root, name: root / f"{name}.pid")
    monkeypatch.setattr(ctl, "_find_local_service_pid", lambda _service_name: 0)
    monkeypatch.setattr(
        ctl,
        "_stop_existing_local_ipc_service",
        lambda _service_name: (_ for _ in ()).throw(AssertionError("local target must not stop existing service without force")),
    )
    monkeypatch.setattr(ctl, "_spawn_server", lambda _root, _log, args, **_kwargs: spawned.append(args) or 12345)
    monkeypatch.setattr(ctl, "_wait_ready_with_pid", lambda _pid, _timeout, checker: checker())
    monkeypatch.setattr(ctl, "_wait_local_service_registered", lambda service_name, timeout: ready_calls.append((service_name, timeout)) or True)
    monkeypatch.setattr(
        ctl,
        "_wait_service_registered",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("local target must not wait for InfoCenter registration")),
    )
    monkeypatch.setattr(ctl, "_write_pid", lambda path, pid: written_pids.append((path, pid)))
    monkeypatch.setattr(ctl, "_log", lambda *_args: None)

    ctl._start_job_orchestrator(
        tmp_path,
        bind="127.0.0.1:50053",
        infocenter_addr="local",
        service_name="job-orchestrator",
    )

    assert ready_calls == [("job-orchestrator", 0.2)]
    assert "--target" in spawned[0]
    assert spawned[0][spawned[0].index("--target") + 1] == "local"
    assert "--force" not in spawned[0]
    assert written_pids == [(tmp_path / "job-orchestrator.pid", 12345)]


def test_start_job_orchestrator_local_target_reports_existing_pid_without_force(tmp_path, monkeypatch):
    monkeypatch.setattr(ctl, "_assert_bind_available", lambda _bind: None)
    monkeypatch.setattr(ctl, "_find_local_service_pid", lambda _service_name: 22499)
    monkeypatch.setattr(ctl, "_spawn_server", lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("must not spawn when local service exists")))

    with pytest.raises(RuntimeError) as exc_info:
        ctl._start_job_orchestrator(
            tmp_path,
            bind="127.0.0.1:50053",
            infocenter_addr="local",
            service_name="job-orchestrator",
        )

    message = str(exc_info.value)
    assert "local service_name already exists: job-orchestrator" in message
    assert "pid=22499" in message
    assert "pycloudctl stop-local-service job-orchestrator" in message
    assert "--force" in message


def test_start_job_orchestrator_local_target_force_replaces_existing_service(tmp_path, monkeypatch):
    stopped: list[str] = []
    spawned: list[list[str]] = []
    logs: list[tuple[str, str]] = []

    monkeypatch.setattr(ctl, "_assert_bind_available", lambda _bind: None)
    monkeypatch.setattr(ctl, "_logs_dir", lambda root: root / "logs")
    monkeypatch.setattr(ctl, "_pid_file", lambda root, name: root / f"{name}.pid")
    monkeypatch.setattr(ctl, "_find_local_service_pid", lambda _service_name: 22499)
    monkeypatch.setattr(ctl, "_stop_existing_local_ipc_service", lambda service_name: stopped.append(service_name))
    monkeypatch.setattr(ctl, "_spawn_server", lambda _root, _log, args, **_kwargs: spawned.append(args) or 12345)
    monkeypatch.setattr(ctl, "_wait_ready_with_pid", lambda _pid, _timeout, checker: checker())
    monkeypatch.setattr(ctl, "_wait_local_service_registered", lambda _service_name, _timeout: True)
    monkeypatch.setattr(ctl, "_write_pid", lambda *_args: None)
    monkeypatch.setattr(ctl, "_log", lambda label, message: logs.append((label, message)))

    ctl._start_job_orchestrator(
        tmp_path,
        bind="127.0.0.1:50053",
        infocenter_addr="local",
        service_name="job-orchestrator",
        force=True,
    )

    assert stopped == ["job-orchestrator"]
    assert "--force" in spawned[0]
    assert ("WARN", "Replacing existing local IPC service job-orchestrator (PID: 22499) because --force was set") in logs


def test_spawn_server_passes_env_overrides(tmp_path, monkeypatch):
    captured = {}

    class DummyProc:
        pid = 12345

    def fake_popen(cmd, stdout=None, stderr=None, cwd=None, env=None, close_fds=None, creationflags=0):
        captured["cmd"] = cmd
        captured["cwd"] = cwd
        captured["env"] = env
        captured["close_fds"] = close_fds
        captured["stdout"] = stdout
        captured["stderr"] = stderr
        captured["creationflags"] = creationflags
        return DummyProc()

    monkeypatch.setattr(ctl.subprocess, "Popen", fake_popen)
    log_path = tmp_path / "logs" / "service.log"
    pid = ctl._spawn_server(
        tmp_path,
        log_path,
        ["--role", "controlplane"],
        extra_env={"PYCLOUD_INLINE_PAYLOAD_THRESHOLD_BYTES": "1048576"},
    )

    assert pid == 12345
    assert captured["env"]["PYCLOUD_INLINE_PAYLOAD_THRESHOLD_BYTES"] == "1048576"


def test_spawn_server_uses_new_console_on_windows(tmp_path, monkeypatch):
    captured = {}

    class DummyProc:
        pid = 23456

    def fake_popen(cmd, stdout=None, stderr=None, cwd=None, env=None, close_fds=None, creationflags=0):
        captured["stdout"] = stdout
        captured["stderr"] = stderr
        captured["cwd"] = cwd
        captured["env"] = env
        captured["close_fds"] = close_fds
        captured["creationflags"] = creationflags
        return DummyProc()

    monkeypatch.setattr(ctl.subprocess, "Popen", fake_popen)
    monkeypatch.setattr(ctl.os, "name", "nt", raising=False)
    monkeypatch.setattr(ctl.subprocess, "CREATE_NEW_CONSOLE", 16, raising=False)

    pid = ctl._spawn_server(tmp_path, tmp_path / "logs" / "service.log", ["--role", "controlplane"])

    assert pid == 23456
    assert captured["stdout"] is None
    assert captured["stderr"] is None
    assert captured["close_fds"] is True
    assert captured["creationflags"] == 16


def test_spawn_server_debug_inherits_stdio_on_posix(tmp_path, monkeypatch):
    captured = {}

    class DummyProc:
        pid = 34567

    def fake_popen(cmd, stdout=None, stderr=None, cwd=None, env=None, close_fds=None, creationflags=0):
        captured["stdout"] = stdout
        captured["stderr"] = stderr
        captured["cwd"] = cwd
        captured["env"] = env
        captured["close_fds"] = close_fds
        captured["creationflags"] = creationflags
        return DummyProc()

    monkeypatch.setattr(ctl.subprocess, "Popen", fake_popen)
    monkeypatch.setattr(ctl.os, "name", "posix", raising=False)
    monkeypatch.setattr(ctl.sys, "platform", "linux", raising=False)

    pid = ctl._spawn_server(
        tmp_path,
        tmp_path / "logs" / "service.log",
        ["--role", "controlplane"],
        debug=True,
    )

    assert pid == 34567
    assert captured["stdout"] is None
    assert captured["stderr"] is None
    assert captured["close_fds"] is True
    assert captured["creationflags"] == 0


def test_spawn_server_debug_uses_terminal_windows_on_macos(tmp_path, monkeypatch):
    captured = {}

    def fake_spawn(root, log_path, args, *, env):
        captured["root"] = root
        captured["log_path"] = log_path
        captured["args"] = list(args)
        captured["env"] = dict(env)
        return 45678

    monkeypatch.setattr(ctl.os, "name", "posix", raising=False)
    monkeypatch.setattr(ctl.sys, "platform", "darwin", raising=False)
    monkeypatch.setattr(ctl, "_spawn_server_debug_macos_terminal", fake_spawn)

    pid = ctl._spawn_server(
        tmp_path,
        tmp_path / "logs" / "service.log",
        ["--role", "controlplane"],
        extra_env={"PYCLOUD_INLINE_PAYLOAD_THRESHOLD_BYTES": "1048576"},
        debug=True,
    )

    assert pid == 45678
    assert captured["root"] == tmp_path
    assert captured["log_path"] == tmp_path / "logs" / "service.log"
    assert captured["args"] == ["--role", "controlplane"]
    assert captured["env"]["PYCLOUD_INLINE_PAYLOAD_THRESHOLD_BYTES"] == "1048576"


def _storage_gc_args(tmp_path, *options):
    return ctl.build_parser().parse_args([
        "--runtime-root", str(tmp_path), "gc", "--artifact-dir", str(tmp_path / "cache"),
        "--scope", "objects", "--older-than-hours", "1", *options,
    ])


@pytest.mark.parametrize("backend", ["file", "segment"])
def test_gc_keeps_old_local_pins_without_registry(tmp_path, capsys, backend):
    from pycloud_parallel.controlplane.node import results
    from pycloud_parallel.controlplane.node.filesystem import _object_meta_path
    from pycloud_parallel.controlplane.node.object_meta import _pin_object_meta

    root = tmp_path / "cache" / "objects"
    if backend == "file":
        source = tmp_path / "source.bin"
        source.write_bytes(b"kept")
        stored = results._store_result_path(source, object_dir=str(root))
    else:
        stored = results._commit_result_segment(b"kept", object_dir=str(root), fmt="bin", materialize_as="path")
    assert _pin_object_meta(root, object_id=stored.object_id, ref_id="job-input-held")
    meta_path = _object_meta_path(root, object_id=stored.object_id)
    meta = json.loads(meta_path.read_text())
    meta["last_at"] = "2000-01-01T00:00:00+00:00"
    _write_json(meta_path, meta)
    for options in (["--dry-run"], []):
        assert ctl._cmd_gc(_storage_gc_args(tmp_path, *options)) == 0
        report = json.loads(capsys.readouterr().out)
        assert not report["deleted_objects"]
        assert report["kept_objects"][0]["reason"] == "pinned"
        assert meta_path.exists() and Path(report["kept_objects"][0]["path"]).exists()


@pytest.mark.parametrize("failure", ["offline", "truncated"])
def test_gc_registry_failure_stops_before_mutations(tmp_path, monkeypatch, capsys, failure):
    root = tmp_path / "cache" / "objects"
    segments = root / "segments"
    segments.mkdir(parents=True)
    orphan = segments / "orphan.bin"
    orphan.write_bytes(b"live")

    def list_refs(client, *, limit):
        if failure == "offline":
            raise TimeoutError("offline")
        return [{"storage_id": "sha256:" + "1" * 64}] * limit

    monkeypatch.setattr(ctl.InfoCenterClient, "list_data_refs", list_refs)
    assert ctl._cmd_gc(_storage_gc_args(tmp_path, "--target", "http://test.invalid")) != 0
    assert "cannot verify" in json.loads(capsys.readouterr().out)["error"]
    assert orphan.read_bytes() == b"live"


@pytest.mark.parametrize("failure", ["rename", "first_meta", "second_meta"])
def test_gc_interrupted_compaction_remains_readable_and_retryable(tmp_path, monkeypatch, failure):
    from pycloud_parallel.controlplane.node import results
    from pycloud_parallel.controlplane.node.filesystem import _object_meta_path

    root = tmp_path / "cache" / "objects"
    store = results._data_store_for_object_dir(str(root))
    dead, a, b = [
        results._commit_result_segment(blob, object_dir=str(root), fmt="bin", materialize_as="bytes")
        for blob in (b"DEAD", b"LIVE", b"ALSO-LIVE")
    ]
    assert dead.segment_relpath == a.segment_relpath == b.segment_relpath
    _object_meta_path(root, object_id=dead.object_id).unlink()
    refs = [store.data_ref_from_stored_artifact(item) for item in (a, b)]
    old_path = root / a.segment_relpath
    original_replace = os.replace
    meta_writes = 0

    def fail_replace(src, dst):
        nonlocal meta_writes
        path = Path(dst)
        if path.suffix == ".json":
            meta_writes += 1
        if ((failure == "rename" and path.suffix == ".bin")
                or (failure == "first_meta" and meta_writes == 1)
                or (failure == "second_meta" and meta_writes == 2)):
            raise OSError("injected failure")
        original_replace(src, dst)

    with monkeypatch.context() as patch:
        patch.setattr(ctl, "FILE_HASH_CHUNK_SIZE_BYTES", 2)
        patch.setattr(ctl.os, "replace", fail_replace)
        with pytest.raises(OSError, match="injected failure"):
            ctl._cmd_gc(_storage_gc_args(tmp_path))
    assert old_path.read_bytes() == b"DEADLIVEALSO-LIVE"
    assert not list(root.rglob("*.tmp"))
    assert [store.resolve_data_ref(ref) for ref in refs] == [b"LIVE", b"ALSO-LIVE"]
    assert ctl._cmd_gc(_storage_gc_args(tmp_path)) == 0
    assert [store.resolve_data_ref(ref) for ref in refs] == [b"LIVE", b"ALSO-LIVE"]
    assert sum(path.stat().st_size for path in (root / "segments").glob("*.bin")) == 13


def test_gc_corrupt_source_cannot_be_published(tmp_path):
    from pycloud_parallel.controlplane.node import results
    from pycloud_parallel.controlplane.node.filesystem import _object_meta_path

    root = tmp_path / "cache" / "objects"
    stored = results._commit_result_segment(b"valid", object_dir=str(root), fmt="bin", materialize_as="bytes")
    path = root / stored.segment_relpath
    path.write_bytes(b"wrong-unused-tail")
    meta = _object_meta_path(root, object_id=stored.object_id)
    before = meta.read_bytes()
    with pytest.raises(IOError, match="checksum mismatch"):
        ctl._cmd_gc(_storage_gc_args(tmp_path))
    assert meta.read_bytes() == before
    assert list(path.parent.iterdir()) == [path]


def test_gc_rechecks_many_orphans_in_batches_and_preserves_new_refs(tmp_path, monkeypatch):
    from pycloud_parallel.controlplane.node import object_meta, results

    root = tmp_path / "cache" / "objects"
    stored = results._commit_result_segment(b"live", object_dir=str(root), fmt="bin", materialize_as="bytes")
    segments = root / "segments"
    for i in range(120):
        (segments / f"unused-{i}.bin").write_bytes(b"unused")
    scans = 0
    scan = object_meta._live_segment_relpaths

    def tracked_scan(directory):
        nonlocal scans
        scans += 1
        return scan(directory)

    monkeypatch.setattr(object_meta, "_live_segment_relpaths", tracked_scan)
    # Simulate an outdated candidate list that also includes the live segment.
    candidates = [path.relative_to(root).as_posix() for path in segments.iterdir()]
    object_meta._cleanup_orphan_segments(root, candidates)
    assert list(segments.iterdir()) == [root / stored.segment_relpath]
    assert 0 < scans <= 8
