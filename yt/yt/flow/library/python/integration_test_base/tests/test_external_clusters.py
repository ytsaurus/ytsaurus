import getpass
import os
from unittest.mock import Mock, patch

import pytest
import yatest.common

from yt.yt.flow.library.python.integration_test_base import yt_flow_base


@pytest.fixture
def external_class(monkeypatch, tmp_path):
    class Chunk(yt_flow_base.FlowTestBase):
        pass

    clients = {"primary": Mock(), "remote": Mock()}
    config = yt_flow_base.TExternalYtConfig(
        path="//tmp/run",
        tablet_cell_bundle="default",
        proxy_role="default",
        clusters=[{"cluster_name": name} for name in clients],
    )
    monkeypatch.setattr(yt_flow_base, "_load_external_yt_config", lambda: config)
    monkeypatch.setattr(yt_flow_base.yt_wrapper, "YtClient", lambda proxy: clients[proxy])
    monkeypatch.setattr(yatest.common, "output_path", lambda: str(tmp_path))
    monkeypatch.setattr(yt_flow_base, "PortManager", Mock())
    with patch.dict(os.environ):
        yield Chunk, clients


@pytest.mark.authors(["mikari"])
def test_split_class_uses_isolated_external_roots(external_class):
    chunk, clients = external_class
    roots = []
    for _ in range(2):
        chunk.setup_class()
        try:
            root = chunk.base_work_yt_path
            assert root.startswith(f"//tmp/run/{getpass.getuser()}/")
            for client in clients.values():
                client.remove.assert_not_called()
                client.create.assert_called_once_with("map_node", root, recursive=True)
            roots.append(root)
        finally:
            chunk.teardown_class()

        for client in clients.values():
            client.remove.assert_called_once_with(root, recursive=True, force=True)
            client.reset_mock()

    assert roots[0] != roots[1]


@pytest.mark.authors(["mikari"])
def test_failed_setup_removes_only_created_roots(external_class):
    chunk, clients = external_class
    clients["remote"].create.side_effect = RuntimeError("Cannot create root")

    with pytest.raises(RuntimeError, match="Cannot create root"):
        chunk.setup_class()

    clients["primary"].remove.assert_called_once_with(chunk.base_work_yt_path, recursive=True, force=True)
    clients["remote"].remove.assert_not_called()
    chunk.port_manager.release.assert_called_once_with()


@pytest.mark.authors(["mikari"])
def test_failed_removal_still_cleans_other_clusters_and_ports(external_class):
    chunk, clients = external_class
    chunk.setup_class()
    clients["remote"].remove.side_effect = RuntimeError("Cannot remove root")

    with pytest.raises(RuntimeError, match="Cannot remove root"):
        chunk.teardown_class()

    for client in clients.values():
        client.remove.assert_called_once_with(chunk.base_work_yt_path, recursive=True, force=True)
    chunk.port_manager.release.assert_called_once_with()
