import os

import pytest

from yt.wrapper import yson
from yt.yt.flow.library.python import runner


@pytest.mark.authors(["sergeypozdeev"])
@pytest.mark.parametrize(
    "worker, expected_port_count",
    [
        ({}, 3),
        ({"port_count": None}, 3),
        ({"port_count": -1}, 3),
        ({"port_count": 0}, 0),
        ({"port_count": 1}, 3),
        ({"port_count": 2}, 3),
        ({"port_count": 3}, 3),
        ({"port_count": 4}, 4),
        ({"port_count": 7}, 7),
    ],
)
def test_launch_normalizes_companion_ports(monkeypatch, tmp_path, worker, expected_port_count):
    config = {
        "vanilla": {"enable": True, "worker": worker},
        "spec": {
            "resources": {
                "companion": {"resource_class_name": "NYT::NFlow::NCompanion::TCompanionManager"},
            },
        },
    }
    config_path = tmp_path / "pipeline.yson"
    config_path.write_bytes(yson.dumps(config))
    monkeypatch.setattr(runner.tempfile, "tempdir", str(tmp_path))
    monkeypatch.setattr(runner.sys, "argv", [str(tmp_path / "pipeline")])
    calls = []
    monkeypatch.setattr(runner.os, "execv", lambda executable, args: calls.append((executable, args)))

    runner.launch(str(config_path), "./flow_server")

    assert len(calls) == 1
    executable, args = calls[0]
    assert executable == os.path.abspath("./flow_server")
    assert args[:2] == [executable, "--config"]
    with open(args[2], "rb") as source:
        generated = yson.load(source)
    assert generated["vanilla"]["worker"]["port_count"] == expected_port_count
    assert generated["vanilla"]["worker"]["local_files"]["py_companion"] == str(tmp_path / "pipeline")
    assert generated["spec"]["resources"]["companion"]["parameters"]["entrypoint"] == {
        "executable": "./py_companion",
    }


@pytest.mark.authors(["sergeypozdeev"])
def test_launch_preserves_disabled_vanilla(monkeypatch, tmp_path):
    config = {"vanilla": {"enable": False, "worker": {"port_count": 0}}}
    config_path = tmp_path / "pipeline.yson"
    config_path.write_bytes(yson.dumps(config))
    monkeypatch.setattr(runner.tempfile, "tempdir", str(tmp_path))
    calls = []
    monkeypatch.setattr(runner.os, "execv", lambda executable, args: calls.append(args))

    options = runner.parse_launch_options(
        ["pipeline", "--config", str(config_path), "--flow-bin", "./flow_server", "--dump-config"]
    )
    runner.launch(options.config, options.flow_bin, dump_config=options.dump_config)

    assert calls[0][3:] == ["--dump-config"]
    with open(calls[0][2], "rb") as source:
        assert yson.load(source) == config


def _launch_with_flow_bin(monkeypatch, tmp_path, flow_bin):
    config_path = tmp_path / "pipeline.yson"
    config_path.write_bytes(yson.dumps({}))
    monkeypatch.setattr(runner.tempfile, "tempdir", str(tmp_path))
    calls = []
    monkeypatch.setattr(runner.os, "execv", lambda executable, args: calls.append(executable))
    runner.launch(str(config_path), flow_bin)
    return calls[0]


@pytest.mark.authors(["timoninmaxim"])
def test_launch_explicit_flow_bin_wins(monkeypatch, tmp_path):
    monkeypatch.setenv("YT_FLOW_BIN", "/env/flow_server")

    assert _launch_with_flow_bin(monkeypatch, tmp_path, "/flag/flow_server") == "/flag/flow_server"


@pytest.mark.authors(["timoninmaxim"])
def test_launch_takes_flow_bin_from_env(monkeypatch, tmp_path):
    monkeypatch.setenv("YT_FLOW_BIN", "/env/flow_server")

    assert _launch_with_flow_bin(monkeypatch, tmp_path, None) == "/env/flow_server"


@pytest.mark.authors(["timoninmaxim"])
@pytest.mark.parametrize("env_value", [None, ""])
def test_launch_fails_without_flow_bin(monkeypatch, tmp_path, env_value):
    if env_value is None:
        monkeypatch.delenv("YT_FLOW_BIN", raising=False)
    else:
        monkeypatch.setenv("YT_FLOW_BIN", env_value)

    with pytest.raises(RuntimeError, match="--flow-bin.*YT_FLOW_BIN"):
        _launch_with_flow_bin(monkeypatch, tmp_path, None)


def _launch_generated(monkeypatch, tmp_path, config):
    config_path = tmp_path / "pipeline.yson"
    config_path.write_bytes(yson.dumps(config))
    monkeypatch.setattr(runner.tempfile, "tempdir", str(tmp_path))
    monkeypatch.setattr(runner.sys, "argv", [str(tmp_path / "pipeline")])
    calls = []
    monkeypatch.setattr(runner.os, "execv", lambda executable, args: calls.append(args))

    runner.launch(str(config_path), "./flow_server")

    with open(calls[0][2], "rb") as source:
        return yson.load(source)


def _companion(entrypoint=None):
    resource = {"resource_class_name": "NYT::NFlow::NCompanion::TCompanionManager"}
    if entrypoint is not None:
        resource["parameters"] = {"entrypoint": entrypoint}
    return resource


@pytest.mark.authors(["timoninmaxim"])
def test_launch_keeps_declared_entrypoint_and_ships_nothing(monkeypatch, tmp_path):
    entrypoint = {"executable": "/usr/bin/python3", "args": ["/app/pipeline/main.py"]}
    config = {
        "vanilla": {"enable": True},
        "spec": {"resources": {"companion": _companion(entrypoint)}},
    }

    generated = _launch_generated(monkeypatch, tmp_path, config)

    assert generated["spec"]["resources"]["companion"]["parameters"]["entrypoint"] == entrypoint
    worker = generated["vanilla"]["worker"]
    assert "py_companion" not in worker.get("local_files", {})
    assert worker["port_count"] == 3


@pytest.mark.authors(["timoninmaxim"])
@pytest.mark.parametrize(
    "entrypoint",
    [
        None,
        {"executable": "  "},
        {"executable": "./py_companion"},
        {"args": ["main.py"]},
    ],
)
def test_launch_ships_for_undeclared_entrypoint(monkeypatch, tmp_path, entrypoint):
    config = {
        "vanilla": {"enable": True},
        "spec": {"resources": {"companion": _companion(entrypoint)}},
    }

    generated = _launch_generated(monkeypatch, tmp_path, config)

    assert generated["spec"]["resources"]["companion"]["parameters"]["entrypoint"] == {
        "executable": "./py_companion",
    }
    assert generated["vanilla"]["worker"]["local_files"] == {"py_companion": str(tmp_path / "pipeline")}


@pytest.mark.authors(["timoninmaxim"])
def test_launch_ships_once_for_mixed_spec(monkeypatch, tmp_path):
    config = {
        "vanilla": {"enable": True},
        "spec": {
            "resources": {
                "declared": _companion({"executable": "/app/pipeline/main.py"}),
                "undeclared": _companion(),
            },
        },
    }

    generated = _launch_generated(monkeypatch, tmp_path, config)

    resources = generated["spec"]["resources"]
    assert resources["declared"]["parameters"]["entrypoint"] == {"executable": "/app/pipeline/main.py"}
    assert resources["undeclared"]["parameters"]["entrypoint"] == {"executable": "./py_companion"}
    assert generated["vanilla"]["worker"]["local_files"] == {"py_companion": str(tmp_path / "pipeline")}


@pytest.mark.parametrize("controller_flag", [False, "false", 0, "0"])
def test_launch_leaves_controller_unconfigured_for_worker_only_resource(monkeypatch, tmp_path, controller_flag):
    config = {
        "vanilla": {"enable": True, "worker": {"count": 1}},
        "spec": {
            "computations": {"mapper": {"required_resource_ids": {"companion": {"controller": controller_flag}}}},
            "resources": {"companion": _companion()},
        },
    }

    vanilla = _launch_generated(monkeypatch, tmp_path, config)["vanilla"]

    assert "controller" not in vanilla
    assert vanilla["worker"]["local_files"] == {"py_companion": str(tmp_path / "pipeline")}
    assert vanilla["worker"]["port_count"] == 3


@pytest.mark.parametrize("role", ["controller", "worker"])
@pytest.mark.parametrize("files", ["local_files", "cypress_files"])
def test_launch_rejects_conflicting_companion_file(monkeypatch, tmp_path, role, files):
    config = {
        "vanilla": {"enable": True, role: {"count": 1, files: {"py_companion": "//user/custom"}}},
        "spec": {
            "computations": {"mapper": {"required_resource_ids": {"companion": {}}}},
            "resources": {"companion": _companion()},
        },
    }

    with pytest.raises(ValueError, match=rf"{files}.*py_companion"):
        _launch_generated(monkeypatch, tmp_path, config)


def test_launch_accepts_existing_companion_file(monkeypatch, tmp_path):
    files = {"py_companion": str(tmp_path / "pipeline"), "config": "/app/config"}
    config = {
        "vanilla": {"enable": True, "controller": {"count": 1, "local_files": files}},
        "spec": {
            "computations": {"mapper": {"required_resource_ids": {"companion": {"worker": False}}}},
            "resources": {"companion": _companion()},
        },
    }

    generated = _launch_generated(monkeypatch, tmp_path, config)

    assert generated["vanilla"]["controller"]["local_files"] == files


@pytest.mark.parametrize("worker_required", [False, True])
def test_launch_ships_transitive_controller_resource(monkeypatch, tmp_path, worker_required):
    role_flags = {} if worker_required else {"worker": "false"}
    config = {
        "vanilla": {"enable": True, "worker": {"count": 1}},
        "spec": {
            "computations": {"mapper": {"required_resource_ids": {"proxy": role_flags}}},
            "resources": {
                "proxy": {
                    "resource_class_name": "Proxy",
                    "dependencies": {"companion": {"worker": False, "controller": False, "alias": "manager"}},
                },
                "companion": _companion(),
            },
        },
    }

    generated = _launch_generated(monkeypatch, tmp_path, config)

    shipped = {"py_companion": str(tmp_path / "pipeline")}
    vanilla = generated["vanilla"]
    assert vanilla["controller"] == {"count": 1, "port_count": 3, "local_files": shipped}
    assert vanilla["worker"].get("local_files", {}) == (shipped if worker_required else {})
    assert generated["spec"]["resources"]["companion"]["parameters"]["entrypoint"] == {"executable": "./py_companion"}


@pytest.mark.parametrize(
    "true_node, false_node",
    [("%true", "%false"), ('"true"', '"false"'), ('"1"', '"0"'), ("1", "0"), ("1u", "0u")],
)
def test_launch_uses_attributed_vanilla_and_role_flags(monkeypatch, tmp_path, true_node, false_node):
    config = yson.loads(f"""{{
            vanilla = {{enable = <tag = abc>{true_node}; worker = {{count = 1}}}};
            spec = {{
                computations = {{
                    mapper = {{
                        required_resource_ids = {{
                            companion = {{controller = <tag = abc>{true_node}; worker = <tag = abc>{false_node}}}
                        }}
                    }}
                }};
                resources = {{companion = {{resource_class_name = "NYT::NFlow::NCompanion::TCompanionManager"}}}};
            }};
        }}""".encode())

    vanilla = _launch_generated(monkeypatch, tmp_path, config)["vanilla"]

    assert vanilla["controller"]["local_files"] == {"py_companion": str(tmp_path / "pipeline")}
    assert "local_files" not in vanilla["worker"]


@pytest.mark.parametrize("zero", [b"0", b"0u"])
def test_launch_preserves_attributed_fixed_ports(monkeypatch, tmp_path, zero):
    port_count = yson.loads(b"<tag = abc>" + zero)
    config = {
        "vanilla": {"enable": True, "worker": {"port_count": port_count}, "controller": {"port_count": port_count}},
        "spec": {
            "computations": {"mapper": {"required_resource_ids": {"companion": {}}}},
            "resources": {"companion": _companion()},
        },
    }

    vanilla = _launch_generated(monkeypatch, tmp_path, config)["vanilla"]

    for role in ("controller", "worker"):
        assert vanilla[role]["port_count"] == port_count


@pytest.mark.parametrize("port_count, expected_port_count", [(None, 3), (0, 0), (2, 3), (7, 7)])
def test_launch_keeps_explicit_controller_entrypoint(monkeypatch, tmp_path, port_count, expected_port_count):
    entrypoint = {"executable": "/usr/bin/python3", "args": ["/app/controller.py"]}
    config = {
        "vanilla": {
            "enable": True,
            "controller": {"count": 2, "port_count": port_count, "local_files": {"config": "/app/config"}},
            "worker": {"count": 1},
        },
        "spec": {
            "computations": {
                "mapper": {"required_resource_ids": {"controller": {"worker": False}, "worker": {"controller": False}}},
            },
            "resources": {"controller": _companion(entrypoint), "worker": _companion()},
        },
    }

    generated = _launch_generated(monkeypatch, tmp_path, config)

    assert generated["vanilla"]["controller"] == {
        "count": 2,
        "port_count": expected_port_count,
        "local_files": {"config": "/app/config"},
    }
    assert generated["spec"]["resources"]["controller"]["parameters"]["entrypoint"] == entrypoint
    assert generated["vanilla"]["worker"]["local_files"] == {"py_companion": str(tmp_path / "pipeline")}
