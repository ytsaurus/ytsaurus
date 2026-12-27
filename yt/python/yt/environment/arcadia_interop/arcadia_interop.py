from __future__ import print_function

import yt.logger as yt_logger

import errno
import gzip
import os
import fcntl
import time
import shutil
import sys
import logging
import subprocess

try:
    import yatest.common as yatest_common
except ImportError:
    yatest_common = None

try:
    import library.python.resource as resource
except ImportError:
    resource = None


ALL_COMPONENTS = [
    "master",
    "clock",
    "timestamp-provider",
    "discovery",
    "node",
    "job-proxy",
    "exec",
    "proxy",
    "http-proxy",
    "tools",
    "scheduler",
    "controller-agent",
    "cell-balancer",
    "tablet-balancer",
    "master-cache",
    "chaos-cache",
    "queue-agent",
    "cypress-proxy",
    "query-tracker",
    "kafka-proxy",
    "replicated-table-tracker",
    "offshore-data-gateway",
    "multi",
]


def sudo_rmtree(path):
    subprocess.check_call(["sudo", "-n", "rm", "-rf", path])


def sudo_move(src_path, dst_path):
    subprocess.check_call(["sudo", "-n", "mv", src_path, dst_path])


def get_default_package_dir(binary_root):
    if os.path.isdir(binary_root + "/yt/yt/packages/tests_package"):
        # yatest.common present and fresh binaries
        return "yt/yt/packages/tests_package"
    elif os.path.isdir(binary_root + "/yt/packages/latest"):
        # yatest.common present and prebuild binaries
        return "yt/packages/latest"
    else:
        return "yt/yt/server/all"


def get_output_path():
    assert yatest_common is not None

    yt_tests_output = os.environ.get("YT_TESTS_OUTPUT")
    yt_output = os.environ.get("YT_OUTPUT")
    if yt_tests_output is not None:
        return yt_tests_output
    elif yt_output is not None:
        return yt_output
    elif yatest_common.ram_drive_path() is not None:
        return yatest_common.output_ram_drive_path()
    else:
        return yatest_common.output_path()


def search_binary_path(binary_name, binary_root=None, build_path_dir=None):
    """
    Search for binary with given name in arcadia build_path.
    If build_path_dir is specified search in this subdirectory.
    :param binary_name: name of the binary, e.g. ytserver-all or logrotate
    :param binary_root: root build directory to search binary
    :param build_path_dir: if present, subtree is yatest.common.build_path() + build_path_dir
    :return:
    """
    if binary_root is None:
        binary_root = yatest_common.build_path()
    if build_path_dir is not None:
        binary_root = os.path.join(binary_root, build_path_dir)
    binary_root = os.path.abspath(binary_root)

    for dirpath, _, filenames in os.walk(binary_root):
        for f in filenames:
            if f == binary_name:
                result = os.path.join(dirpath, binary_name)
                return result
    raise RuntimeError("binary {} is not found in {}".format(binary_name, binary_root))


def insert_sudo_wrapper(bin_dir, binary_root):
    # TODO(pogorelov): Run local tests with the Porto job environment inside
    # a Porto container and remove sudo fixup from their test binaries.
    # See YT-27295.
    # Pass PATH explicitly since sudo's secure_path overrides environment preservation via -E.
    SUDO_WRAPPER = """#!/bin/sh

exec sudo -En PATH="$PATH" {} {} {} {} "$@"
"""
    TOOLS_SUDO_WRAPPER = """#!/bin/sh

# The job rootfs can access /yt_runtime but not host-side sudo. Preserve the
# ytserver-tools basename because ytserver-all dispatches by argv[0].
if [ -x /yt_runtime/.real/ytserver-tools ]; then
    exec /yt_runtime/.real/ytserver-tools "$@"
fi

exec sudo -En PATH="$PATH" {} {} {} {} "$@"
"""
    sudofixup = search_binary_path("yt-sudo-fixup", binary_root=binary_root)

    # ytserver-exec is started as root by the Porto job environment and drops
    # privileges to the slot user before executing user code. Wrapping it in
    # sudo breaks custom rootfs jobs, where neither sudo nor host paths exist.
    for binary in ["ytserver-job-proxy", "ytserver-tools"]:
        bin_path = os.path.join(bin_dir, binary)
        orig_path = os.path.join(bin_dir, binary + ".orig")
        if not os.path.exists(bin_path):
            continue

        os.rename(bin_path, orig_path)
        if binary == "ytserver-tools":
            real_dir = os.path.join(bin_dir, ".real")
            if not os.path.exists(real_dir):
                os.mkdir(real_dir)
            real_path = os.path.join(real_dir, "ytserver-tools")
            if os.path.exists(real_path):
                os.remove(real_path)
            # In CI orig_path may be a symlink to a build-root path that is
            # unavailable inside the job rootfs. Keep a real binary in the
            # directory bind-mounted at /yt_runtime.
            source_path = os.path.realpath(orig_path)
            try:
                os.link(source_path, real_path)
            except OSError as error:
                if error.errno != errno.EXDEV:
                    raise
                shutil.copy2(source_path, real_path)

        with open(bin_path, "w") as trampoline:
            wrapper = TOOLS_SUDO_WRAPPER if binary == "ytserver-tools" else SUDO_WRAPPER
            trampoline.write(wrapper.format(sudofixup, os.getuid(), orig_path, binary))
            os.chmod(bin_path, 0o755)


def configure_logging():
    logging.getLogger("YtLocal").setLevel(logging.INFO)
    logging.getLogger("yt.packages").setLevel(logging.INFO)


def prepare_yt_binaries(destination,
                        binary_root=None, package_dir=None,
                        need_suid=False, component_whitelist=None):
    if binary_root is None and yatest_common is not None:
        binary_root = yatest_common.build_path()
    if package_dir is None:
        package_dir = get_default_package_dir(binary_root=binary_root)

    ytserver_all = os.path.join(binary_root or "", package_dir, "ytserver-all")
    if yatest_common is not None:
        ytserver_all = yatest_common.binary_path(ytserver_all)
    else:
        ytserver_all = os.path.abspath(ytserver_all)
        if not os.path.isfile(ytserver_all):
            raise RuntimeError("binary ytserver-all is not found in {}".format(package_dir))

    if component_whitelist is None:
        components = ALL_COMPONENTS
    else:
        components = [component for component in ALL_COMPONENTS if component in component_whitelist]

    for component in components:
        dst_path = os.path.join(destination, "ytserver-" + component)
        packaged = os.path.join(os.path.dirname(ytserver_all), os.path.basename(dst_path))
        use_packaged = sys.platform == "darwin" and component in ("exec", "job-proxy", "tools")
        source = packaged if use_packaged and os.path.isfile(packaged) else ytserver_all
        os.symlink(source, dst_path)

    if need_suid:
        insert_sudo_wrapper(destination, binary_root=binary_root)


def copy_binary(destination, binary_name, binary_root, source_paths, ignore_missing=False):
    for source_path in source_paths:
        try:
            binary_path = search_binary_path(binary_name, binary_root=binary_root, build_path_dir=source_path)
            shutil.copy(binary_path, os.path.join(destination, binary_name))
            return
        except Exception:
            continue
    if not ignore_missing:
        raise RuntimeError("binary {} is not found in {} by paths {}".format(binary_name, binary_root, source_paths))


def copy_misc_binaries(destination, binary_root=None):
    if yatest_common is None:
        python_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../../"))
        copy_binary(destination, "yt_env_watcher", python_root, ["yt/environment"])
    else:
        copy_binary(
            destination,
            "yt_env_watcher",
            binary_root,
            ["yt/python/yt/environment", "yt/packages/latest/yt/python/yt/environment"])
        copy_binary(
            destination,
            "logrotate",
            binary_root,
            ["contrib/tools/logrotate", "yt/packages/latest/contrib/tools/logrotate"],
            ignore_missing=True)


# Supposed to be used in core YT components only.
def prepare_yt_environment(destination, artifact_components=None, **kwargs):
    if "package_dir" in kwargs:
        assert artifact_components is None

    artifact_components = artifact_components or {}
    bin_dir = os.path.join(destination, "bin")
    lock_path = os.path.join(destination, "lock")
    prepared_path = os.path.join(destination, "prepared")

    try:
        lock_fd = os.open(lock_path, os.O_CREAT | os.O_RDWR)
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except IOError:
        while not os.path.exists(prepared_path):
            time.sleep(0.1)
        return bin_dir

    # Compute which components should be taken from trunk and which from artifacts.

    trunk_components = set(ALL_COMPONENTS)
    for artifact_name, components in artifact_components.items():
        for component in components:
            if component not in ALL_COMPONENTS:
                raise RuntimeError("Unknown artifact component {}; known components are {}".format(
                                   component, ALL_COMPONENTS))
            if component not in trunk_components:
                raise RuntimeError("Artifact component {} is specified multiple times".format(component))
            trunk_components.remove(component)

    if not os.path.exists(bin_dir):
        os.makedirs(bin_dir)
        if trunk_components:
            prepare_yt_binaries(bin_dir,
                                component_whitelist=trunk_components,
                                **kwargs)

        for version, components in artifact_components.items():
            prepare_yt_binaries(bin_dir,
                                component_whitelist=components,
                                package_dir="yt/packages/{}".format(version),
                                **kwargs)

        copy_misc_binaries(bin_dir, binary_root=kwargs.get("binary_root"))

    if yatest_common is not None:
        yt_logger.LOGGER = logging.getLogger()
        yt_logger.LOGGER.setLevel(logging.DEBUG)
        if yatest_common.context.test_stderr:
            yt_logger.LOGGER.addHandler(logging.StreamHandler())
        yt_logger.set_formatter(yt_logger.BASIC_FORMATTER)

    with open(prepared_path, "w"):
        pass

    return bin_dir


# Absolute paths to binaries must be provided for the shutil.copy.
def collect_cores(pids, working_directory, binaries, logger=None):
    cores_path = os.path.join(working_directory, "cores")
    if not os.path.isdir(cores_path):
        os.makedirs(cores_path)

    has_core_files = False
    for pid in pids:
        core_file = yatest_common.cores.recover_core_dump_file(
            # Temporarily collect all cores since problem with core file names.
            # yatest_common.binary_path("yp/server/master/bin/yp-master"),
            "*",
            # Process working directory.
            working_directory,
            pid)
        if core_file is not None and not any(os.path.basename(binary) in core_file for binary in binaries):
            core_file = None

        if core_file is not None:
            if logger is not None:
                logger.info("Core file found: " + core_file)
            try:
                core_name = os.path.basename(core_file)
                destination_path = os.path.join(cores_path, core_name) + ".gz"
                with open(core_file, "rb") as fin:
                    with gzip.open(destination_path, "wb") as fout:
                        shutil.copyfileobj(fin, fout)
            except IOError:
                # Ignore errors (it can happen for foreign cores).
                pass
            has_core_files = True

    if not has_core_files:
        if logger is not None:
            logger.debug(
                "No core files found (working_directory: %s, pids: %s)",
                working_directory,
                str(pids))
    else:
        # Save binaries.
        for binary in binaries:
            shutil.copy(binary, cores_path)

    return has_core_files


def save_sandbox(sandbox_path, output_subpath):
    if yatest_common is None:
        return

    output_path = os.path.join(yatest_common.output_path(), output_subpath)
    if output_path == sandbox_path:
        return

    if os.environ.get("YT_OUTPUT") is not None and sandbox_path.startswith(os.environ.get("YT_OUTPUT")):
        return

    # Do not copy sandbox if it stored in output ram drive and consistent with output_subpath.
    if yatest_common.output_ram_drive_path() is not None and \
            sandbox_path.startswith(yatest_common.output_ram_drive_path()) and \
            sandbox_path.strip("/").endswith(output_subpath.strip("/")):
        return

    output_path_dir = os.path.dirname(output_path)
    if not os.path.exists(output_path_dir):
        os.makedirs(output_path_dir)
    try:
        os.rename(sandbox_path, output_path)
        return
    except Exception:
        pass
    sudo_move(sandbox_path, output_path_dir)


def get_gdb_path():
    if yatest_common is None:
        return "gdb"
    else:
        return yatest_common.gdb_path()


def remove_runtime_data(working_directory):
    runtime_data_paths = []
    for root, dirs, files in os.walk(working_directory):
        if os.path.basename(root) == "runtime_data":
            runtime_data_paths.append(os.path.join(working_directory, root))

    yt_logger.info("Removing runtime data (paths: {})".format(", ".join(runtime_data_paths)))

    for path in runtime_data_paths:
        failed = False
        try:
            shutil.rmtree(path, ignore_errors=True)
        except IOError:
            yt_logger.exception("Failed to remove {} without sudo".format(path))
            failed = True

        if failed:
            try:
                sudo_rmtree(path)
            except subprocess.CalledProcessError:
                yt_logger.exception("Failed to remove {} with sudo".format(path))
