import lib.spec
import lib.runner
from lib.reporter import create_test_run_reporter_config

import yt.yt.experiments.public.new_stress_test.check_runner as check_runner

import yt.wrapper as yt
import yt.yson as yson

import argparse
import logging
import warnings


def main():
    warnings.filterwarnings(action="ignore", message="unclosed", category=ResourceWarning)

    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--preset", type=str)
    parser.add_argument("--mixin-overrides", type=str, nargs="*")
    parser.add_argument("--spec-patch", type=lambda x: yson.loads(x.encode()))
    args = parser.parse_args()

    with open(args.config, "rb") as f:
        config = yson.load(f)

    raw_spec = lib.spec.spec_from_yson(
        args.preset or config["preset"],
        config["mixins"] if args.mixin_overrides is None else args.mixin_overrides,
        config["spec"])
    if args.spec_patch:
        raw_spec = lib.spec.merge_specs(raw_spec, args.spec_patch)

    raw_spec["seed"] = lib.runner.set_seed(raw_spec["seed"])

    spec = None
    for _ in range(100):
        specs = lib.spec.variate_modes(raw_spec)
        if len(specs) != 0:
            assert len(specs) == 1, "Variating specs are not allowed"
            spec = specs[0][0]
            break

    if spec is None:
        raise yt.YtError("Failed to generate spec")

    logging.info("Resulting spec: %s", spec)

    lib.runner.configure_client(yt)

    if "pool" in config:
        yt.config["spec_defaults"]["pool"] = config["pool"]

    def callback(path):
        class MockArgs():
            force = False
        lib.runner.run_with_spec(path, lib.spec.Spec(spec), MockArgs())

    check_runner.run_and_track_success(
        callback,
        config["path"],
        config["timeout"],
        config.get("transaction_title"),
        config.get("failure_expiration_timeout"),
        config.get("success_expiration_timeout", config.get("expiration_timeout")),
        test_run_reporter_config=create_test_run_reporter_config(iterative_config=config, iterative_spec=spec),
    ),


if __name__ == "__main__":
    main()
