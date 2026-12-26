"""Run with system Python containing PuLP and highspy: python3 test_solver_runtime.py."""

import contextlib
import importlib
import io
import pickle
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch


class SolverRuntimeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.directory = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.directory.cleanup)
        root = Path(__file__).resolve().parents[1]
        for source, target in (
            ("placement/ilp_solver.py", "solver.py"),
            ("placement/helpers.py", "placement_helpers.py"),
            ("model/cluster.py", "cluster.py"),
            ("model/host.py", "host.py"),
            ("model/helpers.py", "helpers.py"),
        ):
            shutil.copyfile(root / source, Path(cls.directory.name) / target)
        sys.path.insert(0, cls.directory.name)
        cls.addClassCleanup(sys.path.remove, cls.directory.name)
        cls.solver = importlib.import_module("solver")

    def make_cluster(self, names):
        config = self.solver.ClusterConfig(
            data_centers=[{"yp_cluster": "test", "walle_project": "yp-iss-test-yt-test"}],
            yt_proxy="test",
            antiaffinity={}, host_filter={},
            pod_configurations={name: {
                "vcpu": 1000, "memory": 1024**3, "network": 1024**2,
                "disk_capacity": 1024**3, "yt_role": "yttabnode",
            } for name in names},
        )
        cluster = self.solver.Cluster(config)
        cluster.add_host("host", {
            "yp_cluster": "test",
            "walle_state": "assigned", "walle_status": "ready",
            "cpu_total_vcores": 256, "memory_total_gib": 1024,
            "network_total_bandwidth_mib": 10000, "disk_total_capacity_gib": 10000,
            "disk_total_bandwidth_mib": 10000, "disk_storage_class": "ssd",
        })
        return cluster

    def test_main_accepts_hosts_without_legacy_cluster_state(self):
        cluster = self.make_cluster(["node"])
        for name in ("removed_counts", "pods_to_remove", "pods_to_create"):
            assert not hasattr(cluster, name)
        payload = {
            "cluster_dict": {"hosts": {name: host.to_dict()
                                       for name, host in cluster.hosts.items()}},
            "config_dict": cluster.config.to_dict(),
            "pod_counts": {"node": 2},
            "weights": {"node": 0},
            "time_limit_sec": 10,
            "verbose": False,
        }
        with tempfile.TemporaryDirectory() as directory:
            input_path = Path(directory) / "input.pkl"
            output_path = Path(directory) / "output.pkl"
            input_path.write_bytes(pickle.dumps(payload))
            with patch.object(sys, "argv", ["solver.py", str(input_path), str(output_path)]):
                self.solver.main()
            success, extras, placement, gap = pickle.loads(output_path.read_bytes())
        self.assertTrue(success)
        self.assertEqual(extras, {"node": 0})
        self.assertEqual(len(placement["host"]["node"]), 2)

    def test_warm_start_satisfies_model(self):
        original = self.solver._HiGHSMIPStart.callSolver
        for extras, weights, expected in (
            ({"rare": 0, "common": 128}, {"rare": 1, "common": 1325}, 129 * 1326 / 1325),
            ({"rare": 2, "common": 5}, {"rare": 2, "common": 3}, 7.5),
            ({"rare": 0, "common": 128}, {"rare": 1, "common": 1}, 2),
            ({"rare": 0, "common": 128}, {"rare": 1, "common": 0}, None),
            ({"a": 43, "b": 5, "c": 9, "d": 0, "e": 9, "f": 92, "g": 5},
             {"a": 600, "b": 75, "c": 138, "d": 8, "e": 139, "f": 1290, "g": 78},
             10 * 2328 / 139),
        ):
            for names in (list(extras), list(reversed(extras))):
                with self.subTest(extras=extras, names=names):
                    starts = []

                    def check_start(solver, problem):
                        starts.append(solver._mip_start)
                        if expected is None:
                            self.assertEqual(solver._mip_start, {})
                        else:
                            self.assertAlmostEqual(solver._mip_start["t"], expected)
                            for var in problem.variables():
                                var.varValue = solver._mip_start[var.name]
                            self.assertTrue(problem.valid(1e-6))
                        original(solver, problem)

                    with patch.object(self.solver._HiGHSMIPStart, "callSolver", check_start):
                        result = self.solver.solve_placement_ilp(
                            self.make_cluster(names), dict.fromkeys(names, 1), weights,
                            time_limit_sec=10, verbose=False,
                            greedy_placement={name: {"host": [None] * (1 + extras[name])}
                                              for name in names},
                        )
                    self.assertEqual(len(starts), 1)
                    self.assertTrue(result[0])

    def test_multiple_locations_share_capacity(self):
        cluster = self.make_cluster(["node"])
        cluster.config.data_centers.append({
            "yp_cluster": "ext", "walle_project": "project-sam",
        })
        cluster.add_host("sam-host", {
            **cluster.hosts["host"].to_dict(), "walle_project": "project-sam",
            "yp_cluster": "ext",
        })
        restored = self.solver.Cluster.from_dict(cluster.to_dict(), cluster.config)
        self.assertEqual(restored.hosts["sam-host"].data_center, "ext")
        success, extras, placement, gap = self.solver.solve_placement_ilp(
            restored, {"node": 250}, {"node": 0}, time_limit_sec=10, verbose=False,
        )
        self.assertTrue(success)
        self.assertEqual(extras, {"node": 0})
        self.assertEqual(set(placement), {"host", "sam-host"})
        self.assertEqual(sum(len(configs["node"]) for configs in placement.values()), 250)

    def test_proportional_scale_with_rounding_tolerance(self):
        for weights in (
            {"rare": 0.0002, "common": 0.9998},
            {"rare": 0, "common": 1},
            {"rare": 2, "common": 3},
            {"rare": 0, "common": 0},
        ):
            with self.subTest(weights=weights):
                cluster = self.make_cluster(weights)
                if weights["rare"] < 0.001:
                    cluster.config.pod_configurations["rare"]["yt_role"] = "ytrpcproxy"
                    cluster.config.antiaffinity = {"ytrpcproxy": 1}
                objectives = []
                original = self.solver._HiGHSMIPStart.findSolutionValues

                def solve(solver, problem):
                    status = original(solver, problem)
                    objectives.append(self.solver.pulp.value(problem.objective))
                    return status

                with patch.object(self.solver._HiGHSMIPStart, "findSolutionValues", solve):
                    success, extras, placement, gap = self.solver.solve_placement_ilp(
                        cluster, dict.fromkeys(weights, 1), weights,
                        time_limit_sec=10, verbose=False,
                    )
                self.assertTrue(success)
                total = sum(extras.values())
                self.assertEqual(total, 198 if sum(weights.values()) else 0)
                self.assertAlmostEqual(gap, 0)
                expected_scale = min(
                    ((extras[name] + 1) * sum(weights.values()) / weight
                     for name, weight in weights.items() if weight > 0),
                    default=0,
                )
                self.assertAlmostEqual(objectives[0], expected_scale)
                for name, weight in weights.items():
                    placed = sum(len(configs.get(name, [])) for configs in placement.values())
                    self.assertEqual(placed, 1 + extras[name])
                    if weight > 0:
                        target = objectives[0] * weight / sum(weights.values())
                        self.assertGreaterEqual(extras[name] + 1e-6, target - 1)
                    else:
                        self.assertEqual(extras[name], 0)

    def test_solution_status(self):
        pulp = self.solver.pulp
        original = self.solver._HiGHSMIPStart.findSolutionValues
        for solution_status, success in (
            (pulp.LpSolutionOptimal, True),
            (pulp.LpSolutionIntegerFeasible, True),
            (pulp.LpSolutionNoSolutionFound, False),
        ):
            with self.subTest(solution_status=solution_status):
                def find_values(solver, problem):
                    original(solver, problem)
                    return pulp.LpStatusOptimal, solution_status

                output = io.StringIO()
                with patch.object(self.solver._HiGHSMIPStart, "findSolutionValues", find_values):
                    with contextlib.redirect_stdout(output):
                        result = self.solver.solve_placement_ilp(
                            self.make_cluster(["node"]), {"node": 1}, {"node": 1},
                            time_limit_sec=10, verbose=True,
                        )
                self.assertEqual(result[0], success)
                self.assertIn(f"Solution status: {pulp.LpSolution[solution_status]},", output.getvalue())
                if solution_status != pulp.LpSolutionOptimal:
                    self.assertNotIn("Optimal", output.getvalue().split("Solved with HiGHS")[-1])


if __name__ == "__main__":
    unittest.main()
