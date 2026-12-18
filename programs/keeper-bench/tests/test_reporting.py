import csv
import io
import json
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import bench
import monitor_keeper


def sample(second, host="a:2181", role="leader", reads=0, writes=0, snapshots=0, snapshot_ms=0, blocking_ms=0, **extra):
    return {
        "elapsed_seconds": second,
        "host": host,
        "error": "",
        "zk_server_state": role,
        "zk_znode_count": 100,
        "zk_cnt_readlatency": reads,
        "zk_sum_readlatency": reads * 2,
        "zk_cnt_updatelatency": writes,
        "zk_sum_updatelatency": writes * 3,
        "zk_snap_count": snapshots,
        "zk_snap_time_ms": snapshot_ms,
        "zk_snap_blocking_time_ms": blocking_ms,
        **extra,
    }


class ReportingTests(unittest.TestCase):
    def report(self, rows, log="", return_code=1, extra_monitor_errors=None):
        manifest = {
            "profile": "smoke",
            "root_path": "/test",
            "resolved": bench.PROFILES["smoke"],
            "drop_late_requests": False,
            "operation_timeout_ms": 35000,
            "session_timeout_ms": 3600000,
        }
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            (output / "benchmark.log").write_text(log, encoding="utf-8")
            with (output / "keeper-metrics.csv").open("w", newline="", encoding="utf-8") as metrics:
                writer = csv.DictWriter(metrics, fieldnames=["timestamp", "elapsed_seconds", "host", "error", *monitor_keeper.METRICS])
                writer.writeheader()
                writer.writerows(rows)
            bench.generate_report(output, manifest, return_code, extra_monitor_errors=extra_monitor_errors)
            return json.loads((output / "report.json").read_text()), (output / "report.md").read_text()

    def test_subsecond_samples_do_not_multiply_throughput(self):
        rows = [sample(step / 4, reads=step * 25, writes=step * 5) for step in range(9)]
        report, _ = self.report(rows)
        self.assertEqual(report["peak_interval"]["read_qps"], 100)
        self.assertEqual(report["peak_interval"]["write_qps"], 20)

    def test_partial_endpoint_sampling_sums_endpoint_rates(self):
        rows = [sample(0, host=host) for host in ("a:2181", "b:2181", "c:2181")]
        rows += [sample(1, host=host, reads=100) for host in ("a:2181", "b:2181")]
        report, _ = self.report(rows)
        self.assertEqual(report["peak_interval"]["read_qps"], 200)

    def test_unequal_sample_durations_are_weighted_per_endpoint(self):
        rows = [
            sample(0),
            sample(0, host="b:2181"),
            sample(0.1, reads=20),
            sample(0.5, reads=50),
            sample(0.5, host="b:2181", reads=100),
        ]
        report, _ = self.report(rows)
        self.assertEqual(report["peak_interval"]["read_qps"], 300)
        self.assertEqual(report["peak_interval"]["read_average_ms"], 2)

    def test_partial_samples_reset_latency_baseline(self):
        rows = [
            sample(0, reads=10),
            sample(1, reads=20, zk_sum_readlatency=""),
            sample(2, reads=30),
        ]
        report, _ = self.report(rows)
        self.assertIsNone(report["peak_interval"])

    def test_failed_monitor_sample_marks_complete_client_run_incomplete(self):
        log = "\n".join(
            f"Result for {kind} (time unit us) qps:1.0 errors:0 avg:1.0 p50:1.0 p90:1.0 p99:1.0 p999:1.0 cnt:1"
            for kind in ("all", "reads", "writes")
        )
        report, _ = self.report([sample(0, error="timeout")], log, return_code=0)
        self.assertEqual(report["status"], "incomplete")
        self.assertEqual(report["monitor_errors"], {"a:2181": "timeout"})

    def test_offered_and_issued_rates_are_distinct(self):
        log = "Offered requests qps:45000.0 issued:44001 issued_qps:44000.7 target_qps:45000 drop_late_requests:true dropped_slots:999 max_schedule_lag_us:1000"
        report, markdown = self.report([], log)
        self.assertEqual(report["offered"]["qps"], 45000)
        self.assertEqual(report["offered"]["issued_qps"], 44000.7)
        self.assertIn("- Issued QPS: 44,000.7", markdown)

    def test_partial_sample_keeps_snapshot_and_znode_accounting(self):
        rows = [
            sample(0, snapshots=10, snapshot_ms=1000, blocking_ms=50),
            sample(1, zk_in_snapshot=1, zk_znode_count=150, snapshots=11, snapshot_ms=1200,
                   blocking_ms=60, zk_sum_readlatency=""),
            sample(2, role="standalone", zk_znode_count=160),
        ]
        report, _ = self.report(rows)
        self.assertEqual(report["status"], "failed (rc=1)")
        self.assertEqual(report["monitor_errors"], {"a:2181": "partial metrics sample"})
        self.assertEqual(report["snapshot_count"], 1)
        self.assertEqual(report["snapshot_time_ms"], 200)
        self.assertEqual(report["snapshot_start_second"], 1)
        self.assertEqual(report["last_znode_count"], 160)

    def test_partial_sample_missing_znode_count_does_not_reset_growth(self):
        rows = [
            sample(0, role="standalone", zk_znode_count=100),
            sample(1, role="standalone", zk_znode_count="", zk_sum_readlatency=""),
            sample(2, role="standalone", zk_znode_count=120),
        ]
        report, _ = self.report(rows)
        self.assertEqual(report["first_znode_count"], 100)
        self.assertEqual(report["last_znode_count"], 120)
        self.assertEqual(report["monitor_errors"], {"a:2181": "partial metrics sample"})

    def test_failed_run_has_unavailable_measurements(self):
        report, markdown = self.report([])
        self.assertEqual(report["status"], "failed (rc=1)")
        self.assertIsNone(report["benchmark"]["all"])
        for label in ("Completed QPS", "Average latency", "P99 latency", "P99.9 latency", "Errors"):
            self.assertIn(f"- {label}: N/A", markdown)

    def test_missing_final_statistics_marks_successful_exit_incomplete(self):
        report, _ = self.report([], return_code=0)
        self.assertEqual(report["status"], "incomplete")

    def test_real_zero_measurements_are_preserved(self):
        log = "\n".join(
            f"Result for {kind} (time unit us) qps:0.0 errors:0 avg:0.0 p50:0.0 p90:0.0 p99:0.0 p999:0.0 cnt:0"
            for kind in ("all", "reads", "writes")
        )
        report, markdown = self.report([sample(0)], log, return_code=0)
        self.assertEqual(report["status"], "complete")
        self.assertEqual(report["benchmark"]["all"]["errors"], 0)
        self.assertIn("- Errors: 0", markdown)
        self.assertIn("- Average latency: 0.000 ms", markdown)

    def test_missing_logs_and_metrics_still_produce_report(self):
        manifest = {
            "profile": "smoke",
            "root_path": "/test",
            "resolved": bench.PROFILES["smoke"],
            "drop_late_requests": False,
            "operation_timeout_ms": 35000,
            "session_timeout_ms": 3600000,
        }
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            bench.generate_report(output, manifest, 127)
            report = json.loads((output / "report.json").read_text())
            self.assertEqual(report["status"], "failed (rc=127)")
            self.assertTrue((output / "report.md").exists())

    def test_no_keeper_samples_marks_successful_run_incomplete(self):
        log = "\n".join(
            f"Result for {kind} (time unit us) qps:1.0 errors:0 avg:1.0 p50:1.0 p90:1.0 p99:1.0 p999:1.0 cnt:1"
            for kind in ("all", "reads", "writes")
        )
        report, _ = self.report([], log, return_code=0)
        self.assertEqual(report["status"], "incomplete")

    def test_malformed_metrics_row_is_reported_not_raised(self):
        bad_row = {"timestamp": "", "elapsed_seconds": "not-a-number", "host": "a:2181", "error": ""}
        report, _ = self.report([sample(0), bad_row], return_code=0)
        self.assertIn("invalid metrics row", report["monitor_errors"]["metrics"])
        self.assertEqual(report["status"], "incomplete")

    def test_extra_monitor_errors_are_included_in_report(self):
        report, _ = self.report([sample(0)], return_code=2, extra_monitor_errors=["Keeper monitor failed: boom"])
        self.assertIn("boom", report["monitor_errors"]["monitor"])
        self.assertEqual(report["status"], "failed (rc=2)")

    def test_snapshot_completion_after_demotion_is_counted(self):
        report, _ = self.report([
            sample(0, snapshots=10, snapshot_ms=1000, blocking_ms=50),
            sample(1, zk_in_snapshot=1, snapshots=10, snapshot_ms=1000, blocking_ms=50),
            sample(2, role="follower", snapshots=11, snapshot_ms=1200, blocking_ms=60),
        ])
        self.assertEqual(report["snapshot_count"], 1)
        self.assertEqual(report["snapshot_time_ms"], 200)
        self.assertEqual(report["snapshot_blocking_ms"], 10)

    def test_snapshot_totals_accumulate_across_leadership_changes(self):
        report, _ = self.report([
            sample(0, snapshots=10, snapshot_ms=1000, blocking_ms=50),
            sample(0, host="b:2181", role="follower", snapshots=30, snapshot_ms=3000, blocking_ms=150),
            sample(1, snapshots=11, snapshot_ms=1200, blocking_ms=60),
            sample(1, host="b:2181", snapshots=30, snapshot_ms=3000, blocking_ms=150),
            sample(2, host="b:2181", snapshots=31, snapshot_ms=3400, blocking_ms=170),
        ])
        self.assertEqual(report["snapshot_count"], 2)
        self.assertEqual(report["snapshot_time_ms"], 600)
        self.assertEqual(report["snapshot_blocking_ms"], 30)

    def test_snapshot_counters_reset_without_losing_later_completions(self):
        report, _ = self.report([
            sample(0, snapshots=10, snapshot_ms=1000, blocking_ms=50),
            sample(1, snapshots=11, snapshot_ms=1200, blocking_ms=60),
            sample(2),
            sample(3, snapshots=1, snapshot_ms=300, blocking_ms=15),
        ])
        self.assertEqual(report["snapshot_count"], 2)
        self.assertEqual(report["snapshot_time_ms"], 500)
        self.assertEqual(report["snapshot_blocking_ms"], 25)

    def test_standalone_snapshot_and_znode_growth(self):
        report, _ = self.report([
            sample(0, role="standalone"),
            sample(1, role="standalone", snapshots=1, zk_znode_count=120),
        ])
        self.assertEqual(report["snapshot_count"], 1)
        self.assertEqual(report["first_znode_count"], 100)
        self.assertEqual(report["last_znode_count"], 120)


class BenchmarkProcessTests(unittest.TestCase):
    def run_benchmark(self, monitor):
        with patch.object(monitor_keeper, "monitor", monitor):
            return monitor_keeper.run_benchmark(SimpleNamespace(
                benchmark_command=[
                    sys.executable, "-u", "-c",
                    "import time\nprint('Run benchmark for 60 seconds')\n"
                "for _ in range(60):\n    print('progress')\n    time.sleep(1)",
                ],
                start_marker="Run benchmark for",
                benchmark_output=None,
                duration=60,
            ))

    def test_monitor_failure_stops_running_benchmark(self):
        def fail_monitor(*args):
            raise RuntimeError("metrics unavailable")

        self.assertNotEqual(self.run_benchmark(fail_monitor), 0)

    def test_monitor_failure_stops_benchmark_without_more_output(self):
        real_popen = monitor_keeper.subprocess.Popen
        processes = []

        def recording_popen(*args, **kwargs):
            process = real_popen(*args, **kwargs)
            processes.append(process)
            return process

        def fail_monitor(*args):
            raise RuntimeError("metrics unavailable")

        args = SimpleNamespace(
            benchmark_command=[sys.executable, "-u", "-c", "import time\nprint('Run benchmark for')\ntime.sleep(60)"],
            start_marker="Run benchmark for", benchmark_output=None, duration=60,
        )
        with patch.object(monitor_keeper, "monitor", fail_monitor), patch.object(
            monitor_keeper.subprocess, "Popen", side_effect=recording_popen
        ):
            started = time.monotonic()
            return_code = monitor_keeper.run_benchmark(args)
            elapsed = time.monotonic() - started
        self.assertNotEqual(return_code, 0)
        self.assertEqual(len(processes), 1)
        self.assertIsNotNone(processes[0].poll())
        self.assertTrue(args.monitor_errors)
        # The child sleeps for 60s without printing; a failed monitor must not wait for it.
        self.assertLess(elapsed, 15)

    def test_monitor_normal_completion_does_not_stop_benchmark(self):
        def finished_monitor(*args):
            return None

        args = SimpleNamespace(
            benchmark_command=[
                sys.executable, "-u", "-c",
                "import time\nprint('Run benchmark for 60 seconds')\ntime.sleep(0.2)\nprint('done')",
            ],
            start_marker="Run benchmark for", benchmark_output=None, duration=60,
        )
        with patch.object(monitor_keeper, "monitor", finished_monitor):
            return_code = monitor_keeper.run_benchmark(args)
        self.assertEqual(return_code, 0)
        self.assertEqual(args.monitor_errors, [])

    def test_monitor_timeout_fails(self):
        monitor_thread = unittest.mock.Mock()
        monitor_thread.is_alive.return_value = True
        args = SimpleNamespace(benchmark_command=["benchmark"], start_marker="Run benchmark for", benchmark_output=None, duration=60)
        with patch.object(monitor_keeper.subprocess, "Popen") as popen, patch.object(
            monitor_keeper.threading, "Thread", return_value=monitor_thread
        ):
            popen.return_value.stdout = io.StringIO("Run benchmark for 60 seconds\n")
            popen.return_value.poll.return_value = 0
            popen.return_value.wait.return_value = 0
            self.assertEqual(monitor_keeper.run_benchmark(args), 2)


class SnapshotMonitorTests(unittest.TestCase):
    @patch.object(monitor_keeper, "send_four_letter", return_value="mntr is not whitelisted")
    def test_invalid_metrics_response_is_an_error(self, command):
        with self.assertRaises(RuntimeError):
            monitor_keeper.read_metrics("a", 2181)

    def wait_for_completion(self):
        output = io.StringIO()
        writer = csv.DictWriter(output, fieldnames=["timestamp", "elapsed_seconds", "host", "error", *monitor_keeper.METRICS])
        monitor_keeper.wait_for_snapshot_completion(writer, output, "a:2181", "a", 2181, 200, 0)
        return output.getvalue()

    @patch.object(monitor_keeper.time, "sleep")
    @patch.object(monitor_keeper, "send_four_letter")
    @patch.object(monitor_keeper, "read_metrics")
    def test_unrelated_snapshot_does_not_complete_requested_index(self, metrics, command, sleep):
        metrics.return_value = {"zk_snap_count": "201", "zk_server_state": "follower"}
        command.side_effect = ["last_snapshot_idx\t199\n", "last_snapshot_idx\t200\n"]
        self.wait_for_completion()
        self.assertEqual(command.call_count, 2)
        command.assert_called_with("a", 2181, "lgif")
        sleep.assert_called_once()

    @patch.object(monitor_keeper.time, "sleep")
    @patch.object(monitor_keeper, "send_four_letter")
    @patch.object(monitor_keeper, "read_metrics")
    def test_failed_completion_read_is_retried(self, metrics, command, sleep):
        metrics.return_value = {"zk_snap_count": "201"}
        command.side_effect = [OSError("unavailable"), "last_snapshot_idx\t201\n"]
        self.wait_for_completion()
        self.assertEqual(command.call_count, 2)

    @patch.object(monitor_keeper, "SNAPSHOT_COMPLETION_TIMEOUT", 0)
    @patch.object(monitor_keeper, "send_four_letter", return_value="lgif is not whitelisted")
    @patch.object(monitor_keeper, "read_metrics", return_value={"zk_snap_count": "201"})
    def test_unverifiable_completion_is_an_explicit_failure(self, metrics, command):
        with self.assertRaises(TimeoutError):
            self.wait_for_completion()

    @patch.object(monitor_keeper, "wait_for_snapshot_completion")
    @patch.object(monitor_keeper, "send_four_letter", return_value="200")
    @patch.object(monitor_keeper, "read_metrics")
    def test_snapshot_waits_for_a_successful_leader_sample(self, metrics, command, wait):
        stop_event = threading.Event()
        metrics.side_effect = [
            OSError("temporarily unavailable"),
            {"zk_server_state": "standalone"},
        ]

        def schedule_snapshot(*args, **kwargs):
            stop_event.set()
            return "200"

        command.side_effect = schedule_snapshot
        with tempfile.TemporaryDirectory() as directory:
            args = SimpleNamespace(
                servers=["a:2181"], reset_stats=False, duration=1, interval=0.01,
                snapshot_at=0, snapshot_server=None, output=str(Path(directory) / "metrics.csv"),
            )
            monitor_keeper.monitor(args, stop_event)
        wait.assert_called_once()
        self.assertEqual(wait.call_args.args[5], 200)

    @patch.object(monitor_keeper, "wait_for_snapshot_completion")
    @patch.object(monitor_keeper, "send_four_letter", return_value="200")
    @patch.object(monitor_keeper, "read_metrics")
    def test_failed_extra_baseline_read_cannot_skip_completion(self, metrics, command, wait):
        # The old implementation made an extra baseline read, swallowed its failure,
        # scheduled csnp, and then skipped the completion waiter entirely.
        metrics.side_effect = [{"zk_server_state": "standalone"}, OSError("baseline unavailable")]
        stop_event = threading.Event()

        def schedule_snapshot(*args, **kwargs):
            stop_event.set()
            return "200"

        command.side_effect = schedule_snapshot
        with tempfile.TemporaryDirectory() as directory:
            args = SimpleNamespace(
                servers=["a:2181"], reset_stats=False, duration=1, interval=1,
                snapshot_at=0, snapshot_server=None, output=str(Path(directory) / "metrics.csv"),
            )
            monitor_keeper.monitor(args, stop_event)
        wait.assert_called_once()
        self.assertEqual(wait.call_args.args[5], 200)

    def test_snapshot_at_must_be_less_than_duration(self):
        args = SimpleNamespace(
            servers=["a:2181"], reset_stats=False, duration=5, interval=1,
            snapshot_at=5, snapshot_server=None, output="unused.csv",
        )
        with self.assertRaises(ValueError):
            monitor_keeper.monitor(args)

    def test_non_positive_interval_rejected(self):
        for interval in (0, -1):
            args = SimpleNamespace(
                servers=["a:2181"], reset_stats=False, duration=5, interval=interval,
                snapshot_at=None, snapshot_server=None, output="unused.csv",
            )
            with self.assertRaises(ValueError):
                monitor_keeper.monitor(args)

    def test_non_positive_duration_rejected(self):
        args = SimpleNamespace(
            servers=["a:2181"], reset_stats=False, duration=0, interval=1,
            snapshot_at=None, snapshot_server=None, output="unused.csv",
        )
        with self.assertRaises(ValueError):
            monitor_keeper.monitor(args)

    def test_negative_snapshot_at_disables_snapshot(self):
        with patch.object(monitor_keeper, "trigger_snapshot") as trigger, \
             patch.object(monitor_keeper, "read_metrics", return_value={"zk_server_state": "standalone"}):
            with tempfile.TemporaryDirectory() as directory:
                args = SimpleNamespace(
                    servers=["a:2181"], reset_stats=False, duration=0.05, interval=0.01,
                    snapshot_at=-1, snapshot_server=None, output=str(Path(directory) / "m.csv"),
                )
                monitor_keeper.monitor(args)
        trigger.assert_not_called()

    @patch.object(monitor_keeper, "send_four_letter", return_value="")
    def test_srst_failure_is_reported(self, command):
        args = SimpleNamespace(
            servers=["a:2181"], reset_stats=True, duration=5, interval=1,
            snapshot_at=None, snapshot_server=None, output="unused.csv",
        )
        with self.assertRaises(RuntimeError):
            monitor_keeper.monitor(args)

    @patch.object(monitor_keeper, "SNAPSHOT_COMPLETION_TIMEOUT", 0.2)
    @patch.object(monitor_keeper, "SNAPSHOT_CHECK_INTERVAL", 0.05)
    @patch.object(monitor_keeper, "send_four_letter", return_value="last_snapshot_idx\t1\n")
    @patch.object(monitor_keeper, "trigger_snapshot")
    @patch.object(monitor_keeper, "read_metrics", return_value={"zk_server_state": "standalone"})
    def test_snapshot_timeout_enforced_with_coarse_interval(self, metrics, trigger, command):
        def fake_trigger(host, port, result):
            result["response"] = "2"

        trigger.side_effect = fake_trigger
        with tempfile.TemporaryDirectory() as directory:
            args = SimpleNamespace(
                servers=["a:2181"], reset_stats=False, duration=5, interval=10,
                snapshot_at=0, snapshot_server=None, output=str(Path(directory) / "m.csv"),
            )
            started = time.monotonic()
            with self.assertRaises(TimeoutError):
                monitor_keeper.monitor(args)
            elapsed = time.monotonic() - started
        self.assertLess(elapsed, 1.0)

    def test_cli_rejects_non_positive_interval(self):
        with patch.object(
            sys, "argv",
            ["monitor_keeper.py", "--servers", "a:2181", "--duration", "5", "--interval", "0", "--output", "unused.csv"],
        ), self.assertRaises(SystemExit) as context:
            monitor_keeper.main()
        self.assertEqual(context.exception.code, 2)

    @patch.object(monitor_keeper, "wait_for_snapshot_completion")
    @patch.object(monitor_keeper, "trigger_snapshot")
    @patch.object(monitor_keeper, "read_metrics", return_value={"zk_server_state": "standalone"})
    def test_coarse_interval_still_triggers_snapshot(self, metrics, trigger, wait):
        stop_event = threading.Event()

        def fake_trigger(host, port, result):
            result["response"] = "2"
            stop_event.set()

        trigger.side_effect = fake_trigger
        with tempfile.TemporaryDirectory() as directory:
            args = SimpleNamespace(
                servers=["a:2181"], reset_stats=False, duration=0.15, interval=1.0,
                snapshot_at=0.05, snapshot_server=None, output=str(Path(directory) / "m.csv"),
            )
            monitor_keeper.monitor(args, stop_event)
        trigger.assert_called_once()
        wait.assert_called_once()

    @patch.object(monitor_keeper.time, "sleep")
    @patch.object(monitor_keeper, "send_four_letter", return_value="last_snapshot_idx\t1\n")
    @patch.object(monitor_keeper, "read_metrics", return_value={"zk_snap_count": "2"})
    def test_snapshot_deadline_counts_from_trigger_not_benchmark_exit(self, metrics, command, sleep):
        output = io.StringIO()
        writer = csv.DictWriter(output, fieldnames=["timestamp", "elapsed_seconds", "host", "error", *monitor_keeper.METRICS])
        with self.assertRaises(TimeoutError):
            monitor_keeper.wait_for_snapshot_completion(
                writer, output, "a:2181", "a", 2181, 2, 0, deadline=time.monotonic() - 1
            )
        sleep.assert_not_called()

    @patch.object(monitor_keeper.time, "sleep")
    @patch.object(monitor_keeper, "send_four_letter", return_value="last_snapshot_idx\t201\n")
    @patch.object(monitor_keeper, "read_metrics", side_effect=OSError("mntr unavailable"))
    def test_completed_snapshot_succeeds_when_mntr_fails(self, metrics, command, sleep):
        output = io.StringIO()
        writer = csv.DictWriter(output, fieldnames=["timestamp", "elapsed_seconds", "host", "error", *monitor_keeper.METRICS])
        monitor_keeper.wait_for_snapshot_completion(writer, output, "a:2181", "a", 2181, 200, 0)
        sleep.assert_not_called()

    @patch.object(monitor_keeper, "wait_for_snapshot_completion")
    @patch.object(monitor_keeper, "send_four_letter", return_value="last_snapshot_idx\t5\n")
    @patch.object(monitor_keeper, "trigger_snapshot")
    @patch.object(monitor_keeper, "read_metrics", return_value={"zk_server_state": "standalone"})
    def test_snapshot_verified_as_soon_as_trigger_returns(self, metrics, trigger, command, wait):
        def fake_trigger(host, port, result):
            result["response"] = "5"

        trigger.side_effect = fake_trigger
        with tempfile.TemporaryDirectory() as directory:
            args = SimpleNamespace(
                servers=["a:2181"], reset_stats=False, duration=0.2, interval=0.01,
                snapshot_at=0, snapshot_server=None, output=str(Path(directory) / "m.csv"),
            )
            monitor_keeper.monitor(args)
        wait.assert_not_called()
        self.assertEqual(command.call_count, 1)

    @patch.object(monitor_keeper, "SNAPSHOT_COMPLETION_TIMEOUT", 0)
    @patch.object(monitor_keeper, "send_four_letter", return_value="last_snapshot_idx\t1\n")
    @patch.object(monitor_keeper, "trigger_snapshot")
    @patch.object(monitor_keeper, "read_metrics", return_value={"zk_server_state": "standalone"})
    def test_snapshot_completion_deadline_enforced_during_benchmark(self, metrics, trigger, command):
        def fake_trigger(host, port, result):
            result["response"] = "2"

        trigger.side_effect = fake_trigger
        with tempfile.TemporaryDirectory() as directory:
            args = SimpleNamespace(
                servers=["a:2181"], reset_stats=False, duration=10, interval=0.01,
                snapshot_at=0, snapshot_server=None, output=str(Path(directory) / "m.csv"),
            )
            with self.assertRaises(TimeoutError):
                monitor_keeper.monitor(args)

    @patch.object(monitor_keeper, "wait_for_snapshot_completion")
    @patch.object(monitor_keeper, "trigger_snapshot")
    @patch.object(monitor_keeper, "read_metrics", return_value={"zk_server_state": "standalone"})
    def test_snapshot_failure_is_surfaced_during_sampling(self, metrics, trigger, wait):
        def fail_snapshot(host, port, result):
            result["error"] = "snapshot rejected"

        trigger.side_effect = fail_snapshot
        with tempfile.TemporaryDirectory() as directory:
            args = SimpleNamespace(
                servers=["a:2181"], reset_stats=False, duration=10, interval=0.01,
                snapshot_at=0, snapshot_server=None, output=str(Path(directory) / "m.csv"),
            )
            with self.assertRaises(RuntimeError) as context:
                monitor_keeper.monitor(args)
        self.assertIn("snapshot rejected", str(context.exception))
        wait.assert_not_called()

    @patch.object(monitor_keeper, "wait_for_snapshot_completion")
    @patch.object(monitor_keeper, "trigger_snapshot")
    @patch.object(monitor_keeper, "read_metrics", return_value={"zk_server_state": "standalone"})
    def test_snapshot_server_is_sampled_from_start(self, metrics, trigger, wait):
        stop_event = threading.Event()

        def fake_trigger(host, port, result):
            result["response"] = "200"
            stop_event.set()

        trigger.side_effect = fake_trigger
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "m.csv"
            args = SimpleNamespace(
                servers=["127.0.0.1:2181"], reset_stats=False, duration=5, interval=1,
                snapshot_at=0, snapshot_server="127.0.0.1:2182", output=str(output),
            )
            monitor_keeper.monitor(args, stop_event)
            with output.open(encoding="utf-8") as metrics_file:
                rows = list(csv.DictReader(metrics_file))
        self.assertEqual({row["host"] for row in rows}, {"127.0.0.1:2181", "127.0.0.1:2182"})
        wait.assert_called_once()


class BenchPreflightTests(unittest.TestCase):
    def reject(self, *arguments):
        with patch.object(sys, "argv", ["bench.py", *arguments]), self.assertRaises(SystemExit) as context:
            bench.main()
        self.assertEqual(context.exception.code, 2)

    def test_negative_duration_rejected_before_setup(self):
        self.reject("--profile", "smoke", "--servers", "127.0.0.1:1", "--duration", "-1")

    def test_zero_concurrency_rejected_before_setup(self):
        self.reject("--profile", "production", "--servers", "127.0.0.1:1", "--concurrency", "0")

    def test_snapshot_at_beyond_duration_rejected_before_setup(self):
        self.reject("--profile", "production", "--servers", "127.0.0.1:1", "--snapshot-at", "700")

    def test_invalid_timeout_rejected_before_setup(self):
        self.reject("--profile", "smoke", "--servers", "127.0.0.1:1", "--operation-timeout-ms", "0")

    def test_runner_numeric_bounds_rejected_before_setup(self):
        self.reject("--profile", "smoke", "--servers", "127.0.0.1:1", "--duration", str(2**32))
        self.reject("--profile", "smoke", "--servers", "127.0.0.1:1", "--session-timeout-ms", str(2**31))

    def test_small_multi_size_rejected_before_setup(self):
        self.reject("--profile", "smoke", "--servers", "127.0.0.1:1", "--multi-size", "2")


if __name__ == "__main__":
    unittest.main()
