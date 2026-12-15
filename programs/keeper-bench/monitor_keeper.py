#!/usr/bin/env python3

import argparse
import csv
import socket
import subprocess
import sys
import threading
import time
from datetime import datetime


METRICS = (
    "zk_server_state",
    "zk_avg_latency",
    "zk_max_latency",
    "zk_packets_received",
    "zk_packets_sent",
    "zk_num_alive_connections",
    "zk_outstanding_requests",
    "zk_znode_count",
    "zk_in_snapshot",
    "zk_avg_log_replication_batch_size",
    "zk_max_log_replication_batch_size",
    "zk_cnt_log_replication_batch_size",
    "zk_sum_log_replication_batch_size",
    "zk_p99_push_request_queue_time_ms",
    "zk_p50_readlatency",
    "zk_p90_readlatency",
    "zk_p99_readlatency",
    "zk_p999_readlatency",
    "zk_cnt_readlatency",
    "zk_sum_readlatency",
    "zk_p50_updatelatency",
    "zk_p90_updatelatency",
    "zk_p99_updatelatency",
    "zk_p999_updatelatency",
    "zk_cnt_updatelatency",
    "zk_sum_updatelatency",
    "zk_snap_count",
    "zk_snap_time_ms",
    "zk_snap_blocking_time_ms",
)


SNAPSHOT_COMPLETION_TIMEOUT = 300.0
SNAPSHOT_CHECK_INTERVAL = 1.0
SNAPSHOT_TRIGGER_POLL_INTERVAL = 0.05


def send_four_letter(host, port, command, timeout=5):
    with socket.create_connection((host, port), timeout=timeout) as connection:
        connection.sendall(command.encode("ascii"))
        connection.shutdown(socket.SHUT_WR)
        chunks = []
        while True:
            chunk = connection.recv(65536)
            if not chunk:
                break
            chunks.append(chunk)
    return b"".join(chunks).decode("utf-8", errors="replace")


def read_metrics(host, port):
    response = send_four_letter(host, port, "mntr")
    values = {}
    for line in response.splitlines():
        fields = line.split("\t", 1)
        if len(fields) == 2:
            values[fields[0]] = fields[1]
    if "zk_server_state" not in values:
        raise RuntimeError(f"Invalid mntr response: {response.strip() or 'empty response'}")
    return values


def trigger_snapshot(host, port, result):
    started = time.monotonic()
    try:
        response = send_four_letter(host, port, "csnp", timeout=120).strip()
        if not response.isdigit():
            raise RuntimeError(f"Snapshot request failed: {response or 'empty response'}")
        result["response"] = response
    except Exception as exception:
        result["error"] = repr(exception)
    finally:
        result["duration_seconds"] = time.monotonic() - started


def parse_server(value):
    host, port = value.rsplit(":", 1)
    # IPv6 endpoints arrive bracketed ([::1]:2181); sockets need the bare literal
    return host.strip("[]"), int(port)


def endpoints_match(first, second):
    first_host, first_port = parse_server(first)
    second_host, second_port = parse_server(second)
    if first_port != second_port:
        return False
    if first_host.lower() == second_host.lower():
        return True
    try:
        first_addresses = {
            info[4][0] for info in socket.getaddrinfo(first_host, first_port, type=socket.SOCK_STREAM)
        }
        second_addresses = {
            info[4][0] for info in socket.getaddrinfo(second_host, second_port, type=socket.SOCK_STREAM)
        }
        return bool(first_addresses & second_addresses)
    except OSError:
        return False


def sample_row(endpoint, host, port, started, metrics, error):
    return {
        "timestamp": datetime.now().astimezone().isoformat(timespec="milliseconds"),
        "elapsed_seconds": f"{time.monotonic() - started:.3f}",
        "host": endpoint,
        "error": error,
        **{metric: metrics.get(metric, "") for metric in METRICS},
    }


def snapshot_completion_status(host, port, requested_index):
    """Return (completed, error) using lgif only; independent of mntr availability."""
    try:
        # A counter increment may belong to an automatic snapshot. Verify the
        # index returned by csnp on the same endpoint, even after demotion.
        log_info = dict(
            line.split("\t", 1) for line in send_four_letter(host, port, "lgif").splitlines() if "\t" in line
        )
        return int(log_info["last_snapshot_idx"]) >= requested_index, ""
    except Exception as exception:
        return False, repr(exception)


def wait_for_snapshot_completion(writer, output, endpoint, host, port, requested_index, started, deadline=None):
    deadline = time.monotonic() + SNAPSHOT_COMPLETION_TIMEOUT if deadline is None else deadline
    while True:
        completed, completion_error = snapshot_completion_status(host, port, requested_index)
        try:
            metrics = read_metrics(host, port)
            error = ""
        except Exception as exception:
            metrics = {}
            error = repr(exception)
        writer.writerow(sample_row(endpoint, host, port, started, metrics, error))
        output.flush()
        if completed:
            return
        if time.monotonic() >= deadline:
            raise TimeoutError(
                f"Snapshot index {requested_index} on {endpoint} did not complete within "
                f"{SNAPSHOT_COMPLETION_TIMEOUT:.0f} seconds; last error: {completion_error or error or 'none'}"
            )
        time.sleep(1.0)


def monitor(args, stop_event=None):
    if args.interval <= 0:
        raise ValueError("--interval must be positive")
    if args.duration <= 0:
        raise ValueError("--duration must be positive")
    snapshot_at = args.snapshot_at
    if snapshot_at is not None:
        if snapshot_at < 0:
            snapshot_at = None
        elif snapshot_at >= args.duration:
            raise ValueError("--snapshot-at must be less than --duration")

    servers = [(value, *parse_server(value)) for value in args.servers]
    snapshot_server = args.snapshot_server
    if snapshot_server:
        monitored = next(
            (value for value, _, _ in servers if endpoints_match(value, snapshot_server)), None
        )
        if monitored is not None:
            snapshot_server = monitored
        else:
            servers.append((snapshot_server, *parse_server(snapshot_server)))
    if args.reset_stats:
        for endpoint, host, port in servers:
            response = send_four_letter(host, port, "srst")
            if not response.strip():
                raise RuntimeError(f"Stat reset failed on {endpoint}: srst is not enabled")

    fieldnames = ["timestamp", "elapsed_seconds", "host", "error", *METRICS]
    started = time.monotonic()
    next_sample = started
    snapshot_thread = None
    snapshot_endpoint = None
    snapshot_host = None
    snapshot_port = None
    snapshot_requested_at = None
    snapshot_verified = False
    next_snapshot_check = None
    snapshot_result = {}
    last_samples = []

    with open(args.output, "w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=fieldnames)
        writer.writeheader()

        while True:
            now = time.monotonic()
            elapsed = now - started
            if elapsed >= args.duration or (stop_event is not None and stop_event.is_set()):
                break

            if now >= next_sample:
                samples = []
                for endpoint, host, port in servers:
                    metrics = {}
                    error = ""
                    try:
                        metrics = read_metrics(host, port)
                    except Exception as exception:
                        error = repr(exception)
                    samples.append(sample_row(endpoint, host, port, started, metrics, error))

                writer.writerows(samples)
                output.flush()
                last_samples = samples
                next_sample += args.interval
                now = time.monotonic()
                if next_sample <= now:
                    # Skip missed intervals instead of emitting a catch-up burst of samples.
                    next_sample = now + args.interval

            elapsed = time.monotonic() - started
            if snapshot_at is not None and snapshot_thread is None and elapsed >= snapshot_at:
                if snapshot_server:
                    snapshot_endpoint = snapshot_server
                else:
                    leader = next(
                        (row for row in last_samples if row.get("zk_server_state") in ("leader", "standalone")), None
                    )
                    if leader is not None:
                        snapshot_endpoint = leader["host"]
                if snapshot_endpoint is not None:
                    snapshot_host, snapshot_port = parse_server(snapshot_endpoint)
                    snapshot_requested_at = time.monotonic()
                    next_snapshot_check = snapshot_requested_at
                    snapshot_thread = threading.Thread(
                        target=trigger_snapshot,
                        args=(snapshot_host, snapshot_port, snapshot_result),
                        daemon=True,
                    )
                    snapshot_thread.start()

            if snapshot_thread is not None and not snapshot_thread.is_alive() and "error" in snapshot_result:
                raise RuntimeError(snapshot_result["error"])

            if stop_event is not None and stop_event.is_set():
                break

            now_check = time.monotonic()
            if (
                snapshot_thread is not None
                and not snapshot_verified
                and next_snapshot_check is not None
                and now_check >= next_snapshot_check
            ):
                deadline = (
                    snapshot_requested_at + SNAPSHOT_COMPLETION_TIMEOUT
                    if snapshot_requested_at is not None
                    else None
                )
                if snapshot_thread.is_alive():
                    if deadline is not None and now_check >= deadline:
                        raise TimeoutError("Snapshot request did not finish within the snapshot timeout")
                    next_snapshot_check = now_check + SNAPSHOT_TRIGGER_POLL_INTERVAL
                elif "error" in snapshot_result:
                    raise RuntimeError(snapshot_result["error"])
                elif "response" in snapshot_result:
                    requested_index = int(snapshot_result["response"])
                    completed, completion_error = snapshot_completion_status(
                        snapshot_host, snapshot_port, requested_index
                    )
                    if completed:
                        snapshot_verified = True
                        next_snapshot_check = None
                    elif deadline is not None and now_check >= deadline:
                        raise TimeoutError(
                            f"Snapshot index {requested_index} on {snapshot_endpoint} did not complete within "
                            f"{SNAPSHOT_COMPLETION_TIMEOUT:.0f} seconds; last error: {completion_error or 'none'}"
                        )
                    else:
                        next_snapshot_check = now_check + SNAPSHOT_CHECK_INTERVAL
                else:
                    next_snapshot_check = now_check + SNAPSHOT_TRIGGER_POLL_INTERVAL
                if next_snapshot_check is not None and deadline is not None:
                    next_snapshot_check = min(next_snapshot_check, deadline)

            now = time.monotonic()
            elapsed = now - started
            if elapsed >= args.duration or (stop_event is not None and stop_event.is_set()):
                break
            wake_time = next_sample
            end_time = started + args.duration
            if now < end_time < wake_time:
                wake_time = end_time
            if snapshot_at is not None and snapshot_thread is None:
                snapshot_due_time = started + snapshot_at
                if now < snapshot_due_time < wake_time:
                    wake_time = snapshot_due_time
            if (
                snapshot_thread is not None
                and not snapshot_verified
                and next_snapshot_check is not None
                and now < next_snapshot_check < wake_time
            ):
                wake_time = next_snapshot_check
            wait_seconds = max(0.0, wake_time - now)
            if stop_event is None:
                time.sleep(wait_seconds)
            elif stop_event.wait(wait_seconds):
                break

        # csnp only schedules the snapshot; keep sampling until it actually completes
        if snapshot_thread:
            snapshot_thread.join(timeout=130)
            if snapshot_thread.is_alive():
                raise TimeoutError("Snapshot request did not finish within 130 seconds")
            if "error" in snapshot_result:
                raise RuntimeError(snapshot_result["error"])
            if not snapshot_verified:
                requested_at = snapshot_requested_at if snapshot_requested_at is not None else time.monotonic()
                wait_for_snapshot_completion(
                    writer,
                    output,
                    snapshot_endpoint,
                    snapshot_host,
                    snapshot_port,
                    int(snapshot_result["response"]),
                    started,
                    deadline=requested_at + SNAPSHOT_COMPLETION_TIMEOUT,
                )
    if snapshot_thread is None and snapshot_at is not None:
        # A benchmark that ends early (or fails) before the scheduled snapshot is not a
        # monitoring failure; there is simply nothing to verify.
        if stop_event is None or not stop_event.is_set():
            raise RuntimeError("Benchmark ended before the requested snapshot was triggered")


def run_benchmark(args):
    command = args.benchmark_command
    if command and command[0] == "--":
        command = command[1:]
    if not command:
        raise ValueError("benchmark command is empty")

    stop_event = threading.Event()
    monitor_thread = None
    monitor_errors = []
    monitor_failed = threading.Event()

    def record_errors(message=None):
        errors = [repr(exception) for exception in monitor_errors]
        if message:
            errors.append(message)
        args.monitor_errors = errors

    def monitor_target():
        try:
            monitor(args, stop_event)
        except Exception as exception:
            monitor_errors.append(exception)
            monitor_failed.set()
            # A benchmark prints nothing between the start marker and its results, so the
            # read loop below cannot notice a dead monitor until the run ends. Terminate
            # the child to unblock the loop and stop issuing requests.
            if process is not None and process.poll() is None:
                process.terminate()

    benchmark_output = open(args.benchmark_output, "w", encoding="utf-8") if args.benchmark_output else None
    process = None
    monitor_timeout = args.duration + SNAPSHOT_COMPLETION_TIMEOUT + 130
    try:
        try:
            process = subprocess.Popen(
                command,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                bufsize=1,
            )
        except OSError as exception:
            message = f"Failed to start benchmark: {exception!r}"
            print(message, file=sys.stderr)
            args.monitor_errors = [message]
            return 2
        with process.stdout:
            for line in process.stdout:
                sys.stdout.write(line)
                sys.stdout.flush()
                if benchmark_output:
                    benchmark_output.write(line)
                    benchmark_output.flush()
                if monitor_thread is None and args.start_marker in line:
                    monitor_thread = threading.Thread(target=monitor_target, daemon=True)
                    monitor_thread.start()
                if monitor_failed.is_set():
                    if process.poll() is None:
                        process.terminate()
                    break
        try:
            return_code = process.wait(timeout=10 if monitor_failed.is_set() else None)
        except subprocess.TimeoutExpired:
            process.kill()
            return_code = process.wait()
    except BaseException:
        # Never leave the benchmark issuing requests after the wrapper dies
        if process is not None and process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        raise
    finally:
        stop_event.set()
        if benchmark_output:
            benchmark_output.close()

    if monitor_thread:
        monitor_thread.join(timeout=monitor_timeout)
    else:
        message = f"Start marker not found: {args.start_marker!r}"
        print(message, file=sys.stderr)
        record_errors(message)
        return return_code or 2

    if monitor_thread.is_alive():
        message = "Keeper monitor did not finish before its timeout"
        print(message, file=sys.stderr)
        record_errors(message)
        return return_code or 2

    if monitor_errors:
        message = f"Keeper monitor failed: {monitor_errors[0]!r}"
        print(message, file=sys.stderr)
        record_errors(message)
        return 2
    record_errors()
    return return_code


def main():
    parser = argparse.ArgumentParser(description="Sample Keeper metrics while running an optional benchmark command")
    parser.add_argument("--servers", nargs="+", required=True, help="Keeper endpoints in host:port form")
    parser.add_argument("--duration", type=float, required=True, help="Maximum sampling duration in seconds")
    parser.add_argument("--interval", type=float, default=1.0, help="Sampling interval in seconds")
    parser.add_argument("--snapshot-at", type=float, help="Trigger csnp this many seconds after sampling starts")
    parser.add_argument("--snapshot-server", help="Endpoint receiving csnp; defaults to the current leader")
    parser.add_argument("--reset-stats", action="store_true", help="Send srst to every endpoint before sampling")
    parser.add_argument("--output", required=True, help="Output CSV path")
    parser.add_argument("--benchmark-output", help="Optional combined stdout/stderr log for the benchmark")
    parser.add_argument("--start-marker", default="Run benchmark for", help="Output marker that starts metric sampling")
    parser.add_argument("benchmark_command", nargs=argparse.REMAINDER, help="Benchmark command after --")
    args = parser.parse_args()

    if args.interval <= 0:
        parser.error("--interval must be positive")
    if args.duration <= 0:
        parser.error("--duration must be positive")

    if args.benchmark_command:
        return run_benchmark(args)
    monitor(args)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
