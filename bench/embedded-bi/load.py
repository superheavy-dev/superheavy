"""Closed-loop load: N concurrent viewers, each on its own connection, loading dashboard tiles back to back."""

import collections
import multiprocessing
import os
import queue
import threading
import time

import psutil

import stats
import targets
import workload

READY_TIMEOUT = 300


def viewer(target, account, schema, viewer_index, viewers, tag, cached, ready, start, deadline, records, failures):
    tenant = workload.viewer_tenant(viewer_index, viewers)
    try:
        session = targets.open_session(target, account, tenant, tag, cached)
    except Exception as error:
        failures.append(("connect", targets.error_code(error)))
        ready.release()
        return
    ready.release()
    start.wait()
    try:
        for tile, sql in workload.requests(viewer_index, viewers, schema, cached, tag):
            if time.time() >= deadline.value:
                break
            began = time.time()
            try:
                _, rows = session.run(sql)
                records.append((time.time(), time.time() - began, tile.name, None, len(rows)))
            except Exception as error:
                records.append((time.time(), time.time() - began, tile.name, targets.error_code(error), 0))
                try:
                    session.close()
                except Exception:
                    pass
                try:
                    session = targets.open_session(target, account, tenant, tag, cached)
                except Exception as reconnect:
                    failures.append(("reconnect", targets.error_code(reconnect)))
                    return
    finally:
        try:
            session.close()
        except Exception:
            pass


def process_main(target, account, schema, indices, viewers, tag, cached, ready_counter, start_event, deadline, out):
    records, failures = [], []
    local_ready = threading.Semaphore(0)
    local_start = threading.Event()
    threads = [
        threading.Thread(
            target=viewer,
            args=(target, account, schema, i, viewers, tag, cached, local_ready, local_start, deadline, records, failures),
            daemon=True,
        )
        for i in indices
    ]
    for thread in threads:
        thread.start()
    for _ in threads:
        local_ready.acquire()
        with ready_counter.get_lock():
            ready_counter.value += 1
    start_event.wait()
    local_start.set()
    for thread in threads:
        thread.join()
    out.put((records, failures))


class Sampler(threading.Thread):
    """Samples CPU and RSS of the server under test and of the load generator once a second."""

    def __init__(self, server_pid, generator_pids):
        super().__init__(daemon=True)
        self.server = psutil.Process(server_pid) if server_pid else None
        self.generators = [psutil.Process(pid) for pid in generator_pids]
        self.samples = []
        self.stopped = threading.Event()

    def server_tree(self):
        return [self.server, *self.server.children(recursive=True)] if self.server else []

    @staticmethod
    def cpu_seconds(processes):
        total = 0.0
        for process in processes:
            try:
                times = process.cpu_times()
                total += times.user + times.system
            except psutil.Error:
                pass
        return total

    def run(self):
        last = time.time()
        last_server = self.cpu_seconds(self.server_tree())
        last_generator = self.cpu_seconds(self.generators)
        while not self.stopped.wait(1.0):
            now = time.time()
            server = self.cpu_seconds(self.server_tree())
            generator = self.cpu_seconds(self.generators)
            rss = 0
            for process in self.server_tree():
                try:
                    rss += process.memory_info().rss
                except psutil.Error:
                    pass
            self.samples.append(
                {
                    "t": now,
                    "server_cores": (server - last_server) / (now - last),
                    "server_rss_mb": rss / 2**20,
                    "generator_cores": (generator - last_generator) / (now - last),
                    "load1": os.getloadavg()[0],
                }
            )
            last, last_server, last_generator = now, server, generator


def run_cell(target, account, schema, viewers, cached, warmup, duration, tag, server_pid=None, processes=8):
    """Runs one cell and returns its summary; the window starts after `warmup` seconds of load."""
    context = multiprocessing.get_context("spawn")
    count = min(processes, viewers)
    ready_counter = context.Value("i", 0)
    start_event = context.Event()
    deadline = context.Value("d", float("inf"))
    out = context.Queue()
    workers = [
        context.Process(
            target=process_main,
            args=(target, account, schema, list(range(p, viewers, count)), viewers, tag, cached, ready_counter, start_event, deadline, out),
        )
        for p in range(count)
    ]
    for worker in workers:
        worker.start()
    waited = time.time()
    while ready_counter.value < viewers:
        if time.time() - waited > READY_TIMEOUT:
            raise SystemExit(f"error: only {ready_counter.value} of {viewers} viewers connected in {READY_TIMEOUT} s")
        time.sleep(0.05)
    connected_in = time.time() - waited
    sampler = Sampler(server_pid, [w.pid for w in workers])
    sampler.start()
    started = time.time()
    window_start = started + warmup
    window_end = window_start + duration
    deadline.value = window_end
    start_event.set()
    records, failures = [], []
    for _ in workers:
        while True:
            try:
                part, failed = out.get(timeout=1)
                break
            except queue.Empty:
                if not any(w.is_alive() for w in workers) and out.empty():
                    raise SystemExit("error: a load process exited without reporting")
        records.extend(part)
        failures.extend(failed)
    for worker in workers:
        worker.join()
    sampler.stopped.set()
    sampler.join()
    window = [s for s in sampler.samples if window_start <= s["t"] <= window_end]
    summary = stats.summarize(records, window_start, window_end)

    def mean(key):
        return sum(s[key] for s in window) / len(window) if window else float("nan")

    summary.update(
        {
            "viewers": viewers,
            "warmup_s": warmup,
            "duration_s": duration,
            "connect_s": connected_in,
            "connect_errors": sum(1 for phase, _ in failures if phase == "connect"),
            "dropped_viewers": sum(1 for phase, _ in failures if phase == "reconnect"),
            "viewer_failure_codes": dict(collections.Counter(code for _, code in failures)),
            "started_at": started,
            "window_start": window_start,
            "window_end": window_end,
            "server_cores_mean": mean("server_cores") if server_pid else None,
            "server_cores_max": max((s["server_cores"] for s in window), default=None) if server_pid else None,
            "server_rss_mb_max": max((s["server_rss_mb"] for s in window), default=None) if server_pid else None,
            "generator_cores_mean": mean("generator_cores"),
            "load1_mean": mean("load1"),
        }
    )
    return summary
