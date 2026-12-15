import threading
import time
import importlib
from datetime import datetime

from framework.logger import get_logger, format_error

from pydantic import BaseModel
from typing import Optional, Dict


# =========================
# Scheduling
# =========================
def next_slot(anchor: float, interval: float, slot: int, now: float):
    """Slot index and due time of the run after `slot`, which finished at `now`.

    Slots are due at anchor + k * interval. If the next slot is already due
    (the run overran), run at once, standing in for the latest missed slot,
    so the run after that falls back on the grid. Missed slots are not made up.
    """
    nxt = slot + 1
    due = anchor + nxt * interval
    if due > now:
        return nxt, due
    return max(nxt, int((now - anchor) // interval)), now


def _iso(epoch: Optional[float]):
    if epoch is None:
        return None
    return datetime.fromtimestamp(epoch).astimezone().isoformat(timespec="seconds")


# =========================
# Pipeline Worker
# =========================
class PipelineWorker:
    def __init__(self, name, pipeline, interval: int = 300):
        self.name = name
        self.pipeline = pipeline
        self.interval = interval
        self.thread = None
        self.stop_event = threading.Event()
        self.lock = threading.Lock()
        self.logger = get_logger(name)

        # Timing shown by status(); wall-clock epoch seconds, None until known.
        self.last_run_started = None
        self.last_run_duration_s = None
        self.next_run_at = None
        self.run_in_progress = False

    def start(self, interval: Optional[int] = None):
        with self.lock:
            if self.thread and self.thread.is_alive():
                return f"{self.name} already running"

            # use passed interval or fallback to default
            if interval is not None:
                self.interval = interval

            self.stop_event.clear()

            self.thread = threading.Thread(
                target=self._run_loop,
                daemon=True
            )
            self.thread.start()

        return f"{self.name} started"

    def _run_loop(self):
        # The interval is fixed for the life of this loop: changing it goes
        # through stop -> start (see routes/interval_control.py), which starts
        # a new loop with a new grid.
        interval = self.interval
        self.logger.info(f"Worker started (interval={interval}s)")

        # Runs are due on a fixed grid: anchor, anchor + interval, anchor + 2*interval...
        # Run time is not added to the gap between runs. A run that overruns is
        # followed at once by the next run, which stands in for the latest missed
        # slot; after that the worker goes back to the grid. Runs never overlap.
        anchor = time.monotonic()
        slot = 0

        while not self.stop_event.is_set():
            started = time.monotonic()
            self.last_run_started = time.time()
            self.run_in_progress = True
            self.next_run_at = time.time() + (anchor + (slot + 1) * interval - started)

            self._run_once()

            finished = time.monotonic()
            duration = finished - started
            self.run_in_progress = False
            self.last_run_duration_s = round(duration, 3)

            slot, due = next_slot(anchor, interval, slot, finished)
            delay = max(0.0, due - time.monotonic())
            self.next_run_at = time.time() + delay

            if due <= finished:
                self.logger.warning(
                    f"Run took {duration:.1f}s and ran past its next slot "
                    f"(interval {interval}s): next run starts now"
                )

            # interruptible sleep until the next slot (no wait if already due)
            self.stop_event.wait(delay)

        self.next_run_at = None
        self.logger.info("Worker stopped")

    def _run_once(self):
        """One scheduled run with retries. Retry time counts toward the run time."""
        try:
            for attempt in range(3):
                try:
                    self.pipeline.run()
                    break
                except Exception as e:
                    self.logger.error(f"Attempt {attempt + 1} escaped run(): {format_error(e)}")

                    if attempt < 2:
                        time.sleep(2)

        except Exception as e:
            self.logger.error(f"Worker loop error: {format_error(e)}")

    def stop(self):
        with self.lock:
            if self.thread and self.thread.is_alive():
                self.stop_event.set()
                return f"{self.name} stopping"

        return f"{self.name} not running"

    def status(self):
        running = self.thread.is_alive() if self.thread else False
        return {
            "running": running,
            "interval": self.interval,
            "run_in_progress": running and self.run_in_progress,
            "last_run_started": _iso(self.last_run_started),
            "last_run_duration_s": self.last_run_duration_s,
            # While a run is in progress this is its planned grid slot; if the
            # run overruns, the next run starts as soon as it finishes instead.
            "next_run_at": _iso(self.next_run_at) if running else None,
        }


# =========================
# Orchestrator
# =========================
class Orchestrator:
    def __init__(self):
        self.workers: Dict[str, PipelineWorker] = {}
        self.lock = threading.Lock()

    def load_pipeline(self, module_path: str, class_name: str):
        module = importlib.import_module(module_path)
        cls = getattr(module, class_name)
        return cls()

    def register_dynamic(
        self,
        name: str,
        module: str,
        class_name: str,
        interval: int
    ):
        with self.lock:
            if name in self.workers:
                raise ValueError("Pipeline already exists")

            pipeline = self.load_pipeline(module, class_name)

            # store default interval during registration
            self.workers[name] = PipelineWorker(
                name=name,
                pipeline=pipeline,
                interval=interval
            )

    def start(self, name: str, interval: Optional[int] = None):
        with self.lock:
            if name not in self.workers:
                raise ValueError("Pipeline not found")

            return self.workers[name].start(interval)

    def stop(self, name: str):
        with self.lock:
            if name not in self.workers:
                raise ValueError("Pipeline not found")

            return self.workers[name].stop()

    def status(self, name: str):
        with self.lock:
            if name not in self.workers:
                raise ValueError("Pipeline not found")

            return self.workers[name].status()

    def list_pipelines(self):
        with self.lock:
            return {
                name: worker.status()
                for name, worker in self.workers.items()
            }
    
    
    def start_all(self):
        results = {}

        with self.lock:
            for name, worker in self.workers.items():
                try:
                    # uses worker's registered default interval
                    results[name] = worker.start()
                    time.sleep(1)
                except Exception as e:
                    results[name] = str(e)

        return results

    def stop_all(self):
        results = {}

        with self.lock:
            for name, worker in self.workers.items():
                try:
                    results[name] = worker.stop()
                except Exception as e:
                    results[name] = str(e)

        return results

# =========================
# Request Models
# =========================
class RegisterRequest(BaseModel):
    name: str
    module: str
    class_name: str
    interval: int


class ControlRequest(BaseModel):
    method: str
    interval: Optional[int] = None

class BulkControlRequest(BaseModel):
    method: str