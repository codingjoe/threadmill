"""Task worker executor implementation."""

import asyncio
import contextlib
import dataclasses
import datetime
import logging
import multiprocessing
import multiprocessing.queues
import queue
import random
import socket
import sys
import sysconfig
import threading
import typing
from concurrent.futures import Future, ThreadPoolExecutor
from inspect import iscoroutinefunction
from logging.handlers import QueueHandler, QueueListener
from queue import Empty, Full

import django
from django.tasks import TaskResult, task_backends
from django.tasks.base import TaskContext, TaskResultStatus
from django.tasks.signals import (
    log_task_finished,
    log_task_started,
    task_finished,
    task_started,
)
from django.utils import timezone
from django.utils.json import normalize_json

from .sentry import ignore_django_tasks_events, report_failure

sentry_metrics = None
with contextlib.suppress(ImportError):
    from sentry_sdk import metrics as sentry_metrics

if typing.TYPE_CHECKING:
    from .backends.base import Broker, ThreadmillTaskBackend, ThreadmillTaskResult


logger = logging.getLogger(__name__)
task_logger = logging.getLogger("django.tasks")


def disconnect_django_task_logs() -> None:
    """Disconnect Django's duplicate task lifecycle log receivers."""
    task_started.disconnect(log_task_started)
    task_finished.disconnect(log_task_finished)


class LogRecordListener(QueueListener):
    """Deliver queued records through the logger configuration of this process."""

    def handle(self, record: logging.LogRecord) -> None:
        """Send the record to the logger it was created on."""
        logging.getLogger(record.name).handle(record)


def send_log_records(log_queue: multiprocessing.queues.Queue) -> None:
    """Send every log record of this process to the executor process."""
    queue_handler = QueueHandler(log_queue)
    for existing_logger in logging.root.manager.loggerDict.values():
        if isinstance(existing_logger, logging.Logger):
            existing_logger.handlers.clear()
            existing_logger.propagate = True
    root_logger = logging.getLogger()
    root_logger.handlers.clear()
    root_logger.addHandler(queue_handler)


def warn_when_free_threading_is_unavailable() -> None:
    """
    Warn when a free-threaded build runs with the GIL enabled.

    A C extension that has not declared free-threading support re-enables the GIL
    for the whole process, which silently costs the parallelism the build exists
    to provide.
    """
    free_threaded_build = bool(sysconfig.get_config_var("Py_GIL_DISABLED"))
    gil_enabled = getattr(sys, "_is_gil_enabled", lambda: True)()
    if free_threaded_build and gil_enabled:
        logger.warning(
            "Free-threaded interpreter is running with the GIL enabled. C extensions "
            "that do not declare free-threading support may re-enable the GIL"
        )


@dataclasses.dataclass(kw_only=True, slots=True)
class TaskExecutor:
    """Tasks consumed from shared joinable queues via process and thread pools."""

    backend: ThreadmillTaskBackend
    workers: int | None = None
    threads: int = 1
    max_tasks: int = 0
    max_tasks_jitter: int = 0
    prefetch_count: int | None = None
    poll_interval: datetime.timedelta = datetime.timedelta(seconds=0.01)
    poll_max_interval: datetime.timedelta = datetime.timedelta(seconds=1)
    sample_interval: datetime.timedelta = datetime.timedelta(seconds=30)
    shutdown_requested: threading.Event = dataclasses.field(
        default_factory=threading.Event, init=False
    )
    pool_maintainer: threading.Thread | None = dataclasses.field(
        default=None, init=False
    )
    worker_processes: list[WorkerProcess] = dataclasses.field(
        default_factory=list, init=False
    )
    process_count: int = dataclasses.field(init=False)
    thread_count: int = dataclasses.field(init=False)
    queues: tuple[str]
    broker: Broker | None = dataclasses.field(default=None, init=False)
    exit_empty: bool = False
    log_queue: multiprocessing.queues.Queue | None = dataclasses.field(
        default=None, init=False
    )
    log_listener: LogRecordListener | None = dataclasses.field(default=None, init=False)

    def __post_init__(self) -> None:
        """Initialize derived orchestration fields and queues."""
        self.process_count = self.workers or max(multiprocessing.cpu_count() - 1, 1)
        self.thread_count = max(self.threads, 1)
        self.prefetch_count = max(self.prefetch_count or self.thread_count * 4, 1)

    def start_log_listener(self) -> None:
        """Start delivering worker log records through this process."""
        self.log_queue = multiprocessing.Queue()
        self.log_listener = LogRecordListener(self.log_queue)
        self.log_listener.start()

    def stop_log_listener(self) -> None:
        """Stop delivering worker log records and release the queue."""
        if self.log_listener is not None:
            self.log_listener.stop()
            self.log_listener = None
        if self.log_queue is not None:
            self.log_queue.close()
            self.log_queue.join_thread()
            self.log_queue = None

    def get_maximum_tasks_per_child(self) -> int | None:
        """Return worker recycling limit based on config and thread count."""
        if self.max_tasks:
            jitter = random.randint(0, self.max_tasks_jitter)  # noqa: S311
            return max((self.max_tasks + jitter) // self.thread_count, 1)
        return None

    def create_worker_process(self) -> WorkerProcess:
        """Create and start a new worker process."""
        worker = WorkerProcess(
            thread_count=self.thread_count,
            max_tasks=self.get_maximum_tasks_per_child(),
            prefetch_count=self.prefetch_count,
            backend_alias=self.backend.alias,
            queues=self.queues,
            exit_empty=self.exit_empty,
            poll_interval=self.poll_interval,
            poll_max_interval=self.poll_max_interval,
            log_queue=self.log_queue,
        )
        worker.start()
        return worker

    def run(self) -> None:
        """Start consuming tasks until shutdown is requested."""
        self.start_log_listener()
        try:
            warn_when_free_threading_is_unavailable()
            self.worker_processes = [
                self.create_worker_process() for _ in range(self.process_count)
            ]
            self.pool_maintainer = threading.Thread(
                target=self.maintain_worker_pool, daemon=True
            )
            threads = [self.pool_maintainer]
            if sentry_metrics is not None:
                threads.extend(
                    threading.Thread(target=target, name=name, daemon=True)
                    for target, name in (
                        (self.report_worker_metrics, "threadmill-worker-metrics"),
                        (self.report_queue_metrics, "threadmill-queue-metrics"),
                    )
                )
            if self.backend.broker_class:
                self.broker = self.backend.broker_class(self.backend)
                threads.append(self.broker)

            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
        finally:
            self.stop_log_listener()

    def shutdown(self) -> None:
        """Stop pool maintenance first, then queue consumption and all workers."""
        logger.info("Shutting down task executor")
        self.shutdown_requested.set()
        if (
            self.pool_maintainer is not None
            and self.pool_maintainer.is_alive()
            # The maintainer calls shutdown() itself on exit_empty.
            and self.pool_maintainer is not threading.current_thread()
        ):
            self.pool_maintainer.join()
        if self.broker is not None:
            self.broker.shutdown()
        with ThreadPoolExecutor(max_workers=self.process_count) as executor:
            executor.map(lambda worker: worker.shutdown(), self.worker_processes)
        if (
            self.pool_maintainer is not None
            and self.sample_interval > datetime.timedelta(0)
        ):
            self.report_worker_threads()

    def maintain_worker_pool(self) -> None:
        """Restart worker processes that have exited, until shutdown is requested."""
        while not self.shutdown_requested.is_set():
            all_dead = True
            for index, worker in enumerate(self.worker_processes):
                if worker.is_alive():
                    all_dead = False
                    continue
                worker.join(timeout=0)
                if self.exit_empty:
                    continue
                try:
                    self.worker_processes[index] = self.create_worker_process()
                except OSError as error:
                    # Keep the dead worker and retry on the next tick.
                    logger.warning(
                        "Unable to start worker-%d. Retrying ...", index, exc_info=error
                    )
            if all_dead and self.exit_empty:
                self.shutdown()
                return
            self.shutdown_requested.wait(1)

    def report_worker_metrics(self):
        """Emit worker thread counts and one node heartbeat once per interval."""
        while (
            self.sample_interval > datetime.timedelta(0)
            and not self.shutdown_requested.is_set()
        ):
            self.report_worker_threads()
            if sentry_metrics is not None:
                sentry_metrics.count(
                    "threadmill.worker.node.heartbeat",
                    self.sample_interval.total_seconds() / 60,
                )
            self.shutdown_requested.wait(self.sample_interval.total_seconds())

    def report_queue_metrics(self):
        """Emit ready, running, and deferred counts once per interval until shutdown."""
        while (
            self.sample_interval > datetime.timedelta(0)
            and not self.shutdown_requested.is_set()
        ):
            try:
                self.report_queue_depth()
            except NotImplementedError:
                logger.warning(
                    "Backend does not support queue stats."
                    " Disabling queue depth sampling."
                )
                return
            self.shutdown_requested.wait(self.sample_interval.total_seconds())

    def report_worker_threads(self) -> None:
        """Record the configured worker thread capacity."""
        if sentry_metrics is not None:
            process_count = sum(worker.is_alive() for worker in self.worker_processes)
            sentry_metrics.gauge(
                "threadmill.worker.thread.count",
                process_count * self.thread_count,
            )

    def report_queue_depth(self) -> None:
        """Emit one sample of ready, running, and deferred task counts."""
        telemetry = asyncio.run(self.backend.queue_stats())
        for queue_name, stats in telemetry.queues.items():
            for status, depth in (
                ("ready", stats.counts.ready),
                ("running", stats.counts.running),
                ("deferred", stats.counts.deferred),
            ):
                sentry_metrics.gauge(
                    "threadmill.queue.depth",
                    depth,
                    attributes={"queue": queue_name, "status": status},
                )


class WorkerProcess(multiprocessing.Process):
    """One worker process with one prefetcher and `thread_count` consumer threads."""

    task_wait_timeout: datetime.timedelta = datetime.timedelta(seconds=1)
    """How long a thread waits before it examines its stop condition again."""

    def __init__(
        self,
        *,
        thread_count: int,
        max_tasks: int | None = None,
        prefetch_count: int = 1,
        backend_alias: str = "",
        queues: tuple[str, ...] = (),
        exit_empty: bool = False,
        poll_interval: datetime.timedelta = datetime.timedelta(seconds=0.01),
        poll_max_interval: datetime.timedelta = datetime.timedelta(seconds=1),
        log_queue: multiprocessing.queues.Queue | None = None,
    ) -> None:
        """Create process with dedicated thread pool for task execution."""
        self.shutdown_requested = multiprocessing.Event()
        super().__init__(daemon=True)
        self.thread_count = thread_count
        self.max_tasks = max_tasks
        self.prefetch_count = prefetch_count
        self.backend_alias = backend_alias
        self.queues = queues
        self.exit_empty = exit_empty
        self.poll_interval = poll_interval
        self.poll_max_interval = poll_max_interval
        self.log_queue = log_queue
        self.task_count = 0
        self.lock: threading.Lock | None = None
        self.expired: threading.Event | None = None
        self.prefetcher: TaskPrefetcher | None = None

    def run(self) -> None:
        django.setup()
        if self.log_queue is not None:
            send_log_records(self.log_queue)
        ignore_django_tasks_events()
        disconnect_django_task_logs()
        logger.info("Starting worker process %s", self.name)
        self.lock = threading.Lock()
        self.expired = threading.Event()
        backend = task_backends[self.backend_alias]
        backend.poll_interval = self.poll_interval
        backend.poll_max_interval = self.poll_max_interval
        self.prefetcher = TaskPrefetcher(
            worker=self, backend=backend, prefetch_count=self.prefetch_count
        )
        self.prefetcher.start()
        consumer_threads = [
            WorkerThread(worker=self, index=index, backend=backend)
            for index in range(self.thread_count)
        ]
        for consumer_thread in consumer_threads:
            consumer_thread.start()
        for consumer_thread in consumer_threads:
            consumer_thread.join()
        self.prefetcher.stop_requested.set()
        self.prefetcher.join()
        completion = self.prefetcher.completion
        if completion.done() and (failure := completion.exception()) is not None:
            logger.error(
                "Worker process %s exits after a fetch failure",
                self.name,
                exc_info=failure,
            )
            raise SystemExit(1)

    def record_task(self) -> None:
        """Record one processed task and stop when max_tasks is reached."""
        if self.max_tasks is None:
            return
        if self.lock is None or self.expired is None:
            return
        with self.lock:
            self.task_count += 1
            if self.task_count >= self.max_tasks:
                self.expired.set()

    def shutdown(self) -> None:
        """Request graceful worker stop and wait for process exit."""
        logger.info("Stopping worker process %s", self.name)
        self.shutdown_requested.set()
        self.join()


class TaskPrefetcher(threading.Thread):
    """The prefetcher thread of one worker process. It fills the task buffer."""

    def __init__(
        self,
        *,
        worker: WorkerProcess,
        backend: ThreadmillTaskBackend,
        prefetch_count: int,
    ) -> None:
        super().__init__(name=f"{socket.gethostname()}:{worker.pid}-fetch", daemon=True)
        self.worker = worker
        self.backend = backend
        self.prefetch_count = prefetch_count
        self.task_buffer: queue.Queue[ThreadmillTaskResult] = queue.Queue(
            maxsize=prefetch_count
        )
        self.completion: Future[None] = Future()
        self.stop_requested = threading.Event()

    def run(self) -> None:
        try:
            self.fill_buffer()
        # Prefetcher failures must reach the consumer, and a thread cannot raise.
        except Exception as exception:  # noqa: BLE001
            self.completion.set_exception(exception)
        finally:
            if not self.completion.done():
                self.completion.set_result(None)

    def fill_buffer(self) -> None:
        """Fill the task buffer until the worker stops or the queue is drained."""
        while not self.stop_requested.is_set() and not self.worker.expired.is_set():
            try:
                batch = self.backend.acquire(
                    *self.worker.queues,
                    count=self.prefetch_count,
                    timeout=self.worker.task_wait_timeout,
                    worker=self.name,
                )
            except Empty, TimeoutError:
                if self.worker.exit_empty or self.worker.shutdown_requested.is_set():
                    break
            else:
                for task_result in batch:
                    if not self.buffer(task_result):
                        break
                if self.worker.shutdown_requested.is_set():
                    break

    def buffer(self, task_result: ThreadmillTaskResult) -> bool:
        """Buffer one task result. Return False when the prefetcher must stop."""
        while not self.stop_requested.is_set():
            try:
                self.task_buffer.put(
                    task_result, timeout=self.worker.task_wait_timeout.total_seconds()
                )
            except Full:
                continue
            return True
        return False


class WorkerThread(threading.Thread):
    """A worker thread that runs the tasks from the prefetch buffer."""

    def __init__(
        self,
        *,
        worker: WorkerProcess,
        index: int,
        backend: ThreadmillTaskBackend,
    ) -> None:
        """Create worker thread bound to process worker state."""
        super().__init__(name=f"{socket.gethostname()}:{worker.pid}-{index}")
        self.worker = worker
        self.backend = backend
        self.failure: BaseException | None = None

    def run(self) -> None:
        prefetcher = self.worker.prefetcher
        while True:
            try:
                task_result = prefetcher.task_buffer.get(
                    timeout=self.worker.task_wait_timeout.total_seconds()
                )
            except Empty:
                if prefetcher.completion.done():
                    return
                continue

            try:
                result = self.execute_task_result(task_result)
                delay = (
                    self.backend.retry_delay(result)
                    if result.status is TaskResultStatus.FAILED
                    else None
                )
                if result.status is TaskResultStatus.FAILED:
                    report_failure(self.failure, result, handled=delay is not None)
                if delay is not None:
                    self.backend.requeue(result, timezone.now() + delay)
                else:
                    self.backend.acknowledge(result)
            finally:
                self.worker.record_task()

    def execute_task_result(self, task_result: TaskResult) -> TaskResult:
        """Execute task from task result and update result lifecycle state."""
        started_at = timezone.now()
        task_result = dataclasses.replace(
            task_result,
            status=TaskResultStatus.RUNNING,
            started_at=task_result.started_at or started_at,
            last_attempted_at=started_at,
        )
        task_logger.info(
            "Task id=%s path=%s queue=%s backend=%s attempt=%d state=RUNNING",
            task_result.id,
            task_result.task.module_path,
            task_result.task.queue_name,
            task_result.backend,
            task_result.attempts,
        )
        task_started.send(TaskExecutor, task_result=task_result)

        try:
            return_value = WorkerThread.call_task(task_result)
        except Exception as exception:
            self.failure = exception
            finished_at = timezone.now()
            task_result = dataclasses.replace(
                task_result,
                status=TaskResultStatus.FAILED,
                errors=[
                    *task_result.errors,
                    self.backend.create_task_error(exception),
                ],
                finished_at=finished_at,
            )
            task_logger.exception(
                "Task id=%s path=%s queue=%s backend=%s attempt=%d state=FAILED duration_ms=%.1f",
                task_result.id,
                task_result.task.module_path,
                task_result.task.queue_name,
                task_result.backend,
                task_result.attempts,
                (finished_at - started_at).total_seconds() * 1000,
            )
            task_finished.send(TaskExecutor, task_result=task_result)
        else:
            finished_at = timezone.now()
            task_result = dataclasses.replace(
                task_result,
                status=TaskResultStatus.SUCCESSFUL,
                finished_at=finished_at,
            )
            object.__setattr__(
                task_result, "_return_value", normalize_json(return_value)
            )
            task_logger.info(
                "Task id=%s path=%s queue=%s backend=%s attempt=%d state=SUCCESSFUL duration_ms=%.1f",
                task_result.id,
                task_result.task.module_path,
                task_result.task.queue_name,
                task_result.backend,
                task_result.attempts,
                (finished_at - started_at).total_seconds() * 1000,
            )
            task_finished.send(TaskExecutor, task_result=task_result)

        return task_result

    @staticmethod
    def call_task(task_result: TaskResult) -> typing.Any:
        """Call a task with context when required."""
        task = task_result.task
        if task.takes_context:
            args = [TaskContext(task_result=task_result), *task_result.args]
        else:
            args = task_result.args
        if iscoroutinefunction(task.func):
            return asyncio.run(task.func(*args, **task_result.kwargs))
        return task.func(
            *args,
            **task_result.kwargs,
        )
