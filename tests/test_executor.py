import dataclasses
import datetime
import io
import json
import logging
import multiprocessing
import queue
import sys
import sysconfig
import threading
import time
import uuid
from concurrent.futures import Future
from logging.handlers import QueueHandler

import pytest
from django.conf import settings
from django.tasks import (
    TaskContext,
    TaskResult,
    TaskResultStatus,
    default_task_backend,
    task,
)
from django.tasks.exceptions import TaskResultDoesNotExist
from django.tasks.signals import (
    log_task_finished,
    log_task_started,
    task_finished,
    task_started,
)
from django.test import override_settings
from django.utils import timezone
from django.utils.log import configure_logging as django_configure_logging

from tests.testapp.tasks import (
    boom,
    boom_no_retry,
    boom_retry_raises,
    boom_with_retry,
    count_users,
    echo,
    log_message,
    record_execution,
)
from threadmill import (
    executor as executor_module,
    sentry as sentry_module,
)
from threadmill.backends.base import (
    BackendTelemetry,
    Broker,
    QueueCounts,
    QueueRates,
    QueueStats,
    ThreadmillTaskBackend,
    ThreadmillTaskResult,
)
from threadmill.executor import (
    LogRecordListener,
    TaskExecutor,
    TaskPrefetcher,
    WorkerProcess,
    WorkerThread,
    disconnect_django_task_logs,
    send_log_records,
    warn_when_free_threading_is_unavailable,
)


@task(queue_name="default")
def _add(x, y):
    return x + y


@task(queue_name="default", takes_context=True)
def _context_captor(context):
    return context


@task(queue_name="default")
async def _async_task():
    return 99


def _task_result(task, *args, **kwargs) -> ThreadmillTaskResult:
    """Build a READY `ThreadmillTaskResult` without touching Redis."""
    return ThreadmillTaskResult(
        task=task,
        id=str(uuid.uuid7()),
        status=TaskResultStatus.READY,
        enqueued_at=timezone.now(),
        started_at=None,
        finished_at=None,
        last_attempted_at=None,
        args=list(args),
        kwargs=dict(kwargs),
        backend="default",
        errors=[],
        worker_ids=[],
    )


def _make_worker(
    *,
    max_tasks: int | None = None,
    prefetch_count: int = 1,
    poll_interval: datetime.timedelta | None = None,
    poll_max_interval: datetime.timedelta | None = None,
) -> WorkerProcess:
    """Build an unstarted `WorkerProcess`."""
    options = {}
    if poll_interval is not None:
        options["poll_interval"] = poll_interval
    if poll_max_interval is not None:
        options["poll_max_interval"] = poll_max_interval
    return WorkerProcess(
        thread_count=1,
        max_tasks=max_tasks,
        prefetch_count=prefetch_count,
        backend_alias="default",
        queues=("default",),
        **options,
    )


def _prefetched_thread(
    task_result: TaskResult,
    *,
    max_tasks: int = 1,
    backend: ThreadmillTaskBackend = default_task_backend,
) -> WorkerThread:
    """Build a worker thread whose prefetch buffer already holds one task."""
    worker = _make_worker(max_tasks=max_tasks)
    worker.lock = threading.Lock()
    worker.expired = threading.Event()
    prefetcher = TaskPrefetcher(worker=worker, backend=backend, prefetch_count=1)
    prefetcher.buffer(task_result)
    prefetcher.completion.set_result(None)
    worker.prefetcher = prefetcher
    return WorkerThread(worker=worker, index=0, backend=backend)


class StubPrefetchBackend:
    """Scripted backend stub for prefetcher tests without broker round-trips."""

    def __init__(self, *responses: list[TaskResult] | BaseException) -> None:
        self.responses = list(responses)
        self.calls: list[dict] = []

    def acquire(self, *queue_names, count=1, timeout=None, worker=""):
        """Return the next scripted batch or raise the next scripted error."""
        self.calls.append(
            {
                "queues": queue_names,
                "count": count,
                "timeout": timeout,
                "worker": worker,
            }
        )
        response = self.responses.pop(0) if self.responses else TimeoutError("drained")
        if isinstance(response, BaseException):
            raise response
        return response


class StubPrefetchWorker:
    """Minimal worker stub exposing the state the prefetcher reads."""

    @property
    def task_wait_timeout(self) -> datetime.timedelta:
        """Follow the worker's timeout, so patching it reaches this stub too."""
        return WorkerProcess.task_wait_timeout

    def __init__(self, *, exit_empty: bool = False) -> None:
        self.pid = 4242
        self.queues = ("default",)
        self.exit_empty = exit_empty
        self.expired = threading.Event()
        self.shutdown_requested = threading.Event()


class CountingFuture(Future):
    """Future that counts done() checks to observe consumer poll cycles."""

    def __init__(self) -> None:
        super().__init__()
        self.checks = 0

    def done(self) -> bool:
        """Count the check before reporting the future state."""
        self.checks += 1
        return super().done()


def _make_prefetcher(
    backend: ThreadmillTaskBackend | StubPrefetchBackend,
    *,
    prefetch_count: int = 4,
    exit_empty: bool = False,
) -> TaskPrefetcher:
    """Build a prefetcher over the given backend and a stub worker."""
    return TaskPrefetcher(
        worker=StubPrefetchWorker(exit_empty=exit_empty),
        backend=backend,
        prefetch_count=prefetch_count,
    )


class StubPoolWorker:
    """Worker stub that holds the pool maintainer mid-pass until it is stopped."""

    def __init__(self, maintainer: threading.Thread) -> None:
        self.maintainer = maintainer
        self.alive = True
        self.polled = threading.Event()
        self.stopping = threading.Event()
        self.stopped_during_maintenance: bool | None = None

    def is_alive(self) -> bool:
        """Hold the poll until this worker stops, or half a second has passed."""
        self.polled.set()
        self.stopping.wait(timeout=0.5)
        return self.alive

    def shutdown(self) -> None:
        """Exit, noting whether the pool maintainer could still replace this worker."""
        self.stopped_during_maintenance = self.maintainer.is_alive()
        self.stopping.set()
        self.alive = False


class TestLogRecordListener:
    """Tests for the LogRecordListener class."""

    def test_handle__dispatches_through_the_named_logger(self, caplog) -> None:
        """Deliver a queued record to the handlers of its logger."""
        record = logging.LogRecord(
            "tests.test_executor.listener",
            logging.WARNING,
            __file__,
            1,
            "queued %s",
            ("record",),
            None,
        )
        with caplog.at_level(logging.WARNING):
            LogRecordListener(queue.Queue()).handle(record)

        assert any(
            captured.name == "tests.test_executor.listener"
            and captured.getMessage() == "queued record"
            for captured in caplog.records
        )


class TestDisconnectDjangoTaskLogs:
    """Tests for the disconnection of Django's task log receivers."""

    pytestmark = pytest.mark.django_db(transaction=True)

    @pytest.fixture(autouse=True)
    def restore_receivers(self):
        """Restore Django's task log receivers after each test."""
        yield
        task_started.disconnect(log_task_started)
        task_started.connect(log_task_started)
        task_finished.disconnect(log_task_finished)
        task_finished.connect(log_task_finished)

    def test_disconnect_django_task_logs__disconnects_log_receivers(self):
        """Disconnect Django's task lifecycle log receivers."""
        task_started.disconnect(log_task_started)
        task_started.connect(log_task_started)
        task_finished.disconnect(log_task_finished)
        task_finished.connect(log_task_finished)

        disconnect_django_task_logs()

        assert task_started.disconnect(log_task_started) is False
        assert task_finished.disconnect(log_task_finished) is False

    def test_disconnect_django_task_logs__keeps_other_receivers(self):
        """Keep other receivers connected to the task signals."""
        received = []

        def receiver(sender, task_result, **kwargs):
            received.append(task_result)

        task_started.connect(receiver, weak=False)
        task_result = _task_result(echo, 1)
        try:
            disconnect_django_task_logs()
            task_started.send(TaskExecutor, task_result=task_result)
        finally:
            task_started.disconnect(receiver)

        assert received == [task_result]


class TestSendLogRecords:
    """Tests for the send_log_records function."""

    @pytest.fixture(autouse=True)
    def restore_django_logging(self):
        """Restore the Django logging configuration after each test."""
        yield
        django_configure_logging(settings.LOGGING_CONFIG, settings.LOGGING)

    def test_send_log_records__routes_every_logger_through_the_queue(self):
        """Replace foreign logger handlers so every record reaches the queue."""
        log_queue = queue.Queue()
        foreign_logger = logging.getLogger("tests.test_executor.foreign")
        foreign_logger.setLevel(logging.INFO)
        foreign_logger.addHandler(logging.NullHandler())
        foreign_logger.propagate = False
        root_logger = logging.getLogger()
        try:
            send_log_records(log_queue)
            foreign_logger.info("forwarded")

            assert foreign_logger.handlers == []
            assert foreign_logger.propagate is True
            assert len(root_logger.handlers) == 1
            assert isinstance(root_logger.handlers[0], QueueHandler)
            assert root_logger.handlers[0].queue is log_queue
            assert log_queue.get_nowait().getMessage() == "forwarded"
        finally:
            foreign_logger.handlers.clear()
            foreign_logger.setLevel(logging.NOTSET)
            foreign_logger.propagate = True

    def test_send_log_records__keeps_placeholder_loggers(self):
        """Ignore placeholder entries in the logger registry."""
        logging.getLogger("tests.test_executor.placeholder.child")
        send_log_records(queue.Queue())
        assert isinstance(
            logging.root.manager.loggerDict["tests.test_executor.placeholder"],
            logging.PlaceHolder,
        )


class TestFreeThreadingDiagnostic:
    """Tests for the interpreter free-threading diagnostic."""

    def test_warn_when_free_threading_is_unavailable__warn_lost_parallelism(
        self, monkeypatch, caplog
    ):
        """Warn when a free-threaded build runs with the GIL enabled."""
        monkeypatch.setattr(sysconfig, "get_config_var", lambda name: 1)
        monkeypatch.setattr(sys, "_is_gil_enabled", lambda: True)

        with caplog.at_level(logging.WARNING, logger=executor_module.logger.name):
            warn_when_free_threading_is_unavailable()

        assert "may re-enable the GIL" in caplog.text

    def test_warn_when_free_threading_is_unavailable__silent_without_gil(
        self, monkeypatch, caplog
    ):
        """Stay silent when a free-threaded build runs without the GIL."""
        monkeypatch.setattr(sysconfig, "get_config_var", lambda name: 1)
        monkeypatch.setattr(sys, "_is_gil_enabled", lambda: False)

        with caplog.at_level(logging.WARNING, logger=executor_module.logger.name):
            warn_when_free_threading_is_unavailable()

        assert "may re-enable the GIL" not in caplog.text

    def test_warn_when_free_threading_is_unavailable__silent_on_gil_build(
        self, monkeypatch, caplog
    ):
        """Stay silent on an interpreter without the build flag."""
        monkeypatch.setattr(sysconfig, "get_config_var", lambda name: None)
        monkeypatch.setattr(sys, "_is_gil_enabled", lambda: True)

        with caplog.at_level(logging.WARNING, logger=executor_module.logger.name):
            warn_when_free_threading_is_unavailable()

        assert "may re-enable the GIL" not in caplog.text

    def test_warn_when_free_threading_is_unavailable__assume_gil_without_api(
        self, monkeypatch, caplog
    ):
        """Assume the GIL is enabled when the private API is absent."""
        monkeypatch.setattr(sysconfig, "get_config_var", lambda name: 1)
        monkeypatch.delattr(sys, "_is_gil_enabled", raising=False)

        with caplog.at_level(logging.WARNING, logger=executor_module.logger.name):
            warn_when_free_threading_is_unavailable()

        assert "may re-enable the GIL" in caplog.text


def _wait_for_result(task_id: str) -> TaskResult:
    """
    Poll for a task result until the worker persists it.

    A spawned worker boots Django before it can process anything, so a fixed
    sleep races the worker instead of waiting for it.
    """
    deadline = time.monotonic() + 30
    while True:
        try:
            return default_task_backend.get_result(task_id)
        except TaskResultDoesNotExist:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.01)


class StubQueueStatsBackend:
    """Backend stub returning a fixed queue telemetry snapshot."""

    def __init__(self, telemetry: BackendTelemetry) -> None:
        self.telemetry = telemetry

    async def queue_stats(self) -> BackendTelemetry:
        """Return the configured telemetry snapshot."""
        return self.telemetry


class StubUnsupportedQueueStatsBackend:
    """Raise NotImplementedError for every stats request."""

    async def queue_stats(self) -> BackendTelemetry:
        """Raise like the backend base class."""
        raise NotImplementedError


class StubSentryMetrics:
    """Record Sentry metrics without an initialized SDK."""

    def __init__(self) -> None:
        self.gauges: list[tuple] = []
        self.counts: list[tuple] = []

    def gauge(self, name, value, *, attributes=None) -> None:
        """Record one gauge value."""
        self.gauges.append((name, value, attributes))

    def count(self, name, value, *, attributes=None) -> None:
        """Record one counter value."""
        self.counts.append((name, value, attributes))


class StubSentryEvents:
    """Record captured Sentry events without an initialized SDK."""

    def __init__(self) -> None:
        self.events: list[tuple] = []

    def capture_event(self, event, **kwargs) -> None:
        """Record one captured event and its scope kwargs."""
        self.events.append((event, kwargs))


class StubWorker:
    """Worker process double that reports liveness."""

    def __init__(self, *, alive: bool) -> None:
        self.alive = alive

    def is_alive(self) -> bool:
        """Return the configured liveness."""
        return self.alive


class StubShutdownEvent:
    """Report a shutdown request after the first loop iteration."""

    def __init__(self) -> None:
        self.checks = 0
        self.timeouts: list[float] = []

    def is_set(self) -> bool:
        """Return False once, then True."""
        self.checks += 1
        return self.checks > 1

    def wait(self, timeout: float) -> bool:
        """Record the sample interval."""
        self.timeouts.append(timeout)
        return False


class TestTaskExecutor:
    """Tests for the TaskExecutor dataclass and its methods."""

    def test_post_init__sets_process_count_from_workers(self):
        """__post_init__ uses explicit workers value."""
        executor = TaskExecutor(
            backend=default_task_backend, workers=3, queues=("default",)
        )
        assert executor.process_count == 3
        assert executor.thread_count == 1

    def test_post_init__defaults_process_count_to_cpu_minus_one(self):
        """__post_init__ defaults to cpu_count - 1 when workers is None."""
        executor = TaskExecutor(backend=default_task_backend, queues=("default",))
        expected = max(multiprocessing.cpu_count() - 1, 1)
        assert executor.process_count == expected

    def test_post_init__thread_count_at_least_one(self):
        """__post_init__ ensures thread_count is at least 1."""
        executor = TaskExecutor(
            backend=default_task_backend, threads=0, queues=("default",)
        )
        assert executor.thread_count == 1

    @pytest.mark.parametrize("prefetch_count", [None, 0])
    def test_post_init__derives_prefetch_count_from_threads(self, prefetch_count):
        """__post_init__ defaults the prefetch count to four tasks per thread."""
        executor = TaskExecutor(
            backend=default_task_backend,
            prefetch_count=prefetch_count,
            threads=3,
            queues=("default",),
        )
        assert executor.prefetch_count == 12

    def test_post_init__keeps_explicit_prefetch_count(self):
        """__post_init__ keeps an explicitly configured prefetch count."""
        executor = TaskExecutor(
            backend=default_task_backend, prefetch_count=7, queues=("default",)
        )
        assert executor.prefetch_count == 7

    @pytest.mark.parametrize("prefetch_count", [-1, -5])
    def test_post_init__floors_prefetch_count_at_one(self, prefetch_count):
        """__post_init__ floors a negative count, which would fetch nothing at all."""
        executor = TaskExecutor(
            backend=default_task_backend,
            prefetch_count=prefetch_count,
            queues=("default",),
        )
        assert executor.prefetch_count == 1

    def test_get_maximum_tasks_per_child__returns_none_when_max_tasks_is_zero(self):
        """get_maximum_tasks_per_child returns None when max_tasks is 0."""
        executor = TaskExecutor(
            backend=default_task_backend, max_tasks=0, queues=("default",)
        )
        assert executor.get_maximum_tasks_per_child() is None

    def test_get_maximum_tasks_per_child__returns_value_when_set(self):
        """get_maximum_tasks_per_child returns max_tasks // thread_count with jitter."""
        executor = TaskExecutor(
            backend=default_task_backend,
            max_tasks=100,
            max_tasks_jitter=0,
            threads=4,
            queues=("default",),
        )
        assert executor.get_maximum_tasks_per_child() == 25  # 100 // 4

    def test_get_maximum_tasks_per_child__applies_jitter(self):
        """get_maximum_tasks_per_child adds random jitter to max_tasks."""
        executor = TaskExecutor(
            backend=default_task_backend,
            max_tasks=100,
            max_tasks_jitter=10,
            threads=1,
            queues=("default",),
        )
        result = executor.get_maximum_tasks_per_child()
        assert 100 <= result <= 110  # (100 + randint(0, 10)) // 1

    def test_get_maximum_tasks_per_child__floors_at_one(self):
        """get_maximum_tasks_per_child never returns less than one task per child."""
        executor = TaskExecutor(
            backend=default_task_backend,
            max_tasks=2,
            max_tasks_jitter=0,
            threads=8,
            queues=("default",),
        )
        assert executor.get_maximum_tasks_per_child() == 1

    def test_create_worker_process__starts_worker(self):
        """create_worker_process creates and shares the log queue."""
        executor = TaskExecutor(backend=default_task_backend, queues=("default",))
        executor.start_log_listener()
        try:
            worker = executor.create_worker_process()
            assert worker.is_alive()
            assert worker.log_queue is executor.log_queue
            assert executor.prefetch_count == 4
            assert worker.prefetch_count == executor.prefetch_count
            worker.shutdown()
        finally:
            executor.stop_log_listener()

    def test_run__processes_enqueued_tasks_end_to_end(self):
        """run() acquires, executes, and acknowledges tasks through to Redis."""
        count = 3
        enqueued = [default_task_backend.enqueue(echo, args=[i]) for i in range(count)]
        executor = TaskExecutor(
            backend=default_task_backend,
            workers=1,
            threads=2,
            queues=("default",),
        )

        run_thread = threading.Thread(target=executor.run, daemon=True)
        run_thread.start()
        time.sleep(2)
        executor.shutdown()
        run_thread.join(timeout=5)
        assert not run_thread.is_alive()

        results = list(
            default_task_backend.peek(
                "default", status=TaskResultStatus.SUCCESSFUL, count=count
            )
        )
        assert {r.id for r in results} == {r.id for r in enqueued}
        assert all(r.status == TaskResultStatus.SUCCESSFUL for r in results)

    def test_run__processes_each_task_exactly_once_with_threads(self, tmp_path):
        """Process every queued task exactly once across concurrent worker threads."""
        count = 40
        execution_log = tmp_path / "executed"
        for value in range(count):
            default_task_backend.enqueue(
                record_execution, args=[str(execution_log), value]
            )

        executor = TaskExecutor(
            backend=default_task_backend,
            workers=1,
            threads=4,
            queues=("default",),
            exit_empty=True,
        )
        run_thread = threading.Thread(target=executor.run, daemon=True)
        run_thread.start()
        run_thread.join(timeout=60)
        assert not run_thread.is_alive()

        recorded = sorted(
            int(line) for line in execution_log.read_text(encoding="utf-8").split()
        )
        assert recorded == list(range(count))

    def test_run__routes_worker_task_logs_through_executor_logging(self):
        """Emit worker log records through the executor's logger handlers."""
        enqueued = default_task_backend.enqueue(log_message, args=["hello from task"])
        stream = io.StringIO()
        root_logger = logging.getLogger()
        stream_handler = logging.StreamHandler(stream)
        stream_handler.setFormatter(
            logging.Formatter("%(levelname)s %(name)s %(message)s")
        )
        root_logger.addHandler(stream_handler)
        try:
            TaskExecutor(
                backend=default_task_backend,
                workers=1,
                threads=1,
                queues=("default",),
                exit_empty=True,
            ).run()
        finally:
            root_logger.removeHandler(stream_handler)

        assert "INFO tests.testapp.tasks hello from task" in stream.getvalue()
        assert (
            default_task_backend.get_result(enqueued.id).status
            is TaskResultStatus.SUCCESSFUL
        )

    def test_run__keeps_executor_logging_configuration(self):
        """Leave the loggers of the executor process untouched."""
        root_logger = logging.getLogger()
        handlers = list(root_logger.handlers)

        TaskExecutor(
            backend=default_task_backend,
            workers=1,
            threads=1,
            queues=("default",),
            exit_empty=True,
        ).run()

        assert root_logger.handlers == handlers

    def test_run__emits_worker_logs_through_executor_handlers(
        self, tmp_path, monkeypatch
    ):
        """Deliver worker records to the handlers configured in the executor."""
        settings_module = tmp_path / "custom_logging_settings.py"
        settings_module.write_text(
            """\
from tests.testapp.settings import *  # noqa: F403

LOGGING = {
    "version": 1,
    "disable_existing_loggers": False,
    "root": {"level": "INFO"},
}
""",
            encoding="utf-8",
        )
        monkeypatch.syspath_prepend(str(tmp_path))
        monkeypatch.setenv("DJANGO_SETTINGS_MODULE", "custom_logging_settings")
        enqueued = default_task_backend.enqueue(
            log_message, args=["hello via django logging"]
        )
        stream = io.StringIO()
        stream_handler = logging.StreamHandler(stream)
        stream_handler.setFormatter(
            logging.Formatter("DJANGO %(levelname)s %(name)s %(message)s")
        )
        executor_logger = logging.getLogger("threadmill.executor")
        task_logger = logging.getLogger("tests.testapp.tasks")
        executor_logger.addHandler(stream_handler)
        task_logger.addHandler(stream_handler)
        original_start_method = multiprocessing.get_start_method()
        multiprocessing.set_start_method("spawn", force=True)
        try:
            TaskExecutor(
                backend=default_task_backend,
                workers=1,
                threads=1,
                queues=("default",),
                exit_empty=True,
            ).run()
        finally:
            multiprocessing.set_start_method(original_start_method, force=True)
            executor_logger.removeHandler(stream_handler)
            task_logger.removeHandler(stream_handler)

        assert (
            "DJANGO INFO threadmill.executor Starting worker process"
            in stream.getvalue()
        )
        assert (
            "DJANGO INFO tests.testapp.tasks hello via django logging"
            in stream.getvalue()
        )
        assert (
            default_task_backend.get_result(enqueued.id).status
            is TaskResultStatus.SUCCESSFUL
        )

    def test_run__executes_model_task_in_spawned_worker(self):
        """run() executes a model-accessing task in a spawned worker process."""
        original_start_method = multiprocessing.get_start_method()
        multiprocessing.set_start_method("spawn", force=True)
        try:
            enqueued = default_task_backend.enqueue(count_users)
            executor = TaskExecutor(
                backend=default_task_backend,
                workers=1,
                threads=1,
                queues=("default",),
            )
            run_thread = threading.Thread(target=executor.run, daemon=True)
            run_thread.start()
            result = _wait_for_result(enqueued.id)
            executor.shutdown()
            run_thread.join(timeout=5)
            assert not run_thread.is_alive()
            assert result.status == TaskResultStatus.SUCCESSFUL
        finally:
            multiprocessing.set_start_method(original_start_method, force=True)

    @pytest.mark.django_db(transaction=True)
    def test_worker_acquires_updates_and_acknowledges(self):
        """Worker thread executes and acknowledges a prefetched task via its backend."""
        enqueued = default_task_backend.enqueue(echo, args=[42])
        (acquired,) = default_task_backend.acquire(
            timeout=datetime.timedelta(seconds=1), worker="test-worker"
        )

        _prefetched_thread(acquired).run()

        persisted = default_task_backend.get_result(enqueued.id)
        assert persisted.status == TaskResultStatus.SUCCESSFUL

    def test_shutdown__requests_shutdown(self):
        """Shutdown sets shutdown_requested."""
        executor = TaskExecutor(backend=default_task_backend, queues=("default",))
        executor.shutdown()
        assert executor.shutdown_requested.is_set()

    def test_shutdown__shuts_down_broker(self):
        """Shutdown calls broker.shutdown when a broker is set."""
        executor = TaskExecutor(backend=default_task_backend, queues=("default",))
        executor.broker = Broker(default_task_backend)
        executor.shutdown()
        assert executor.broker.shutdown_requested.is_set()

    def test_shutdown__shuts_down_worker_processes(self):
        """Shutdown calls shutdown on all worker processes."""
        executor = TaskExecutor(backend=default_task_backend, queues=("default",))
        worker = executor.create_worker_process()
        executor.worker_processes = [worker]
        executor.shutdown()
        assert not worker.is_alive()

    def test_shutdown__stops_pool_maintenance_before_workers(self):
        """Shutdown stops the pool maintainer first, or it replaces exiting workers."""
        executor = TaskExecutor(
            backend=default_task_backend, workers=1, queues=("default",)
        )
        maintainer = threading.Thread(target=executor.maintain_worker_pool, daemon=True)
        executor.pool_maintainer = maintainer
        worker = StubPoolWorker(maintainer)
        executor.worker_processes = [worker]
        maintainer.start()
        assert worker.polled.wait(timeout=2)

        executor.shutdown()

        assert worker.stopped_during_maintenance is False

    def test_shutdown__skips_pool_maintainer_before_it_starts(self):
        """Shutdown skips the join while run() has not started the maintainer."""
        executor = TaskExecutor(backend=default_task_backend, queues=("default",))
        executor.pool_maintainer = threading.Thread(
            target=executor.maintain_worker_pool, daemon=True
        )
        executor.shutdown()
        assert executor.shutdown_requested.is_set()

    def test_maintain_worker_pool__restarts_dead_workers(self):
        """maintain_worker_pool replaces dead workers with new ones."""
        executor = TaskExecutor(
            backend=default_task_backend, workers=1, threads=1, queues=("default",)
        )
        worker = executor.create_worker_process()
        executor.worker_processes = [worker]
        worker.shutdown()
        assert not worker.is_alive()

        maintain_thread = threading.Thread(
            target=executor.maintain_worker_pool, daemon=True
        )
        maintain_thread.start()
        time.sleep(0.1)
        executor.shutdown_requested.set()
        maintain_thread.join(timeout=2)

        assert executor.worker_processes[0] is not worker
        assert executor.worker_processes[0].is_alive()
        executor.worker_processes[0].shutdown()

    def test_maintain_worker_pool__retries_failed_start(self, monkeypatch, caplog):
        """
        Retry a dead worker when the first restart attempt fails.

        Regression: https://github.com/codingjoe/threadmill/issues/100
        """
        executor = TaskExecutor(
            backend=default_task_backend, workers=1, threads=1, queues=("default",)
        )
        worker = executor.create_worker_process()
        executor.worker_processes = [worker]
        worker.shutdown()
        assert not worker.is_alive()

        start = WorkerProcess.start
        start_attempts = []

        def start_after_failed_attempt(process):
            start_attempts.append(process)
            if len(start_attempts) == 1:
                raise FileNotFoundError(2, "No such file or directory")
            start(process)

        monkeypatch.setattr(WorkerProcess, "start", start_after_failed_attempt)
        maintain_thread = threading.Thread(
            target=executor.maintain_worker_pool, daemon=True
        )
        with caplog.at_level(logging.WARNING, logger=executor_module.logger.name):
            maintain_thread.start()
            deadline = time.monotonic() + 5
            while (
                executor.worker_processes[0] is worker and time.monotonic() < deadline
            ):
                time.sleep(0.01)
            executor.shutdown_requested.set()
            maintain_thread.join(timeout=2)

        assert "Unable to start worker-0. Retrying ..." in caplog.text
        assert not maintain_thread.is_alive()
        assert executor.worker_processes[0] is not worker
        assert executor.worker_processes[0].is_alive()
        executor.worker_processes[0].shutdown()

    def test_report_queue_depth__reports_counts(self, monkeypatch):
        """Emit per-queue counts."""
        backend = StubQueueStatsBackend(
            BackendTelemetry(
                queues={
                    "default": QueueStats(
                        counts=QueueCounts(
                            ready=5, running=2, deferred=1, successful=0, failed=0
                        ),
                        rates=QueueRates(
                            interval=datetime.timedelta(seconds=60),
                            ingress=0,
                            egress=0,
                        ),
                    )
                }
            )
        )
        executor = TaskExecutor(
            backend=backend,
            workers=2,
            threads=3,
            queues=("default",),
        )
        sentry_metrics = StubSentryMetrics()
        monkeypatch.setattr(executor_module, "sentry_metrics", sentry_metrics)

        executor.report_queue_depth()

        assert sentry_metrics.gauges == [
            ("threadmill.queue.depth", 5, {"queue": "default", "status": "ready"}),
            ("threadmill.queue.depth", 2, {"queue": "default", "status": "running"}),
            ("threadmill.queue.depth", 1, {"queue": "default", "status": "deferred"}),
        ]

    @pytest.mark.parametrize(
        "sample", ["report_worker_metrics", "report_queue_metrics"]
    )
    def test_metric_samplers__zero_interval_disables_sampling(
        self, monkeypatch, sample
    ):
        """Skip sampling when the interval is zero."""
        executor = TaskExecutor(
            backend=StubQueueStatsBackend(BackendTelemetry(queues={})),
            queues=("default",),
            sample_interval=datetime.timedelta(0),
        )
        sentry_metrics = StubSentryMetrics()
        monkeypatch.setattr(executor_module, "sentry_metrics", sentry_metrics)

        getattr(executor, sample)()

        assert sentry_metrics.gauges == []

    def test_report_worker_metrics__samples_until_shutdown(self, monkeypatch):
        """Report worker threads and one node heartbeat per interval until shutdown."""
        executor = TaskExecutor(
            backend=StubQueueStatsBackend(BackendTelemetry(queues={})),
            workers=2,
            threads=3,
            queues=("default",),
            sample_interval=datetime.timedelta(seconds=7),
        )
        sentry_metrics = StubSentryMetrics()
        monkeypatch.setattr(executor_module, "sentry_metrics", sentry_metrics)
        executor.worker_processes = [
            StubWorker(alive=True),
            StubWorker(alive=False),
        ]
        shutdown_requested = StubShutdownEvent()
        executor.shutdown_requested = shutdown_requested

        executor.report_worker_metrics()

        assert sentry_metrics.gauges == [
            ("threadmill.worker.thread.count", 3, None),
        ]
        assert sentry_metrics.counts == [
            ("threadmill.worker.node.heartbeat", 7 / 60, None),
        ]
        assert shutdown_requested.timeouts == [7.0]

    def test_report_worker_metrics__skips_heartbeat_without_sentry_metrics(
        self, monkeypatch
    ):
        """Sample worker threads without a heartbeat when Sentry metrics are disabled."""
        executor = TaskExecutor(
            backend=StubQueueStatsBackend(BackendTelemetry(queues={})),
            queues=("default",),
            sample_interval=datetime.timedelta(seconds=7),
        )
        monkeypatch.setattr(executor_module, "sentry_metrics", None)
        shutdown_requested = StubShutdownEvent()
        executor.shutdown_requested = shutdown_requested

        executor.report_worker_metrics()

        assert shutdown_requested.timeouts == [7.0]

    def test_report_queue_metrics__samples_until_shutdown(self, monkeypatch):
        """Report queue depths once per interval until shutdown."""
        backend = StubQueueStatsBackend(
            BackendTelemetry(
                queues={
                    "default": QueueStats(
                        counts=QueueCounts(
                            ready=5, running=2, deferred=1, successful=0, failed=0
                        ),
                        rates=QueueRates(
                            interval=datetime.timedelta(seconds=60),
                            ingress=0,
                            egress=0,
                        ),
                    )
                }
            )
        )
        executor = TaskExecutor(
            backend=backend,
            queues=("default",),
            sample_interval=datetime.timedelta(seconds=7),
        )
        sentry_metrics = StubSentryMetrics()
        monkeypatch.setattr(executor_module, "sentry_metrics", sentry_metrics)
        shutdown_requested = StubShutdownEvent()
        executor.shutdown_requested = shutdown_requested

        executor.report_queue_metrics()

        assert sentry_metrics.gauges == [
            ("threadmill.queue.depth", 5, {"queue": "default", "status": "ready"}),
            ("threadmill.queue.depth", 2, {"queue": "default", "status": "running"}),
            ("threadmill.queue.depth", 1, {"queue": "default", "status": "deferred"}),
        ]
        assert shutdown_requested.timeouts == [7.0]

    def test_report_queue_metrics__disables_sampling_when_unsupported(
        self, monkeypatch, caplog
    ):
        """Disable queue sampling when the backend lacks queue stats."""
        executor = TaskExecutor(
            backend=StubUnsupportedQueueStatsBackend(),
            queues=("default",),
            sample_interval=datetime.timedelta(seconds=7),
        )
        sentry_metrics = StubSentryMetrics()
        monkeypatch.setattr(executor_module, "sentry_metrics", sentry_metrics)
        shutdown_requested = StubShutdownEvent()
        executor.shutdown_requested = shutdown_requested

        with caplog.at_level(logging.WARNING, logger=executor_module.logger.name):
            executor.report_queue_metrics()

        assert (
            "Backend does not support queue stats. Disabling queue depth sampling."
            in caplog.text
        )
        assert shutdown_requested.timeouts == []
        assert sentry_metrics.gauges == []

    def test_report_worker_threads__reports_live_threads(self, monkeypatch):
        """Report only live worker threads."""
        executor = TaskExecutor(
            backend=StubQueueStatsBackend(BackendTelemetry(queues={})),
            workers=3,
            threads=2,
            queues=("default",),
        )
        sentry_metrics = StubSentryMetrics()
        monkeypatch.setattr(executor_module, "sentry_metrics", sentry_metrics)
        executor.worker_processes = [
            StubWorker(alive=True),
            StubWorker(alive=False),
            StubWorker(alive=True),
        ]

        executor.report_worker_threads()

        assert sentry_metrics.gauges == [
            ("threadmill.worker.thread.count", 4, None),
        ]

    def test_shutdown__reports_zero_worker_threads(self, monkeypatch):
        """Report zero worker threads when the pool shuts down."""
        executor = TaskExecutor(
            backend=StubQueueStatsBackend(BackendTelemetry(queues={})),
            queues=("default",),
        )
        sentry_metrics = StubSentryMetrics()
        monkeypatch.setattr(executor_module, "sentry_metrics", sentry_metrics)
        executor.pool_maintainer = threading.current_thread()

        executor.shutdown()

        assert sentry_metrics.gauges == [
            ("threadmill.worker.thread.count", 0, None),
        ]

    def test_shutdown__skips_worker_threads_without_sampling(self, monkeypatch):
        """Skip the final worker thread count when sampling is disabled."""
        executor = TaskExecutor(
            backend=StubQueueStatsBackend(BackendTelemetry(queues={})),
            queues=("default",),
            sample_interval=datetime.timedelta(0),
        )
        sentry_metrics = StubSentryMetrics()
        monkeypatch.setattr(executor_module, "sentry_metrics", sentry_metrics)
        executor.pool_maintainer = threading.current_thread()

        executor.shutdown()

        assert sentry_metrics.gauges == []


class TestWorkerProcess:
    """Tests for the WorkerProcess class."""

    @pytest.fixture(autouse=True)
    def restore_backend_poll_options(self):
        """Restore the backend poll options after each test."""
        backend = default_task_backend
        saved = (backend.poll_interval, backend.poll_max_interval)
        yield
        backend.poll_interval, backend.poll_max_interval = saved

    @pytest.fixture(autouse=True)
    def restore_django_logging(self):
        """Restore the Django logging configuration after each test."""
        yield
        django_configure_logging(settings.LOGGING_CONFIG, settings.LOGGING)

    @pytest.fixture(autouse=True)
    def restore_django_task_log_receivers(self):
        """Restore Django's task log receivers after each test."""
        yield
        task_started.disconnect(log_task_started)
        task_started.connect(log_task_started)
        task_finished.disconnect(log_task_finished)
        task_finished.connect(log_task_finished)

    def test_run__applies_poll_overrides_to_backend(self):
        """Apply poll overrides to the backend before starting consumer threads."""
        backend = default_task_backend
        poll_interval = datetime.timedelta(seconds=0.02)
        poll_max_interval = datetime.timedelta(seconds=0.3)
        enqueued = backend.enqueue(echo, args=[1])
        worker = _make_worker(
            max_tasks=1,
            poll_interval=poll_interval,
            poll_max_interval=poll_max_interval,
        )
        worker.shutdown_requested.set()
        # The backend registry resolves one instance per thread; running in this
        # thread applies the overrides to the instance asserted on below.
        worker.run()
        assert backend.poll_interval == poll_interval
        assert backend.poll_max_interval == poll_max_interval
        assert backend.get_result(enqueued.id).status is TaskResultStatus.SUCCESSFUL

    def test_run__replaces_django_task_logs(self):
        """Emit task logs with fields and drop Django's duplicate task logs."""
        log_queue: queue.Queue[logging.LogRecord] = queue.Queue()
        enqueued = default_task_backend.enqueue(log_message, args=["hello"])
        worker = WorkerProcess(
            thread_count=1,
            max_tasks=1,
            backend_alias="default",
            queues=("default",),
            log_queue=log_queue,
        )
        worker.shutdown_requested.set()
        custom_logging = {
            "version": 1,
            "disable_existing_loggers": False,
            "loggers": {
                "threadmill": {"level": "INFO"},
                "django.tasks": {"level": "INFO"},
            },
        }
        with override_settings(LOGGING=custom_logging):
            worker.run()

        records = []
        while not log_queue.empty():
            records.append(log_queue.get_nowait())
        task_records = [
            record
            for record in records
            if record.name == "django.tasks" and enqueued.id in record.getMessage()
        ]
        assert (
            sum("state=RUNNING" in record.getMessage() for record in task_records) == 1
        )
        assert (
            sum("state=SUCCESSFUL" in record.getMessage() for record in task_records)
            == 1
        )

    def test_record_task__increments_count(self):
        """record_task increments task_count."""
        worker = _make_worker(max_tasks=5)
        worker.lock = threading.Lock()
        worker.expired = threading.Event()
        worker.record_task()
        assert worker.task_count == 1

    def test_record_task__sets_expired_when_max_reached(self):
        """record_task sets expired event when max_tasks is reached."""
        worker = _make_worker(max_tasks=1)
        worker.lock = threading.Lock()
        worker.expired = threading.Event()
        worker.record_task()
        assert worker.expired.is_set()

    def test_record_task__noop_when_max_tasks_is_none(self):
        """record_task is a no-op when max_tasks is None."""
        worker = _make_worker(max_tasks=None)
        worker.lock = threading.Lock()
        worker.expired = threading.Event()
        worker.record_task()
        assert worker.task_count == 0
        assert not worker.expired.is_set()

    def test_record_task__noop_before_run_sets_lock_and_expired(self):
        """record_task is a safe no-op before run() initializes lock/expired."""
        worker = _make_worker(max_tasks=5)
        worker.record_task()
        assert worker.task_count == 0

    def test_shutdown_requested__is_settable(self):
        """shutdown_requested event can be set on an unstarted worker."""
        worker = _make_worker()
        worker.shutdown_requested.set()
        assert worker.shutdown_requested.is_set()

    def test_run__sends_log_records_to_the_queue(self):
        """Forward the log records of a worker to the executor queue."""
        log_queue: queue.Queue[logging.LogRecord] = queue.Queue()
        worker = WorkerProcess(
            thread_count=1,
            backend_alias="default",
            queues=("default",),
            log_queue=log_queue,
        )
        worker.shutdown_requested.set()
        custom_logging = {
            "version": 1,
            "disable_existing_loggers": False,
            "loggers": {
                "threadmill": {"level": "INFO"},
            },
        }
        with override_settings(LOGGING=custom_logging):
            worker.run()
            root_handlers = list(logging.getLogger().handlers)

        records = []
        while not log_queue.empty():
            records.append(log_queue.get_nowait())
        assert any(
            record.name == "threadmill.executor"
            and record.getMessage() == f"Starting worker process {worker.name}"
            for record in records
        )
        assert isinstance(root_handlers[0], QueueHandler)
        assert root_handlers[0].queue is log_queue

    def test_run__keeps_django_logging_without_queue(self):
        """Log through Django's handlers when no executor queue is configured."""
        stream = io.StringIO()
        custom_logging = {
            "version": 1,
            "disable_existing_loggers": False,
            "formatters": {
                "tagged": {"format": "DJANGO %(levelname)s %(name)s %(message)s"},
            },
            "handlers": {
                "memory": {
                    "class": "logging.StreamHandler",
                    "stream": stream,
                    "formatter": "tagged",
                },
            },
            "loggers": {
                "threadmill": {
                    "handlers": ["memory"],
                    "level": "INFO",
                    "propagate": False,
                },
            },
        }
        worker = WorkerProcess(
            thread_count=1,
            backend_alias="default",
            queues=("default",),
        )
        worker.shutdown_requested.set()
        with override_settings(LOGGING=custom_logging):
            worker.run()

        assert (
            f"DJANGO INFO threadmill.executor Starting worker process {worker.name}"
            in stream.getvalue()
        )
        assert not any(
            isinstance(root_handler, QueueHandler)
            for root_handler in logging.getLogger().handlers
        )

    def test_run__exits_when_prefetcher_fails(self, monkeypatch):
        """Exit with SystemExit(1) after the prefetcher recorded a fetch failure."""
        monkeypatch.setattr(
            "threadmill.executor.WorkerProcess.task_wait_timeout",
            datetime.timedelta(seconds=0.01),
        )
        worker = WorkerProcess(
            thread_count=1,
            backend_alias="stub",
            queues=("default",),
        )

        with pytest.raises(SystemExit) as exit_info:
            worker.run()

        assert exit_info.value.code == 1
        assert worker.prefetcher is not None
        assert isinstance(worker.prefetcher.completion.exception(), RuntimeError)

    def test_run__waits_for_running_task_after_timed_join(self, monkeypatch):
        """Wait for a running task when a timed join would have returned early."""
        monkeypatch.setattr(
            "threadmill.executor.WorkerProcess.task_wait_timeout",
            datetime.timedelta(seconds=0.01),
        )
        backend = default_task_backend
        enqueued = backend.enqueue(echo, args=["drained"])
        worker = _make_worker()
        consumer_threads: list[WorkerThread] = []
        task_started = threading.Event()
        task_release = threading.Event()
        original_start = WorkerThread.start
        original_join = threading.Thread.join
        original_execute = WorkerThread.execute_task_result

        def start(self):
            original_start(self)
            consumer_threads.append(self)

        def join(self, timeout=None):
            # Emulate a timed join that returned with the task still running.
            if timeout is not None:
                return
            original_join(self, timeout)

        def execute_task_result(self, task_result):
            task_started.set()
            task_release.wait(5)
            return original_execute(self, task_result)

        def release_task():
            assert task_started.wait(5)
            # Leave an early-returning run() time to return with the task in flight.
            time.sleep(0.2)
            task_release.set()
            worker.shutdown_requested.set()

        monkeypatch.setattr(WorkerThread, "start", start)
        monkeypatch.setattr(threading.Thread, "join", join)
        monkeypatch.setattr(WorkerThread, "execute_task_result", execute_task_result)
        releaser = threading.Thread(target=release_task)
        releaser.start()

        worker.run()

        assert not consumer_threads[0].is_alive()
        original_join(releaser, 5)
        assert task_release.is_set()
        assert backend.get_result(enqueued.id).status is TaskResultStatus.SUCCESSFUL

    def test_run__child_exits_non_zero_on_prefetch_failure(self):
        """A child whose prefetcher failed exits non-zero and logs the failure."""
        log_queue = multiprocessing.Queue()
        original_start_method = multiprocessing.get_start_method()
        multiprocessing.set_start_method("spawn", force=True)
        try:
            worker = WorkerProcess(
                thread_count=1,
                backend_alias="stub",
                queues=("default",),
                log_queue=log_queue,
            )

            worker.start()
            worker.join(timeout=5)
            if worker.is_alive():
                worker.terminate()
        finally:
            multiprocessing.set_start_method(original_start_method, force=True)

        assert worker.exitcode == 1
        message = log_queue.get(timeout=1).getMessage()
        assert message.startswith(
            f"Worker process {worker.name} exits after a fetch failure"
        )
        assert "RuntimeError" in message

    def test_run__reports_fetch_failure_once(self):
        """Report a child's fetch failure in exactly one traceback."""
        log_queue = multiprocessing.Queue()
        original_start_method = multiprocessing.get_start_method()
        multiprocessing.set_start_method("spawn", force=True)
        try:
            worker = WorkerProcess(
                thread_count=1,
                backend_alias="stub",
                queues=("default",),
                log_queue=log_queue,
            )

            worker.start()
            worker.join(timeout=5)
            if worker.is_alive():
                worker.terminate()
        finally:
            multiprocessing.set_start_method(original_start_method, force=True)

        assert worker.exitcode == 1
        records = []
        while not log_queue.empty():
            records.append(log_queue.get(timeout=1))
        error_records = [
            record for record in records if record.levelno >= logging.ERROR
        ]
        assert len(error_records) == 1
        assert (
            error_records[0].getMessage().count("Traceback (most recent call last):")
            == 1
        )


class TestWorkerThread:
    """Tests for the WorkerThread class."""

    pytestmark = pytest.mark.django_db(transaction=True)

    @pytest.fixture(autouse=True)
    def fast_task_wait(self, monkeypatch):
        """Shorten the buffer wait so drained run() tests return quickly."""
        monkeypatch.setattr(
            "threadmill.executor.WorkerProcess.task_wait_timeout",
            datetime.timedelta(seconds=0.01),
        )

    @pytest.fixture
    def sentry_events(self, monkeypatch):
        """Capture Sentry events emitted while running tasks."""
        stub = StubSentryEvents()
        monkeypatch.setattr(sentry_module, "sentry_sdk", stub)
        return stub

    def test_execute_task_result__successful_execution(self):
        """execute_task_result runs a task and returns SUCCESSFUL result."""
        result = WorkerThread(
            worker=_make_worker(), index=0, backend=default_task_backend
        ).execute_task_result(_task_result(echo, 42))
        assert result.status == TaskResultStatus.SUCCESSFUL
        assert result.started_at is not None
        assert result.finished_at is not None
        assert result._return_value == 42

    def test_execute_task_result__failed_execution(self):
        """execute_task_result returns FAILED result when task raises."""
        result = WorkerThread(
            worker=_make_worker(), index=0, backend=default_task_backend
        ).execute_task_result(_task_result(boom))
        assert result.status == TaskResultStatus.FAILED
        assert len(result.errors) == 1
        assert "ValueError" in result.errors[0].exception_class_path

    def test_execute_task_result__sends_task_finished_inside_exception_handler(self):
        """Send task_finished while receivers can still read the exception."""
        exception_types = []

        def record_exception_type(sender, task_result, **kwargs):
            exception_types.append(sys.exc_info()[0])

        task_finished.connect(record_exception_type)
        try:
            WorkerThread(
                worker=_make_worker(), index=0, backend=default_task_backend
            ).execute_task_result(_task_result(boom))
        finally:
            task_finished.disconnect(record_exception_type)

        assert exception_types == [ValueError]

    def test_execute_task_result__preserves_worker_ids(self):
        """execute_task_result preserves worker_ids set by acquire."""
        thread = WorkerThread(
            worker=_make_worker(), index=0, backend=default_task_backend
        )
        task_result = _task_result(echo, 1)
        task_result = dataclasses.replace(task_result, worker_ids=["pre-set-worker"])
        result = thread.execute_task_result(task_result)
        assert result.worker_ids == ["pre-set-worker"]

    def test_execute_task_result__logs_info_records(self, caplog):
        """Log task start and finish records on the Django task logger."""
        caplog.set_level(logging.INFO, logger="django.tasks")
        task_result = _task_result(log_message, "hello")
        WorkerThread(
            worker=_make_worker(), index=0, backend=default_task_backend
        ).execute_task_result(task_result)

        records = [record for record in caplog.records if record.name == "django.tasks"]
        start_record = next(
            record
            for record in records
            if "state=RUNNING" in record.getMessage()
            and "queue=default" in record.getMessage()
        )
        assert task_result.id in start_record.getMessage()
        assert task_result.task.module_path in start_record.getMessage()
        assert "backend=default" in start_record.getMessage()
        assert "attempt=0" in start_record.getMessage()

        finish_record = next(
            record
            for record in records
            if "state=SUCCESSFUL" in record.getMessage()
            and "queue=default" in record.getMessage()
        )
        assert task_result.id in finish_record.getMessage()
        assert task_result.task.module_path in finish_record.getMessage()
        assert "backend=default" in finish_record.getMessage()
        assert "attempt=0" in finish_record.getMessage()
        assert "duration_ms=" in finish_record.getMessage()

    def test_execute_task_result__logs_error_record_on_failure(self, caplog):
        """Log a failed task record on the Django task logger."""
        caplog.set_level(logging.INFO, logger="django.tasks")
        task_result = _task_result(boom)
        WorkerThread(
            worker=_make_worker(), index=0, backend=default_task_backend
        ).execute_task_result(task_result)

        error_record = next(
            record
            for record in caplog.records
            if record.name == "django.tasks"
            and "state=FAILED" in record.getMessage()
            and "queue=default" in record.getMessage()
        )
        assert task_result.id in error_record.getMessage()
        assert task_result.task.module_path in error_record.getMessage()
        assert "backend=default" in error_record.getMessage()
        assert "attempt=0" in error_record.getMessage()
        assert "duration_ms=" in error_record.getMessage()
        assert error_record.exc_info

    def test_call_task__calls_function_with_args(self):
        """call_task invokes the task function with args and kwargs."""
        result = WorkerThread.call_task(_task_result(_add, 1, y=2))
        assert result == 3

    def test_call_task__passes_context_when_takes_context(self):
        """call_task passes TaskContext when task.takes_context is True."""
        result = WorkerThread.call_task(_task_result(_context_captor))
        assert isinstance(result, TaskContext)

    def test_call_task__runs_async_function(self):
        """call_task runs async task functions with asyncio.run."""
        result = WorkerThread.call_task(_task_result(_async_task))
        assert result == 99

    def test_run__requeues_failed_task_with_retry(self, sentry_events) -> None:
        """run() requeues a FAILED task and reports its retry as handled."""
        enqueued = default_task_backend.enqueue(boom_with_retry, args=[])
        (acquired,) = default_task_backend.acquire(
            timeout=datetime.timedelta(seconds=1), worker="test-worker"
        )

        _prefetched_thread(acquired).run()

        # The task should have been requeued to the deferred set, not acknowledged
        from threadmill.backends.redis import RedisTaskBackend

        deferred_key = RedisTaskBackend.DEFERRED_KEY.format(
            prefix=default_task_backend.key_prefix, queue_name="default"
        )
        assert default_task_backend.client.zscore(deferred_key, enqueued.id) is not None

        [(event, _)] = sentry_events.events
        mechanism = event["exception"]["values"][-1]["mechanism"]
        assert mechanism["handled"] is True

    def test_run__acknowledges_failed_task_without_retry(self, sentry_events) -> None:
        """run() acknowledges a FAILED task and reports it as unhandled."""
        enqueued = default_task_backend.enqueue(boom_no_retry, args=[])
        (acquired,) = default_task_backend.acquire(
            timeout=datetime.timedelta(seconds=1), worker="test-worker"
        )

        _prefetched_thread(acquired).run()

        # The task should be acknowledged (FAILED result, not in deferred)
        from threadmill.backends.redis import RedisTaskBackend

        deferred_key = RedisTaskBackend.DEFERRED_KEY.format(
            prefix=default_task_backend.key_prefix, queue_name="default"
        )
        assert default_task_backend.client.zscore(deferred_key, enqueued.id) is None

        result = default_task_backend.get_result(enqueued.id)
        assert result.status == TaskResultStatus.FAILED

        [(event, _)] = sentry_events.events
        mechanism = event["exception"]["values"][-1]["mechanism"]
        assert mechanism["handled"] is False

    def test_run__acknowledges_failed_task_when_callback_raises(self) -> None:
        """run() acknowledges a FAILED task when the retry callback raises."""
        enqueued = default_task_backend.enqueue(boom_retry_raises, args=[])
        (acquired,) = default_task_backend.acquire(
            timeout=datetime.timedelta(seconds=1), worker="test-worker"
        )

        _prefetched_thread(acquired).run()

        from threadmill.backends.redis import RedisTaskBackend

        deferred_key = RedisTaskBackend.DEFERRED_KEY.format(
            prefix=default_task_backend.key_prefix, queue_name="default"
        )
        assert default_task_backend.client.zscore(deferred_key, enqueued.id) is None

        result = default_task_backend.get_result(enqueued.id)
        assert result.status == TaskResultStatus.FAILED

    def test_run__returns_when_buffer_drained_and_completion_done(self) -> None:
        """run() returns once the buffer is drained and the prefetcher completed."""
        worker = _make_worker(max_tasks=1)
        worker.lock = threading.Lock()
        worker.expired = threading.Event()
        prefetcher = TaskPrefetcher(
            worker=worker, backend=default_task_backend, prefetch_count=1
        )
        prefetcher.completion.set_result(None)
        worker.prefetcher = prefetcher

        WorkerThread(worker=worker, index=0, backend=default_task_backend).run()

    def test_run__waits_for_buffer_until_completion_done(self, monkeypatch) -> None:
        """run() keeps polling an empty buffer while the prefetcher is alive."""
        monkeypatch.setattr(
            "threadmill.executor.WorkerProcess.task_wait_timeout",
            datetime.timedelta(seconds=0.01),
        )
        worker = _make_worker(max_tasks=1)
        worker.lock = threading.Lock()
        worker.expired = threading.Event()
        prefetcher = TaskPrefetcher(
            worker=worker, backend=default_task_backend, prefetch_count=1
        )
        completion = CountingFuture()
        prefetcher.completion = completion
        worker.prefetcher = prefetcher

        reader = threading.Thread(
            target=WorkerThread(
                worker=worker, index=0, backend=default_task_backend
            ).run,
            daemon=True,
        )
        reader.start()
        deadline = time.monotonic() + 2
        while completion.checks < 1 and time.monotonic() < deadline:
            time.sleep(0.005)
        assert reader.is_alive()

        completion.set_result(None)
        reader.join(timeout=1)

        assert not reader.is_alive()
        assert completion.checks >= 2


class TestTaskPrefetcher:
    """Tests for the TaskPrefetcher thread."""

    def test_run__buffers_until_stop_requested(self):
        """Fill the buffer from batches and poll again after an empty acquire."""
        first = _task_result(echo, 1)
        second = _task_result(echo, 2)
        backend = StubPrefetchBackend(
            TimeoutError("drained"), [first, second], TimeoutError("drained")
        )
        prefetcher = _make_prefetcher(backend, prefetch_count=4)
        thread = threading.Thread(target=prefetcher.run)
        thread.start()
        try:
            deadline = time.monotonic() + 2
            while prefetcher.task_buffer.qsize() < 2 and time.monotonic() < deadline:
                time.sleep(0.01)
            assert prefetcher.task_buffer.qsize() == 2
        finally:
            prefetcher.stop_requested.set()
            thread.join(timeout=2)
        assert not thread.is_alive()
        assert prefetcher.completion.done()
        assert prefetcher.completion.exception() is None
        assert [prefetcher.task_buffer.get_nowait().id for _ in range(2)] == [
            first.id,
            second.id,
        ]
        assert all(call["count"] == 4 for call in backend.calls)

    def test_run__continue_after_stale_task_reference(self):
        """A stale task reference is discarded without stopping the prefetcher."""
        stale = default_task_backend.enqueue(echo, args=[1])
        healthy = default_task_backend.enqueue(echo, args=[2])
        task_key = default_task_backend.TASK_KEY.format(
            prefix=default_task_backend.key_prefix, task_id=stale.id
        )
        payload = json.loads(default_task_backend.client.hget(task_key, "data"))
        payload["task"]["func"] = "tests.testapp.tasks.gone_from_the_code_base"
        default_task_backend.client.hset(task_key, "data", json.dumps(payload))

        prefetcher = _make_prefetcher(default_task_backend, prefetch_count=2)
        prefetcher.worker.shutdown_requested.set()
        prefetcher.run()

        assert prefetcher.completion.exception() is None
        assert prefetcher.task_buffer.get_nowait().id == healthy.id

    def test_run__stops_on_expired(self):
        """Return immediately when the worker has already expired."""
        backend = StubPrefetchBackend()
        prefetcher = _make_prefetcher(backend)

        prefetcher.worker.expired.set()
        prefetcher.run()

        assert prefetcher.completion.done()
        assert prefetcher.completion.exception() is None
        assert backend.calls == []

    def test_run__stops_on_stop_requested(self):
        """Return immediately when a stop was requested before the loop starts."""
        backend = StubPrefetchBackend()
        prefetcher = _make_prefetcher(backend)

        prefetcher.stop_requested.set()
        prefetcher.run()

        assert prefetcher.completion.done()
        assert backend.calls == []

    def test_run__acquires_a_full_buffer(self):
        """Acquire a full buffer; the worker budget only stops the loop."""
        task_result = _task_result(echo, 1)
        backend = StubPrefetchBackend([task_result])
        prefetcher = _make_prefetcher(backend, prefetch_count=5)

        prefetcher.worker.shutdown_requested.set()
        prefetcher.run()

        assert backend.calls[0]["count"] == 5
        assert prefetcher.task_buffer.get_nowait().id == task_result.id
        assert len(backend.calls) == 1
        assert prefetcher.completion.done()

    def test_run__stops_after_batch_when_shutdown_requested(self):
        """Buffer one final batch, then stop when a shutdown was requested."""
        first = _task_result(echo, 1)
        second = _task_result(echo, 2)
        backend = StubPrefetchBackend([first, second])
        prefetcher = _make_prefetcher(backend, prefetch_count=2)

        prefetcher.worker.shutdown_requested.set()
        prefetcher.run()

        assert [prefetcher.task_buffer.get_nowait().id for _ in range(2)] == [
            first.id,
            second.id,
        ]
        assert len(backend.calls) == 1
        assert prefetcher.completion.done()

    def test_run__stops_on_empty_when_exit_empty(self):
        """Break out of the fetch loop when the queue drained and exit_empty is set."""
        backend = StubPrefetchBackend(TimeoutError("drained"))
        prefetcher = _make_prefetcher(backend, exit_empty=True)

        prefetcher.run()

        assert len(backend.calls) == 1
        assert prefetcher.completion.done()
        assert prefetcher.completion.exception() is None

    def test_run__stops_on_empty_when_shutdown_requested(self):
        """Break out of the fetch loop when a shutdown was requested."""
        backend = StubPrefetchBackend(queue.Empty("drained"))
        prefetcher = _make_prefetcher(backend)

        prefetcher.worker.shutdown_requested.set()
        prefetcher.run()

        assert len(backend.calls) == 1
        assert prefetcher.completion.done()

    def test_run__records_failure_on_completion(self):
        """Record a fetch failure on the completion future without raising."""
        failure = RuntimeError("backend unavailable")
        prefetcher = _make_prefetcher(StubPrefetchBackend(failure))

        prefetcher.run()

        assert prefetcher.completion.done()
        assert prefetcher.completion.exception() is failure

    def test_run__resolves_completion_on_base_exception(self):
        """Resolve the completion future when a BaseException escapes the fetch."""
        prefetcher = _make_prefetcher(StubPrefetchBackend(KeyboardInterrupt("stop")))

        with pytest.raises(KeyboardInterrupt):
            prefetcher.run()

        assert prefetcher.completion.done()
        assert prefetcher.completion.exception() is None

    def test_buffer__returns_false_when_full_and_stop_requested(self):
        """Abandon a full buffer as soon as the prefetcher must stop."""
        buffered = _task_result(echo, 1)
        overflow = _task_result(echo, 2)
        backend = StubPrefetchBackend([overflow])
        prefetcher = _make_prefetcher(backend, prefetch_count=1)
        prefetcher.buffer(buffered)

        thread = threading.Thread(target=prefetcher.run)
        thread.start()
        try:
            time.sleep(0.2)
        finally:
            prefetcher.stop_requested.set()
            thread.join(timeout=3)

        assert not thread.is_alive()
        assert prefetcher.completion.done()
        assert prefetcher.completion.exception() is None
        assert prefetcher.task_buffer.qsize() == 1
        assert prefetcher.task_buffer.get_nowait().id == buffered.id

    def test_buffer__returns_true_when_space_available(self):
        """Buffer a task result when the queue has room."""
        task_result = _task_result(echo, 1)
        prefetcher = _make_prefetcher(StubPrefetchBackend())

        assert prefetcher.buffer(task_result) is True
        assert prefetcher.task_buffer.get_nowait().id == task_result.id

    def test_buffer__dispatches_in_lease_order(self):
        """Hand out the tasks in the order the fetcher leased them."""
        leased = [
            _task_result(dataclasses.replace(echo, priority=priority), value)
            for value, priority in enumerate((1, 5, 3, 5))
        ]
        prefetcher = _make_prefetcher(StubPrefetchBackend())

        for task_result in leased:
            assert prefetcher.buffer(task_result) is True

        assert [prefetcher.task_buffer.get_nowait().id for _ in range(4)] == [
            task_result.id for task_result in leased
        ]
