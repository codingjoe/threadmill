<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://github.com/codingjoe/threadmill/raw/main/docs/images/logo-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="https://github.com/codingjoe/threadmill/raw/main/docs/images/logo-light.svg">
    <img alt="Threadmill: Durable high-performance backend for Django's task framework." src="https://github.com/codingjoe/threadmill/raw/main/docs/images/logo-light.svg">
  </picture>
<br>
  <a href="https://github.com/codingjoe/threadmill/">Documentation</a> |
  <a href="https://github.com/codingjoe/threadmill/issues/new/choose">Issues</a> |
  <a href="https://github.com/codingjoe/threadmill/releases">Changelog</a> |
  <a href="https://github.com/sponsors/codingjoe">Funding</a> 💚
</p>

# Threadmill [![PyPI Version](https://img.shields.io/pypi/v/threadmill.svg)](https://pypi.python.org/pypi/threadmill/) [![Test Coverage](https://codecov.io/gh/codingjoe/threadmill/branch/main/graph/badge.svg)](https://codecov.io/gh/codingjoe/threadmill) [![GitHub License](https://img.shields.io/github/license/codingjoe/threadmill)](https://raw.githubusercontent.com/codingjoe/threadmill/main/LICENSE)

**Durable high-performance backend for Django's task framework.**

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://github.com/codingjoe/threadmill/raw/main/docs/images/backend-comparison-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="https://github.com/codingjoe/threadmill/raw/main/docs/images/backend-comparison-light.svg">
    <img alt="Tasks per second with one worker process each: Threadmill 19,954, Threadmill (GIL) 9,215, dramatiq 7,251, huey 6,254, celery 2,497, django-tasks-db 1,814, django-tasks-rq 84." src="https://github.com/codingjoe/threadmill/raw/main/docs/images/backend-comparison-light.svg">
  </picture>
</p>

## Design Principles

- **Durability** – Recover from any failures, even poorly written tasks.
- **Consistency** – Never lose data, even if someone unplugs the power or network.
- **Utilization** – Keep the CPU saturated with tasks, not with idle time or waiting for locks.

## Setup

You need to have [Django's Task framework][django-tasks] set up properly.

```console
uv add "threadmill[redis]"
```

Add `threadmill` to your `INSTALLED_APPS` in `settings.py`
and configure the task backend:

```python
# settings.py
import os

INSTALLED_APPS = [
    "threadmill",
    # ...
]

TASKS = {
    "default": {
        "BACKEND": "threadmill.backends.redis.RedisTaskBackend",
        "REDIS_URL": os.getenv("REDIS_URL", "redis://localhost:6379/0"),
    },
    # ...
}
```

Optionally, install the inspector dependency if you want the TUI:

```console
uv add "threadmill[inspector]"
```

Then launch the worker pool:

```console
uv run manage.py threadmill worker
```

## Usage

### Workers

The workers are inspired by Gunicorn, and the CLI is very similar.

#### Utilization

Depending on your workload, you can tweak the number of worker processes and the number of threads per process. Processes always run in parallel, because each one has its own interpreter. Threads share memory, so they are cheap, but whether they run in parallel depends on your interpreter:

- On a regular GIL build, Python runs in one thread at a time. Threads still overlap waiting for IO, but CPU-bound tasks do not speed up. Raising the thread count far above the queue depth can also leave processes idle, because each process prefetches a batch sized by its thread count.
- On a [free-threaded build](https://peps.python.org/pep-0779/), threads run truly in parallel, so CPU-bound tasks scale across cores without the cost of extra processes.

A pool on a free-threaded interpreter therefore reaches the same throughput with one process running many threads as with many processes running one thread each, while using a single Redis connection pool and one copy of your application state:

```console
uv run manage.py threadmill worker --workers 1 --threads 8
```

Threads all live in one process, so a crash or a `--max-tasks` recycle takes every thread down at once. One process per core, the default, confines that to a single process. Prefer threads when memory matters more than that isolation, and keep the default when it does not.

A free-threaded interpreter can be slower than a regular one for single-threaded work, so a GIL build stays the better choice for IO-bound tasks. Pick the interpreter that fits your workload rather than assuming free threading is an upgrade.

> [!WARNING]
> A C extension that does not declare free-threading support re-enables the GIL for the whole process, which silently costs you all thread parallelism. `hiredis` is a common offender: installing `redis[hiredis]` enables it on import. The worker logs a warning when it detects that the GIL was re-enabled.

#### Health

If your tasks leak memory, you can recycle (restart) the workers after a certain number of tasks have been processed:

```console
uv run manage.py threadmill worker --max-tasks 1000 --max-tasks-jitter 100
```

This will restart the workers after 1000 tasks have been processed, with a random jitter of up to 100 tasks to avoid all workers restarting at the same time.

The limit is soft. A worker drains its buffer and the batch in hand before it stops. It can then run about twice `--prefetch-count` tasks more than the configured maximum.

Should a worker crash or be killed, the pool will automatically restart it.

#### Shutdown

A graceful shutdown is possible with `SIGTERM` or a keyboard interrupt.
All workers finish the tasks they acquired and acknowledge them. This includes the tasks in their prefetch buffer.
A hard kill cannot be intercepted, so the lease reaper collects the buffered tasks after the lease expires.

You can use `--exit-empty` to exit immediately after all tasks have been processed,
which might be useful for draining a one-off queue.

#### Logging

By default, workers replace existing log handlers with a single `stdout` handler formatted as single-line JSON. You can pass `--log-format` to use a custom `logging.Formatter` format string instead.

To use your project's Django `LOGGING` configuration (such as custom handlers, filters, `NullHandler`s, or `structlog`) without Threadmill replacing handlers, pass `--use-django-logging`:

```console
uv run manage.py threadmill worker --use-django-logging
```

Worker lifecycle messages log under `threadmill.executor` and task lifecycle events log under `django.tasks`. You can also reuse Threadmill's JSON formatter inside Django's `LOGGING` setting:

```python
# settings.py
LOGGING = {
    "version": 1,
    "disable_existing_loggers": False,
    "formatters": {
        "json": {
            "()": "threadmill.executor.JsonFormatter",
        },
    },
    "handlers": {
        "console": {
            "class": "logging.StreamHandler",
            "stream": "ext://sys.stdout",
            "formatter": "json",
        },
    },
    "root": {
        "handlers": ["console"],
        "level": "INFO",
    },
}
```

> [!NOTE]
> Each worker process configures Django logging independently and writes directly to its handlers. When running multiple worker processes, use multiprocess-safe handlers such as `logging.StreamHandler` rather than shared file handlers like `RotatingFileHandler`, and set `"disable_existing_loggers": False` (or configure the `threadmill` logger explicitly) so `threadmill.executor` logs are not disabled when workers start.

### Inspector

![Inspector TUI screenshot](https://github.com/codingjoe/threadmill/raw/main/docs/images/TUI-screenshot.svg)

The optional TUI inspector lets you watch queues, tasks, and task details in real-time.
Install it with the `inspector` extra and launch it from a separate terminal:

```console
uv add "threadmill[inspector]"
uv run manage.py threadmill inspector
```

### Sentry Metrics

![Sentry Dashboard with metric graphs](https://github.com/codingjoe/threadmill/raw/main/docs/images/Sentry-metrics.png)

Threadmill emits [Sentry application metrics][sentry-metrics] when `sentry-sdk`
is installed. Install the extra:

```console
uv add "threadmill[sentry]"
```

| Metric                             | Type         | Attributes                                        | Meaning                                                                                                   |
| ---------------------------------- | ------------ | ------------------------------------------------- | --------------------------------------------------------------------------------------------------------- |
| `threadmill.queue.depth`           | gauge        | `queue`, `status` (ready, running, deferred)      | Tasks in a queue with status ready, running, or deferred                                                  |
| `threadmill.queue.ingress`         | counter      | `queue`                                           | Tasks that enter a queue                                                                                  |
| `threadmill.queue.egress`          | counter      | `queue`                                           | Tasks that finish an attempt                                                                              |
| `threadmill.worker.thread.count`   | gauge        | none                                              | Configured worker threads across live processes. Group by `server.address` to split nodes.                |
| `threadmill.worker.node.heartbeat` | counter      | none                                              | Node heartbeat. The value is the sample interval in minutes. `per_minute` gives the node count over time. |
| `threadmill.task.duration`         | distribution | `task`, `outcome` (successful, failed), `attempt` | Duration of one task attempt in milliseconds                                                              |

The inspector can create a dashboard from the bundled template.
Press `s` or use the command palette.

### Autoscaling

Threadmill exposes queue stats as JSON for KEDA's `metrics-api` scaler.
KEDA is a CNCF autoscaler for Kubernetes.

The `ready` value is the number of queued tasks that a worker can pick up now.

Include the URL in your project:

```python
# urls.py
from django.urls import include, path

urlpatterns = [
    path("threadmill/", include("threadmill.urls")),
]
```

Create the ScaledObject with the public URL and both queues:

```yaml
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: threadmill-workers
spec:
  scaleTargetRef:
    name: threadmill-workers
  triggers:
    - type: metrics-api
      metadata:
        url: "https://example.com/threadmill/queue-stats/?queue=emails&queue=reports"
        valueLocation: "ready"
        targetValue: "1000"
```

Use one endpoint per worker group.
Set `backend` to use another backend alias. It defaults to `default`.

Set `targetValue` to the ready backlog one replica can drain during your scale-up window.

### Redis Backend Options

> [!IMPORTANT]
> Threadmill requires Redis 7 or newer and a persistent configuration without eviction.
> The backend loads its atomic operations as a Redis Functions library on first use.

The `RedisTaskBackend` accepts the following options under `OPTIONS` in your
`TASKS` configuration:

| Option                     | Default                   | Description                                                                               |
| -------------------------- | ------------------------- | ----------------------------------------------------------------------------------------- |
| `lease_ttl`                | `timedelta(hours=1)`      | Max time from acquisition to acknowledgement before the task is retried or marked FAILED. |
| `result_ttl`               | `timedelta(days=1)`       | How long task results are retained before automatic removal.                              |
| `broker_interval`          | `timedelta(seconds=1)`    | Interval between background broker maintenance passes.                                    |
| `batch_size`               | `100`                     | Max tasks to move or reap per broker pass.                                                |
| `poll_interval`            | `timedelta(seconds=0.01)` | Base wait between idle acquire attempts, doubled after each empty poll.                   |
| `poll_max_interval`        | `timedelta(seconds=1)`    | Max wait between idle acquire attempts.                                                   |
| `redis_connection_retries` | `3`                       | Retries per command when its Redis connection fails before the error surfaces.            |

A task whose lease expired reaches the `retry` callback as an
`AcknowledgementTimeoutError` error, or is marked FAILED when nothing retries it.
A claimed task whose stored payload cannot be read any more is dropped with the
read error logged. A dropped task records no result, so it leaves the inspector
and cannot be requeued.
Keep `lease_ttl` above your worst-case runtime and above the time a task waits in a
prefetch buffer. A task that outlives its lease can still run, so a retry can run
at the same time. The acknowledgement of the lease holder wins. The late result
of an expired attempt is discarded.

All keys for one backend alias share a Redis Cluster hash tag (`{alias}`), so
every multi-key operation — including the cross-queue acquire — runs on a single
shard. Scale horizontally by running additional backend aliases, not by relying
on cross-slot operations.

### Retrying failed tasks

Pass a `retry` callback to `@task()` to retry failed tasks with a delay.
The callback receives a `TaskContext` — use `context.attempt` for the current
attempt count and `context.task_result.errors[-1]` for the latest error.
Return a `timedelta` to schedule the next attempt, or `None` to stop retrying.

Failed tasks are re-queued preserving their ID and error history; the broker
promotes them back to the ready queue once the delay elapses.

#### Built-in `ExponentialBackoff`

`threadmill.retry.ExponentialBackoff` provides a serializable exponential
backoff strategy out of the box. It caps the delay at `max_delay`, stops
after `max_retries` attempts, and only retries exceptions listed in
`expected_exceptions`.

```python
import datetime

from django.tasks import task
from requests import HTTPError

from threadmill.exceptions import AcknowledgementTimeoutError
from threadmill.retry import ExponentialBackoff


@task(
    retry=ExponentialBackoff(
        base_delay=datetime.timedelta(seconds=1),
        max_delay=datetime.timedelta(minutes=5),
        factor=2.0,
        max_retries=5,
        expected_exceptions=(HTTPError, AcknowledgementTimeoutError),
    )
)
def fetch_github_api(url: str): ...
```

#### Custom retry callbacks

For cases that need logic beyond what `ExponentialBackoff` supports,
write a callable that accepts a `TaskContext` and returns a `timedelta`
or `None`. Use `TaskError.exception_class` to filter by exception type:

```python
import datetime

from django.tasks import task
from django.tasks.base import TaskContext
from requests import HTTPError


def retry_on_rate_limit(context: TaskContext) -> datetime.timedelta | None:
    """Retry HTTP 429 responses with exponential backoff, up to 5 attempts."""
    if context.attempt >= 5:
        return None
    error = context.task_result.errors[-1]
    if not issubclass(error.exception_class, HTTPError):
        return None
    return min(
        datetime.timedelta(seconds=2**context.attempt),
        datetime.timedelta(seconds=60),
    )


@task(retry=retry_on_rate_limit)
def fetch_github_api(url: str): ...
```

## Sponsors

[![Sponsors](https://django.the-box.sh/sponsors/codingjoe/threadmill.svg)](https://github.com/sponsors/codingjoe)

[django-tasks]: https://docs.djangoproject.com/en/stable/topics/tasks/
[sentry-metrics]: https://docs.sentry.io/platforms/python/metrics/
