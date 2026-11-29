"""Tests for creating the bundled Sentry dashboard."""

import io
import json

import pytest

from threadmill import sentry_dashboard


def test_load_template__contains_worker_widgets() -> None:
    """The bundled template includes the worker pool widgets."""
    titles = {widget["title"] for widget in sentry_dashboard.load_template()["widgets"]}

    assert {
        "Worker Pods",
        "Worker Pods Total",
        "Worker Processes",
        "Worker Threads",
        "Worker Restarts",
        "Worker Restarts Total",
    } <= titles


def test_create_dashboard__posts_bundled_template(monkeypatch) -> None:
    """Post the template with the configured project and environment."""
    captured = {}

    def urlopen(request, timeout):
        captured["request"] = request
        captured["timeout"] = timeout
        return io.BytesIO(
            json.dumps({"url": "https://sentry.io/dashboard/1/"}).encode("utf-8")
        )

    monkeypatch.setattr(sentry_dashboard.urllib.request, "urlopen", urlopen)

    url = sentry_dashboard.create_dashboard(
        organization="acme",
        project_ids=[1],
        environment=["production"],
        auth_token="token",
        api_url="https://de.sentry.io/",
    )

    assert url == "https://sentry.io/dashboard/1/"
    request = captured["request"]
    assert request.full_url == (
        "https://de.sentry.io/api/0/organizations/acme/dashboards/"
    )
    assert request.get_method() == "POST"
    assert request.get_header("Authorization") == "Bearer token"
    assert request.get_header("Content-type") == "application/json"
    assert captured["timeout"] == 30
    payload = json.loads(request.data)
    assert payload["projects"] == [1]
    assert payload["environment"] == ["production"]
    assert payload["title"] == "Threadmill Tasks and Workers"


def test_create_dashboard__rejects_non_http_url() -> None:
    """Reject API URLs that could use a non-HTTP scheme."""
    with pytest.raises(ValueError, match="Invalid API URL"):
        sentry_dashboard.create_dashboard(
            organization="acme",
            project_ids=[1],
            environment=[],
            auth_token="token",
            api_url="file:///tmp/dashboard",
        )
