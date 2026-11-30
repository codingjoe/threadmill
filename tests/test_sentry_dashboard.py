"""Tests for creating the bundled Sentry dashboard."""

import io
import json

from threadmill import sentry_dashboard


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
    )

    assert url == "https://sentry.io/dashboard/1/"
    request = captured["request"]
    assert request.full_url == "https://sentry.io/api/0/organizations/acme/dashboards/"
    assert request.get_header("Authorization") == "Bearer token"
    assert request.get_header("Content-type") == "application/json"
    assert captured["timeout"] == 30
    payload = json.loads(request.data)
    assert payload["projects"] == [1]
    assert payload["environment"] == ["production"]
    assert payload["title"] == "Threadmill Tasks and Workers"
