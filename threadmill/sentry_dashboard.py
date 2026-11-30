"""Create the Threadmill Sentry dashboard from the bundled template."""

import importlib.resources
import json
import urllib.request


def load_template() -> dict:
    """Return the bundled dashboard template."""
    return json.loads(
        importlib.resources.files(__package__)
        .joinpath("sentry_dashboard.json")
        .read_text(encoding="utf-8")
    )


def create_dashboard(
    *,
    organization: str,
    project_ids: list[int],
    environment: list[str],
    auth_token: str,
) -> str:
    """Create the dashboard in Sentry and return its URL."""
    template = load_template()
    template["projects"] = project_ids
    template["environment"] = environment
    request = urllib.request.Request(
        f"https://sentry.io/api/0/organizations/{organization}/dashboards/",
        data=json.dumps(template).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {auth_token}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310
        return json.load(response)["url"]
