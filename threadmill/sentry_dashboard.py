"""Create the Threadmill Sentry dashboard from the bundled template."""

import importlib.resources
import json
import urllib.request


def load_template() -> dict:
    """Read the dashboard definition shipped inside the installed package."""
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
    api_url: str = "https://sentry.io",
) -> str:
    """
    Upload the bundled widget layout to Sentry and return the new URL.

    The API URL must use http or https; any other scheme raises ValueError.
    """
    template = load_template()
    template["projects"] = project_ids
    template["environment"] = environment
    api_url = api_url.rstrip("/")
    if not api_url.startswith(("http://", "https://")):
        message = "Invalid API URL"
        raise ValueError(message)
    # The API URL is operator-controlled and restricted to http and https.
    request = urllib.request.Request(  # noqa: S310
        f"{api_url}/api/0/organizations/{organization}/dashboards/",
        data=json.dumps(template).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {auth_token}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310
        return json.load(response)["url"]
