"""Modal dialogs for inspector queue actions and dashboard upload."""

import os

from textual.app import ComposeResult
from textual.containers import Vertical, VerticalScroll
from textual.events import Key
from textual.screen import ModalScreen
from textual.widgets import Button, Input, Label


class ConfirmScreen(ModalScreen[bool]):
    """Yes/no confirmation: Enter confirms, Esc cancels."""

    def __init__(self, prompt: str, *, danger: bool = False) -> None:
        super().__init__()
        self._prompt = prompt
        self._danger = danger

    def compose(self) -> ComposeResult:
        with Vertical(id="dialog", classes="danger" if self._danger else "warning"):
            yield Label(self._prompt, id="prompt")
            yield Label("Press Enter to confirm, Esc to cancel.", id="instruction")

    def on_key(self, event: Key) -> None:
        match event.key:
            case "enter":
                self.dismiss(True)
            case "escape":
                self.dismiss(False)


class PurgeScreen(ModalScreen[bool]):
    """Type the queue name to confirm a purge."""

    def __init__(self, queue_name: str) -> None:
        super().__init__()
        self._queue_name = queue_name

    def compose(self) -> ComposeResult:
        with Vertical(id="dialog", classes="danger"):
            yield Label(f"Purge queue [bold]{self._queue_name}[/bold]?", id="prompt")
            yield Label(
                "Type the queue name to confirm, Esc to cancel.", id="instruction"
            )
            yield Input(placeholder=self._queue_name, id="confirm-input")

    def on_input_submitted(self, event: Input.Submitted) -> None:
        if event.value == self._queue_name:
            self.dismiss(True)

    def on_key(self, event: Key) -> None:
        if event.key == "escape":
            self.dismiss(False)


class SentryDashboardScreen(ModalScreen[dict[str, str] | None]):
    """Prompt for credentials and target settings, prefilled from the environment."""

    def compose(self) -> ComposeResult:
        with Vertical(id="dialog", classes="warning"):
            yield Label("Create the Sentry dashboard", id="prompt")
            with VerticalScroll():
                yield Label("Auth token")
                yield Input(
                    value=os.environ.get("SENTRY_AUTH_TOKEN", ""),
                    password=True,
                    id="auth-token",
                )
                yield Label("Organization")
                yield Input(value=os.environ.get("SENTRY_ORG", ""), id="organization")
                yield Label("Project")
                yield Input(value=os.environ.get("SENTRY_PROJECT", ""), id="project")
                yield Label("Environment")
                yield Input(
                    value=os.environ.get("SENTRY_ENVIRONMENT", ""),
                    id="environment",
                )
                yield Label("API URL")
                yield Input(
                    value=os.environ.get("SENTRY_API_URL", "https://sentry.io"),
                    id="api-url",
                )
            yield Button("Create", variant="primary", id="create")
            yield Label(
                "Press Enter to create, Esc to cancel.",
                id="instruction",
            )

    def on_button_pressed(self, event: Button.Pressed) -> None:
        self._submit()

    def on_input_submitted(self, event: Input.Submitted) -> None:
        self._submit()

    def _submit(self) -> None:
        self.dismiss(
            {
                "auth_token": self.query_one("#auth-token", Input).value,
                "organization": self.query_one("#organization", Input).value,
                "project": self.query_one("#project", Input).value,
                "environment": self.query_one("#environment", Input).value,
                "api_url": self.query_one("#api-url", Input).value,
            }
        )

    def on_key(self, event: Key) -> None:
        if event.key == "escape":
            self.dismiss(None)
