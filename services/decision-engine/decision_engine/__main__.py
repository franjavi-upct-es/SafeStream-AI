# services/decision-engine/decision_engine/__main__.py
"""Entry point: `python -m decision_engine` or `decision-engine`."""

import uvicorn

from decision_engine.app import create_app
from decision_engine.config import AppSettings


def main() -> None:
    settings = AppSettings.from_env()
    uvicorn.run(
        create_app(settings, exit_on_crash=True),
        host="0.0.0.0",  # noqa: S104 - container interface; Compose binds the host side
        port=settings.engine.http_port,
        log_config=None,
        access_log=False,
    )


if __name__ == "__main__":
    main()
