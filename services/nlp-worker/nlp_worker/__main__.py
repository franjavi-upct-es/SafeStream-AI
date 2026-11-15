# services/nlp-worker/nlp_worker/__main__.py
"""Entry point: `python -m nlp_worker` or `nlp-worker`."""

import uvicorn

from nlp_worker.config import AppSettings
from nlp_worker.app import create_app


def main() -> None:
    settings = AppSettings.from_env()
    uvicorn.run(
        create_app(settings, exit_on_crash=True),
        host="0.0.0.0",  # noqa: S104 - container interface; Compose binds the host side
        port=settings.worker.http_port,
        log_config=None,
        access_log=False,
    )


if __name__ == "__main__":
    main()
