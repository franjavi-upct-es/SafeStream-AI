# services/cv-worker/cv_worker/__main__.py
"""Entry point: `python -m cv_worker` or `cv-worker`."""

import uvicorn

from cv_worker.app import create_app
from cv_worker.config import AppSettings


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
