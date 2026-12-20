# services/embedding-worker/embedding_worker/__main__.py
"""Entry point: `python -m embedding_worker` or `embedding-worker`."""

import uvicorn

from embedding_worker.app import create_app
from embedding_worker.config import AppSettings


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
