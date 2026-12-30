# services/mlops-worker/mlops_worker/__main__.py
"""Entry point: `python -m mlops_worker` or `mlops-worker`."""

import uvicorn

from mlops_worker.app import create_app
from mlops_worker.config import AppSettings


def main() -> None:
    settings = AppSettings.from_env()
    uvicorn.run(
        create_app(settings, exit_on_crash=True),
        host="0.0.0.0",  # noqa: S104 - container interface; Compose binds the host side
        port=settings.mlops.http_port,
        log_config=None,
        access_log=False,
    )


if __name__ == "__main__":
    main()
