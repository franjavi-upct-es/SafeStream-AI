# services/api-gateway/api_gateway/__main__.py
"""Entry point: `python -m api_gateway` or `api-gateway`."""

import uvicorn

from api_gateway.app import create_app
from api_gateway.config import AppSettings


def main() -> None:
    settings = AppSettings.from_env()
    uvicorn.run(
        create_app(settings),
        host="0.0.0.0",  # noqa: S104 - container interface; Compose binds the host side
        port=settings.gateway.http_port,
        log_config=None,
        access_log=False,
    )


if __name__ == "__main__":
    main()
