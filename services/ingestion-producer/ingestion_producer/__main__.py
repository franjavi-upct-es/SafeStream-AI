# services/ingestion-producer/ingestion_producer/__main__.py
"""Entry point: `python -m ingestion_producer` or `ingestion-producer`."""

import uvicorn

from ingestion_producer.app import create_app
from ingestion_producer.config import AppSettings


def main() -> None:
    settings = AppSettings.from_env()
    app = create_app(settings, exit_on_crash=True)
    uvicorn.run(
        app,
        # All interfaces inside the container; Compose decides what the host
        # exposes (HOST_BIND_ADDRESS)
        host="0.0.0.0",  # noqa: S104
        port=settings.producer.http_port,
        log_config=None,  # safestream_common.logging owns the format
        access_log=False,
        proxy_headers=False,
    )


if __name__ == "__main__":
    main()
