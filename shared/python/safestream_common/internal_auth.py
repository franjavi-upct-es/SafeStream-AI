# shared/python/safestream_common/internal_auth.py
"""Bearer-token guard for internal endpoints (worker `/v1/embed`,
`/v1/explain`), called only by the api-gateway on the private network.

The token is compared in constant time; a missing or wrong token is a 401.
These endpoints are never routed through the public gateway.
"""

import hmac
from typing import Annotated, Any

from fastapi import Depends, HTTPException, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import SecretStr

MIN_TOKEN_CHARS = 24


def bearer_token_guard(token: SecretStr) -> Any:
    """A FastAPI dependency that admits only `Authorization: Bearer <token>`."""
    expected = token.get_secret_value().encode()
    if len(expected) < MIN_TOKEN_CHARS:
        raise ValueError(
            f"internal tokens need at least {MIN_TOKEN_CHARS} characters"
        )
    bearer = HTTPBearer(auto_error=False)

    def authorised(
        credentials: Annotated[
            HTTPAuthorizationCredentials | None, Depends(bearer)
        ],
    ) -> None:
        given = (credentials.credentials if credentials else "").encode()
        if not hmac.compare_digest(given, expected):
            raise HTTPException(
                status.HTTP_401_UNAUTHORIZED,
                "invalid or missing bearer token",
                headers={"WWW-Authenticate": "Bearer"},
            )

    return Depends(authorised)
