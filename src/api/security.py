from typing import Annotated

from dishka.integrations.fastapi import FromDishka, inject
from fastapi import Cookie, Depends, Header, HTTPException, Request

from src.core.config.config import Config
from src.core.security import JwtUserAuthenticator
from src.core.security.service import AuthenticatedUser


@inject
async def principal(
    request: Request,
    authenticator: FromDishka[JwtUserAuthenticator],
    config: FromDishka[Config],
    authorization: Annotated[str | None, Header()] = None,
    access_token: Annotated[str | None, Cookie()] = None,
) -> AuthenticatedUser:
    if authorization is None and access_token:
        if (
            request.method in {"POST", "PUT", "PATCH", "DELETE"}
            and request.headers.get("origin") not in config.service.allowed_origins
        ):
            raise HTTPException(403, "security.origin_forbidden")
        authorization = f"Bearer {access_token}"
    return await authenticator.authenticate(authorization)


CurrentUser = Annotated[AuthenticatedUser, Depends(principal)]
