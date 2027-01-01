from collections.abc import Awaitable
from dataclasses import dataclass, field
from typing import Protocol
from uuid import UUID

import jwt
from aiip_kit.access.checker import SESSION_PREFIX
from aiip_kit.access.model import Principal
from aiip_kit.errors import DependencyUnavailableError, NotAuthenticatedError
from aiip_kit.service_auth.jwks import KeyResolver
from aiip_kit.service_auth.verifier import bearer
from redis.exceptions import RedisError


@dataclass(frozen=True)
class AuthenticatedUser(Principal):
    access_token: str = field(repr=False, compare=False)


class SessionStore(Protocol):
    def exists(self, name: str, /) -> Awaitable[int]: ...


class JwtUserAuthenticator:
    def __init__(self, keys: KeyResolver, sessions: SessionStore, audience: str = "aiip") -> None:
        self._keys = keys
        self._sessions = sessions
        self._audience = audience

    async def authenticate(self, authorization: str | None) -> AuthenticatedUser:
        token = bearer(authorization)
        if token is None:
            raise NotAuthenticatedError
        try:
            kid = jwt.get_unverified_header(token).get("kid")
            key = await self._keys.get(kid) if isinstance(kid, str) else None
            if key is None:
                raise NotAuthenticatedError
            claims = jwt.decode(
                token,
                key,
                algorithms=["RS256"],
                issuer="auth",
                audience=self._audience,
                options={"require": ["iss", "aud", "sub", "sid", "iat", "exp"]},
            )
            if claims.get("token_use") == "service":
                raise NotAuthenticatedError
            principal = AuthenticatedUser(UUID(claims["sub"]), UUID(claims["sid"]), token)
        except (jwt.PyJWTError, ValueError, TypeError, KeyError) as exc:
            raise NotAuthenticatedError from exc
        try:
            session_exists = await self._sessions.exists(f"{SESSION_PREFIX}{principal.session_id}")
        except RedisError as exc:
            raise DependencyUnavailableError("dragonfly") from exc
        if not session_exists:
            raise NotAuthenticatedError
        return principal
