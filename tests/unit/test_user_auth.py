from datetime import UTC, datetime, timedelta
from typing import cast
from unittest.mock import AsyncMock
from uuid import uuid7

import jwt
import pytest
from aiip_kit.errors import DependencyUnavailableError, NotAuthenticatedError
from aiip_kit.service_auth.jwks import KeyResolver
from cryptography.hazmat.primitives.asymmetric import rsa
from redis.exceptions import ConnectionError as RedisConnectionError

from src.core.user_auth import JwtUserAuthenticator


@pytest.mark.asyncio
@pytest.mark.case(id="NTF-014")
async def test_signed_auth_access_token_requires_aiip_audience_and_live_session():
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    user_id, session_id = uuid7(), uuid7()
    now = datetime.now(UTC)

    class Keys:
        async def get(self, kid: str):
            return private_key.public_key() if kid == "test-key" else None

    sessions = AsyncMock()
    sessions.exists.return_value = 1
    authenticator = JwtUserAuthenticator(cast(KeyResolver, Keys()), sessions=sessions)

    def token(audience: str, token_use: str | None = None) -> str:
        claims = {
            "iss": "auth",
            "aud": audience,
            "sub": str(user_id),
            "sid": str(session_id),
            "iat": now,
            "exp": now + timedelta(minutes=5),
        }
        if token_use is not None:
            claims["token_use"] = token_use
        return jwt.encode(
            claims,
            private_key,
            algorithm="RS256",
            headers={"kid": "test-key"},
        )

    authorization = f"Bearer {token('aiip')}"
    principal = await authenticator.authenticate(authorization)
    assert principal.user_id == user_id
    assert principal.session_id == session_id
    with pytest.raises(NotAuthenticatedError):
        await authenticator.authenticate(f"Bearer {token('notifications')}")
    with pytest.raises(NotAuthenticatedError):
        await authenticator.authenticate(f"Bearer {token('aiip', 'service')}")
    sessions.exists.assert_awaited_once_with(f"auth:session:{session_id}")

    sessions.exists.return_value = 0
    with pytest.raises(NotAuthenticatedError):
        await authenticator.authenticate(authorization)
    sessions.exists.side_effect = RedisConnectionError()
    with pytest.raises(DependencyUnavailableError):
        await authenticator.authenticate(authorization)
