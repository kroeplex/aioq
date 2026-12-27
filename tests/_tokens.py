"""ID tokens as Google makes them, signed with a key of the tests' own."""

import asyncio
import datetime
import google.auth.crypt
import google.auth.jwt
import httpx
import json
import time
from cryptography import x509
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

AUDIENCE = 'https://app.example.com/tasks'
EMAIL = 'app@my-project.iam.gserviceaccount.com'


class Issuer:
    """Makes tokens, and serves the public keys to check them with."""

    def __init__(self) -> None:
        self.fetch_count = 0
        self.can_be_reached = True
        self.response_text: str | None = None
        self.status_code = 200
        self.gate: asyncio.Event | None = None
        self.cache_control = 'public, max-age=1000'
        self.certs: dict[str, str] = {}
        self._signers: dict[str, google.auth.crypt.RSASigner] = {}
        self.add_key('key-1')

    def add_key(self, key_id: str, *, is_published: bool = True) -> None:
        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, 'issuer')])
        now = datetime.datetime.now(datetime.timezone.utc)
        cert = (
            x509.CertificateBuilder()
            .subject_name(name)
            .issuer_name(name)
            .public_key(key.public_key())
            .serial_number(1)
            .not_valid_before(now - datetime.timedelta(days=1))
            .not_valid_after(now + datetime.timedelta(days=1))
            .sign(key, hashes.SHA256())
        )
        private_pem = key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.TraditionalOpenSSL,
            serialization.NoEncryption(),
        )
        self._signers[key_id] = google.auth.crypt.RSASigner.from_string(  # type: ignore[no-untyped-call]
            private_pem.decode(), key_id=key_id
        )
        if is_published:
            self.certs[key_id] = cert.public_bytes(serialization.Encoding.PEM).decode()

    def make_token(self, key_id: str = 'key-1', **claims: object) -> str:
        now = int(time.time())
        payload = {
            'iss': 'https://accounts.google.com',
            'aud': AUDIENCE,
            'email': EMAIL,
            'email_verified': True,
            'iat': now,
            'exp': now + 3600,
            **claims,
        }
        token: bytes = google.auth.jwt.encode(self._signers[key_id], payload)  # type: ignore[no-untyped-call]
        return token.decode()

    async def _serve_certs(self, request: httpx.Request) -> httpx.Response:
        assert request.url == 'https://www.googleapis.com/oauth2/v1/certs'
        self.fetch_count += 1
        if self.gate is not None:
            await self.gate.wait()
        if not self.can_be_reached:
            raise httpx.ConnectError('No route.')

        return httpx.Response(
            self.status_code,
            headers={'Cache-Control': self.cache_control},
            text=self.response_text or json.dumps(self.certs),
        )

    def make_http_client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=httpx.MockTransport(self._serve_certs))
