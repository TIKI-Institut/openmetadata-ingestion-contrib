import json
import os
import threading
import time
from typing import Optional

import requests
from metadata.utils.logger import ingestion_logger
from requests.auth import AuthBase

logger = ingestion_logger()

CONFIG_FILE_PATH_ENV_VARIABLE = "KAFKA_SCHEMA_REGISTRY_OAUTH_CONFIG_FILE_PATH"
DEFAULT_CONFIG_FILE_PATH = "/etc/openmetadata-ingestion-contrib/kafka-schema-registry-oauth.json"

TOKEN_EXPIRY_LEEWAY_SECONDS = 30
TOKEN_REQUEST_TIMEOUT_SECONDS = 10


class KeycloakBearerAuth(AuthBase):
    """
    Requests auth handler performing an OAuth2 client credentials grant.
    The access token is cached in memory and renewed shortly before it expires.
    """

    def __init__(self, token_url: str, client_id: str, client_secret: str, scope: Optional[str] = None) -> None:
        self._token_url = token_url
        self._client_id = client_id
        self._client_secret = client_secret
        self._scope = scope
        self._token: Optional[str] = None
        self._expires_at: float = 0.0
        self._lock = threading.Lock()

    def _fetch_token(self) -> str:
        payload = {
            "grant_type": "client_credentials",
            "client_id": self._client_id,
            "client_secret": self._client_secret,
        }
        if self._scope:
            payload["scope"] = self._scope

        response = requests.post(self._token_url, data=payload, timeout=TOKEN_REQUEST_TIMEOUT_SECONDS)
        response.raise_for_status()
        token_response: dict = response.json()

        if not token_response.get("access_token"):
            raise RuntimeError(f"Token endpoint {self._token_url} returned no 'access_token'")

        self._token = token_response["access_token"]
        # default to a short lifetime, so that a missing expires_in cannot pin a stale token
        self._expires_at = time.time() + float(token_response.get("expires_in", 60))
        return self._token

    def _get_token(self) -> str:
        # topics are ingested concurrently, so the token is refreshed under a lock
        with self._lock:
            if self._token and time.time() < self._expires_at - TOKEN_EXPIRY_LEEWAY_SECONDS:
                return self._token
            return self._fetch_token()

    def __call__(self, request):
        request.headers["Authorization"] = f"Bearer {self._get_token()}"
        return request


def get_oauth_config(schema_registry_url: str) -> Optional[dict]:
    """
    Get the OAuth2 parameters configured for a schema registry, or None if there are none,
    in which case the caller has to fall back to the original authentication.
    """
    config_file_path = os.environ.get(CONFIG_FILE_PATH_ENV_VARIABLE, DEFAULT_CONFIG_FILE_PATH)

    if not os.path.isfile(config_file_path):
        logger.debug(f"No schema registry OAuth2 configuration found at {config_file_path}")
        return None

    with open(config_file_path, "r") as config_file:
        oauth_config_parameters: dict = json.load(config_file)

    # registry urls are used as keys, ignore trailing slash differences
    registry_config = {key.rstrip("/"): value for key, value in oauth_config_parameters.items()}.get(
        schema_registry_url.rstrip("/"))

    if registry_config and not registry_config.get("token-url"):
        raise RuntimeError(f"Schema registry OAuth2 configuration for {schema_registry_url} is missing 'token-url'")

    return registry_config
