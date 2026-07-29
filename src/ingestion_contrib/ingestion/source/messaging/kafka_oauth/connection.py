"""
Source connection handler
"""

from typing import Optional, Union

from metadata.generated.schema.entity.automations.workflow import (
    Workflow as AutomationWorkflow,
)
from metadata.generated.schema.entity.services.connections.messaging.kafkaConnection import (
    KafkaConnection,
)
from metadata.generated.schema.entity.services.connections.messaging.redpandaConnection import (
    RedpandaConnection,
)
from metadata.generated.schema.entity.services.connections.testConnectionResult import (
    TestConnectionResult,
)
from metadata.ingestion.connections.connection import BaseConnection
from metadata.ingestion.ometa.ometa_api import OpenMetadata
from metadata.ingestion.source.messaging.kafka.connection import KafkaClient, get_connection, test_connection
from metadata.utils.constants import THREE_MIN
from metadata.utils.logger import ingestion_logger

from ingestion_contrib.ingestion.source.messaging.kafka_oauth.auth import KeycloakBearerAuth, get_oauth_config

logger = ingestion_logger()


class KafkaConnectionOauthFix(BaseConnection[KafkaConnection, KafkaClient]):
    """
    Extends the original kafka connection implementation by authenticating against an OAuth2 protected
    schema registry, which is essential for a working apicurio configuration.
    The OAuth2 client credentials are taken from the basicAuthUserInfo field in the form
    "<client id>:<client secret>", so that they stay encrypted within OpenMetadata.
    The remaining parameters need to be a json file with the following structure:
    {
        "<Schema Registry URL>": {
            "token-url": "<uri to an oauth2 token endpoint>",
            "scope": "<optional scope>"
        }
    }
    The file path needs to be provided as an environment variable named KAFKA_SCHEMA_REGISTRY_OAUTH_CONFIG_FILE_PATH
        or under the default path: "/etc/openmetadata-ingestion-contrib/kafka-schema-registry-oauth.json"
    Registries without an entry keep using the original authentication.
    """

    def __init__(self, service_connection: Union[KafkaConnection, RedpandaConnection]) -> None:
        logger.info("Custom KafkaConnectionOauthFix was instantiated")
        super().__init__(service_connection)

    def _build_auth(self, oauth_config: dict) -> KeycloakBearerAuth:
        connection = self.service_connection

        if not connection.basicAuthUserInfo:
            raise RuntimeError(
                f"Schema registry {connection.schemaRegistryURL} is configured for OAuth2, but no credentials "
                "were provided. Set 'basicAuthUserInfo' to '<client id>:<client secret>'")

        client_id, _, client_secret = connection.basicAuthUserInfo.get_secret_value().partition(":")
        if not client_id or not client_secret:
            raise RuntimeError("'basicAuthUserInfo' must be in the form of '<client id>:<client secret>'")

        return KeycloakBearerAuth(
            token_url=oauth_config["token-url"],
            client_id=client_id,
            client_secret=client_secret,
            scope=oauth_config.get("scope"),
        )

    def _get_client(self) -> KafkaClient:
        """
        Create connection
        """
        connection = self.service_connection

        client = get_connection(connection)
        if not client.schema_registry_client:
            return client

        oauth_config = get_oauth_config(str(connection.schemaRegistryURL))
        if not oauth_config:
            return client

        logger.info(f"Using OAuth2 authentication for schema registry {connection.schemaRegistryURL}")

        # every schema registry call is issued through this requests session, including the ones of the
        # AvroConsumer, which shares the client. Fail loudly if confluent-kafka ever changes its internals.
        rest_client = getattr(client.schema_registry_client, "_rest_client", None)
        if getattr(rest_client, "session", None) is None:
            raise RuntimeError(
                "Cannot attach OAuth2 authentication, expected the confluent-kafka schema registry client "
                "to provide '_rest_client.session'")
        rest_client.session.auth = self._build_auth(oauth_config)

        return client

    def test_connection(
            self,
            metadata: OpenMetadata,
            automation_workflow: Optional[AutomationWorkflow] = None,
            timeout_seconds: Optional[int] = THREE_MIN,
    ) -> TestConnectionResult:
        """
        Test connection. This can be executed either as part
        of a metadata workflow or during an Automation Workflow
        """
        return test_connection(
            metadata=metadata,
            client=self.client,
            service_connection=self.service_connection,
            automation_workflow=automation_workflow,
            timeout_seconds=timeout_seconds,
        )

    def get_connection_dict(self) -> dict:
        """
        Return the connection dictionary for this service.
        """
        schema_registry_url = self.service_connection.schemaRegistryURL
        return {
            "bootstrapServers": self.service_connection.bootstrapServers,
            "schemaRegistryURL": str(schema_registry_url) if schema_registry_url else None,
        }
