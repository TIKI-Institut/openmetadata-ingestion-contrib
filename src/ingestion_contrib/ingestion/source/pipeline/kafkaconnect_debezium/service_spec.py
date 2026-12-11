from metadata.utils.service_spec import BaseSpec

ServiceSpec = BaseSpec(
    metadata_source_class="ingestion_contrib.ingestion.source.pipeline.kafkaconnect_debezium.metadata.KafkaConnectDebeziumSource",
    connection_class="metadata.ingestion.source.pipeline.kafkaconnect.connection.KafkaConnectConnection",
)
