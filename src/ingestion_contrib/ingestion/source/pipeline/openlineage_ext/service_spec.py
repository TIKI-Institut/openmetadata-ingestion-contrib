from metadata.utils.service_spec import BaseSpec

ServiceSpec = BaseSpec(
    metadata_source_class="ingestion_contrib.ingestion.source.pipeline.openlineage_ext.metadata.OpenlineageExtSource",
    connection_class="metadata.ingestion.source.pipeline.openlineage.connection.OpenLineageConnection",
)
