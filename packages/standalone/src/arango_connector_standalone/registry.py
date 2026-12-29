"""Name -> factory maps for sources and sinks. This is the future plugin point.

A source factory receives the core settings and the state store, and loads its own
settings class with ``load_settings``, so its environment variables are only required
when that source is selected.

TODO(future): discover additional sources/sinks via package entry points.
"""

from __future__ import annotations

from collections.abc import Callable

from arango_connector.config import ConfigError, load_settings
from arango_connector_standalone.config import CoreSettings
from arango_connector_standalone.sinks.base import Sink
from arango_connector_standalone.sources.base import SourceAdapter
from arango_connector_standalone.state.base import StateStore

SourceFactory = Callable[[CoreSettings, StateStore], SourceAdapter]


SinkFactory = Callable[[CoreSettings], Sink]


def build_slack_adapter(settings: CoreSettings, state: StateStore) -> SourceAdapter:
    """Build the Slack Socket Mode adapter. Slack keeps no state; ``state`` is unused."""
    # Imported lazily so other sources don't pay for (or require) slack_bolt.
    from arango_connector.sources.slack.config import SlackSettings
    from arango_connector_standalone.sources.slack.adapter import SlackSocketModeAdapter

    slack = load_settings(SlackSettings)
    return SlackSocketModeAdapter(
        bot_token=slack.slack_bot_token.get_secret_value(),
        app_token=slack.slack_app_token.get_secret_value(),
        channel_ids=slack.slack_channel_ids,
    )


def build_gmail_adapter(settings: CoreSettings, state: StateStore) -> SourceAdapter:
    """Build the Gmail polling adapter. Its cursors live in ``state``."""
    from arango_connector.sources.gmail.auth import build_credentials
    from arango_connector.sources.gmail.client import GmailClient, GoogleGmailClient
    from arango_connector.sources.gmail.config import GmailSettings
    from arango_connector.sources.gmail.normalize import AttachmentOptions, NormalizeOptions
    from arango_connector_standalone.sources.gmail.adapter import GmailPollingAdapter

    gmail = load_settings(GmailSettings)

    def client_factory(mailbox: str) -> GmailClient:
        return GoogleGmailClient(
            build_credentials(
                gmail.gmail_auth_mode,
                mailbox,
                service_account_file=gmail.gmail_service_account_file,
                token_dir=gmail.gmail_oauth_token_dir,
            )
        )

    return GmailPollingAdapter(
        gmail.gmail_mailboxes,
        client_factory,
        state,
        include_labels=gmail.gmail_labels,
        exclude_labels=gmail.gmail_exclude_labels,
        options=NormalizeOptions(
            key_mode=gmail.gmail_key_mode,
            store_body=gmail.gmail_store_body,
            store_bcc=gmail.gmail_store_bcc,
            raw_mode=gmail.gmail_raw_mode,
        ),
        attachments=AttachmentOptions(
            mode=gmail.gmail_attachments,
            max_bytes=gmail.gmail_attachment_max_bytes,
            text_max_chars=gmail.gmail_attachment_text_max_chars,
        ),
        initial_sync=gmail.gmail_initial_sync,
        initial_lookback=gmail.gmail_initial_lookback,
        label_match=gmail.gmail_label_match,
        interval_seconds=gmail.gmail_poll_interval_seconds,
    )


def build_jira_adapter(settings: CoreSettings, state: StateStore) -> SourceAdapter:
    """Build the Jira Cloud polling adapter. Its cursors live in ``state``."""
    from arango_connector.sources.jira.client import JiraClient, RequestsJiraClient
    from arango_connector.sources.jira.config import JiraSettings
    from arango_connector_standalone.sources.jira.adapter import JiraPollingAdapter

    jira = load_settings(JiraSettings)

    def client_factory(should_stop: Callable[[], bool]) -> JiraClient:
        return RequestsJiraClient(
            jira.jira_base_url,
            jira.jira_email,
            jira.jira_api_token.get_secret_value(),
            page_size=jira.jira_page_size,
            should_stop=should_stop,
        )

    return JiraPollingAdapter(
        jira.jira_projects,
        client_factory,
        state,
        site=jira.jira_site,
        base_url=jira.jira_base_url,
        initial_sync=jira.jira_initial_sync,
        initial_lookback=jira.jira_initial_lookback,
        interval_seconds=jira.jira_poll_interval_seconds,
    )


def build_databricks_adapter(settings: CoreSettings, state: StateStore) -> SourceAdapter:
    """Build the Databricks polling adapter. Its cursors live in ``state``."""
    from arango_connector.sources.databricks.client import DeltaTableClient
    from arango_connector.sources.databricks.config import DatabricksSettings
    from arango_connector_standalone.sources.databricks.adapter import DatabricksPollingAdapter

    databricks = load_settings(DatabricksSettings)

    def client_factory() -> DeltaTableClient:
        if databricks.databricks_backend == "sql":
            from arango_connector.sources.databricks.databricks_sql import DatabricksSqlClient

            # host, http_path and token are checked by the settings
            assert databricks.databricks_host and databricks.databricks_http_path
            assert databricks.databricks_token is not None
            return DatabricksSqlClient.connect(
                databricks.databricks_host,
                databricks.databricks_http_path,
                databricks.databricks_token.get_secret_value(),
                batch_size=databricks.databricks_batch_size,
            )
        from arango_connector.sources.databricks.local_delta import LocalDeltaClient

        assert databricks.databricks_delta_root is not None  # checked by the settings
        return LocalDeltaClient(
            databricks.databricks_delta_root, batch_size=databricks.databricks_batch_size
        )

    return DatabricksPollingAdapter(
        databricks.databricks_tables,
        client_factory,
        state,
        workspace=databricks.databricks_workspace,
        interval_seconds=databricks.databricks_poll_interval_seconds,
    )


def build_mqtt_adapter(settings: CoreSettings, state: StateStore) -> SourceAdapter:
    """Build the MQTT adapter. ``state`` holds what it needs to report lost messages."""
    from arango_connector.sources.mqtt.client import PahoMqttClient
    from arango_connector.sources.mqtt.config import MqttSettings
    from arango_connector.sources.mqtt.normalize import NormalizeOptions
    from arango_connector_standalone.sources.mqtt.adapter import MqttAdapter

    mqtt = load_settings(MqttSettings)
    graph = settings.sink == "arango_graph"
    if graph and not mqtt.mqtt_tables:
        raise ConfigError(
            "Invalid configuration:\n  - MQTT_TABLES is required when SINK=arango_graph"
        )
    client = PahoMqttClient(
        mqtt.mqtt_host,
        mqtt.mqtt_port,
        mqtt.mqtt_client_id,
        mqtt.mqtt_topics,
        protocol=mqtt.mqtt_protocol,
        qos=mqtt.mqtt_qos,
        session_expiry_seconds=int(mqtt.mqtt_session_expiry.total_seconds()),
        receive_maximum=mqtt.mqtt_receive_maximum,
        username=mqtt.mqtt_username,
        password=mqtt.mqtt_password.get_secret_value() if mqtt.mqtt_password else None,
        tls=mqtt.mqtt_tls,
        ca_file=mqtt.mqtt_ca_file,
        cert_file=mqtt.mqtt_cert_file,
        key_file=mqtt.mqtt_key_file,
        dropped_topic=mqtt.mqtt_dropped_topic,
    )
    return MqttAdapter(
        client,
        NormalizeOptions(
            broker=mqtt.broker_name,
            topics=mqtt.mqtt_topics,
            key_type=mqtt.mqtt_key_type,
            key_fields=mqtt.mqtt_key_fields,
            time_field=mqtt.mqtt_time_field,
            tables=mqtt.mqtt_tables if graph else None,
        ),
        state,
        client_id=mqtt.mqtt_client_id,
        watch_drops=mqtt.mqtt_dropped_topic is not None,
    )


def build_arango_sink(settings: CoreSettings) -> Sink:
    """Build the ArangoDB sink from settings."""
    from arango_connector_standalone.sinks.arango import ArangoSink

    return ArangoSink(
        hosts=settings.arango_hosts,
        username=settings.arango_username,
        password=settings.arango_password.get_secret_value(),
        db_name=settings.arango_db,
        collection_name=settings.arango_collection,
        retention=settings.retention_policy(),
    )


def build_arango_graph_sink(settings: CoreSettings) -> Sink:
    """Build the graph sink from settings and the mapping file named by GRAPH_MAPPING_FILE."""
    from arango_connector.graph.mapping import load_mapping
    from arango_connector_standalone.sinks.graph import ArangoGraphSink, GraphSinkSettings

    graph = load_settings(GraphSinkSettings)
    return ArangoGraphSink(
        hosts=settings.arango_hosts,
        username=settings.arango_username,
        password=settings.arango_password.get_secret_value(),
        db_name=settings.arango_db,
        mapping=load_mapping(graph.graph_mapping_file),
    )


def build_state_store(settings: CoreSettings) -> StateStore:
    """Build the state store. It lives in ArangoDB alongside the envelopes."""
    from arango_connector_standalone.state.arango import ArangoStateStore

    return ArangoStateStore(
        hosts=settings.arango_hosts,
        username=settings.arango_username,
        password=settings.arango_password.get_secret_value(),
        db_name=settings.arango_db,
        collection_name=settings.state_collection,
    )


# TODO(future): register additional sources here, e.g. "teams", "sharepoint".
SOURCES: dict[str, SourceFactory] = {
    "slack": build_slack_adapter,
    "gmail": build_gmail_adapter,
    "jira": build_jira_adapter,
    "databricks": build_databricks_adapter,
    "mqtt": build_mqtt_adapter,
}

SINKS: dict[str, SinkFactory] = {
    "arango": build_arango_sink,
    "arango_graph": build_arango_graph_sink,
}


def build_source(settings: CoreSettings, state: StateStore) -> SourceAdapter:
    """Look up and build the configured source. Raises ``ConfigError`` on bad settings."""
    try:
        factory = SOURCES[settings.source]
    except KeyError:
        raise ValueError(
            f"Unknown SOURCE={settings.source!r}; available: {', '.join(sorted(SOURCES))}"
        ) from None
    return factory(settings, state)


def build_sink(settings: CoreSettings) -> Sink:
    """Look up and build the configured sink."""
    try:
        factory = SINKS[settings.sink]
    except KeyError:
        raise ValueError(
            f"Unknown SINK={settings.sink!r}; available: {', '.join(sorted(SINKS))}"
        ) from None
    return factory(settings)
