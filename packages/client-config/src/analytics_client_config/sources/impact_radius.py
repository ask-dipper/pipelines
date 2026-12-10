"""Impact Radius source declaration for client.yaml."""

from analytics_client_config.sources import weekly_windowed_source

SOURCE = weekly_windowed_source(
    "impact_radius",
    "hourly",
    "The first day of actions, in the reporting time zone.",
)
