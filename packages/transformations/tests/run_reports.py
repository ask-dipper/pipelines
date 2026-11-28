"""Read what a Dagster run reported."""

import dagster as dg


def report(result: dg.ExecuteInProcessResult) -> dict[str, object]:
    """What the one op of a run reported: its output's metadata, by name."""
    [output] = [
        event.step_output_data.metadata
        for event in result.all_events
        if event.is_successful_output
    ]
    return {key: value.value for key, value in output.items()}
