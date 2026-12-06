"""The action tables nested under Meta's ad insights.

Each insights row carries three lists, one entry per action type: the actions
credited to the ad, their values and the spend per action. dlt loads each list
as a nested table of ``ad_insights``.
"""

from dlt.common.data_types.typing import TDataType

# Meta stopped returning the 7d_view and 28d_view windows on 2026-01-12.
WINDOWS = {"1d_click": "click_1d", "7d_click": "click_7d", "1d_view": "view_1d"}
ACTION_LISTS = {
    "actions": "Conversions and other actions credited to the ad that day.",
    "action_values": "Value of the actions credited to the ad, in account currency.",
    "cost_per_action_type": "Spend per action, in the account currency.",
}
ACTION: dict[str, tuple[TDataType, str]] = {
    "action_type": ("text", "Action type, such as purchase or link_click."),
    "value": ("decimal", "Meta's headline figure for the action type."),
    "click_1d": ("decimal", "Figure for actions within 1 day of a click."),
    "click_7d": ("decimal", "Figure for actions within 7 days of a click."),
    "view_1d": ("decimal", "Figure for actions within 1 day of a view."),
}

# An action table's ``(column, dlt type)`` pairs, as a manifest declares it.
ACTION_COLUMNS = tuple((name, data_type) for name, (data_type, _) in ACTION.items())
