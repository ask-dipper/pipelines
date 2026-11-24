"""The TikTok Ads list endpoints read in full each run, and the fields each
table keeps, all as source text."""

import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import cast

PAGE_SIZE = 1000
LIST = "data.list"
# Entity lists include deleted objects only when asked.
ALL_ENTITIES = json.dumps({"primary_status": "STATUS_ALL"})

# Every column a table keeps, ``name -> description``.
Fields = Mapping[str, str]


@dataclass(frozen=True)
class Listing:
    """A list endpoint read in full each run and merged on ``key``. A column
    named in ``paths`` comes from that path in a nested response row; ``lists``
    are lists of IDs, each loaded as a child table ``<table>__<name>``."""

    path: str
    key: str
    fields: Fields
    description: str
    params: Mapping[str, object] = field(default_factory=dict[str, object])
    page_size: int = PAGE_SIZE
    selector: str = LIST
    paths: Mapping[str, tuple[str, ...]] = field(
        default_factory=dict[str, tuple[str, ...]]
    )
    lists: Fields = field(default_factory=dict[str, str])

    def row(self, found: Mapping[str, object]) -> dict[str, object]:
        row = {name: pick(found, self.paths.get(name, (name,))) for name in self.fields}
        for name in self.lists:
            values = found.get(name)
            row[name] = values if isinstance(values, list) else []
        return row


LISTINGS: dict[str, Listing] = {
    "campaigns": Listing(
        path="campaign/get/",
        key="campaign_id",
        params={"filtering": ALL_ENTITIES},
        description=(
            "TikTok campaigns, read in full each run and merged on campaign_id."
        ),
        fields={
            "campaign_id": "TikTok campaign identity; merge key.",
            "advertiser_id": "Advertiser account that owns the campaign.",
            "campaign_name": "Campaign name at extraction.",
            "objective_type": "Advertising objective, such as WEB_CONVERSIONS.",
            "budget_mode": (
                "Budget type, such as BUDGET_MODE_DAY or BUDGET_MODE_INFINITE."
            ),
            "budget": "Campaign budget in the account currency, as source text.",
            "operation_status": "Status the advertiser set: ENABLE, DISABLE or DELETE.",
            "secondary_status": "Delivery status TikTok reports for the campaign.",
            "create_time": "Creation time text, in UTC.",
            "modify_time": "Last modification time text, in UTC.",
        },
    ),
    "ad_groups": Listing(
        path="adgroup/get/",
        key="adgroup_id",
        params={"filtering": ALL_ENTITIES},
        description="TikTok ad groups, read in full each run and merged on adgroup_id.",
        fields={
            "adgroup_id": "TikTok ad group identity; merge key.",
            "campaign_id": "Campaign that contains the ad group.",
            "advertiser_id": "Advertiser account that owns the ad group.",
            "adgroup_name": "Ad group name at extraction.",
            "placement_type": "Placement selection, automatic or chosen by hand.",
            "optimization_goal": "Event the ad group optimizes delivery for.",
            "billing_event": "Event the advertiser is charged for, such as CPM.",
            "bid_type": "Bidding strategy.",
            "bid_price": "Bid in the account currency, as source text.",
            "budget_mode": (
                "Budget type, such as BUDGET_MODE_DAY or BUDGET_MODE_TOTAL."
            ),
            "budget": "Ad group budget in the account currency, as source text.",
            "schedule_type": "Whether the ad group runs continuously or between dates.",
            "schedule_start_time": "Delivery start time text, in UTC.",
            "schedule_end_time": "Delivery end time text, in UTC.",
            "operation_status": "Status the advertiser set: ENABLE, DISABLE or DELETE.",
            "secondary_status": "Delivery status TikTok reports for the ad group.",
            "create_time": "Creation time text, in UTC.",
            "modify_time": "Last modification time text, in UTC.",
        },
    ),
    "ads": Listing(
        path="ad/get/",
        key="ad_id",
        params={"filtering": ALL_ENTITIES},
        description="TikTok ads, read in full each run and merged on ad_id.",
        fields={
            "ad_id": "TikTok ad identity; merge key.",
            "adgroup_id": "Ad group that contains the ad.",
            "campaign_id": "Campaign that contains the ad.",
            "advertiser_id": "Advertiser account that owns the ad.",
            "ad_name": "Ad name at extraction.",
            "ad_format": "Creative format, such as SINGLE_VIDEO.",
            "ad_text": "Caption shown with the ad.",
            "call_to_action": "Call-to-action button text code.",
            "landing_page_url": "Destination URL the ad links to.",
            "video_id": "Library video the ad uses, if any; video_id in videos.",
            "identity_id": "Identity (account) the ad is posted as.",
            "identity_type": (
                "Identity kind: CUSTOMIZED_USER, AUTH_CODE, TT_USER or BC_AUTH_TT; "
                "all but CUSTOMIZED_USER post as a real TikTok account."
            ),
            "identity_authorized_bc_id": (
                "Business Center authorized to use a BC_AUTH_TT identity."
            ),
            "tiktok_item_id": (
                "TikTok post a Spark Ad promotes; item_id in spark_ad_posts."
            ),
            "operation_status": "Status the advertiser set: ENABLE, DISABLE or DELETE.",
            "secondary_status": "Delivery status TikTok reports for the ad.",
            "create_time": "Creation time text, in UTC.",
            "modify_time": "Last modification time text, in UTC.",
        },
        lists={"image_ids": "Library images the ad uses; image_id in images."},
    ),
    "videos": Listing(
        path="file/video/ad/search/",
        key="video_id",
        page_size=100,
        description=(
            "Videos in the ad account's creative library, read in full each run "
            "and merged on video_id."
        ),
        fields={
            "video_id": "TikTok video identity; merge key.",
            "material_id": "Creative material identity shared across accounts.",
            "file_name": "File name the video was uploaded with.",
            "format": "Video file format, such as mp4.",
            "duration": "Length in seconds, as source text.",
            "width": "Width in pixels, as source text.",
            "height": "Height in pixels, as source text.",
            "bit_rate": "Bit rate in bits per second, as source text.",
            "size": "File size in bytes, as source text.",
            "signature": "MD5 of the file.",
            "video_cover_url": "Cover image URL; it expires.",
            "preview_url": "Preview URL; it expires.",
            "displayable": "Whether the video shows in the library, as source text.",
            "create_time": "Upload time text, in UTC.",
            "modify_time": "Last modification time text, in UTC.",
        },
    ),
    "images": Listing(
        path="file/image/ad/search/",
        key="image_id",
        page_size=100,
        description=(
            "Images in the ad account's creative library, read in full each run "
            "and merged on image_id."
        ),
        fields={
            "image_id": "TikTok image identity; merge key.",
            "material_id": "Creative material identity shared across accounts.",
            "file_name": "File name the image was uploaded with.",
            "format": "Image file format, such as jpeg.",
            "width": "Width in pixels, as source text.",
            "height": "Height in pixels, as source text.",
            "size": "File size in bytes, as source text.",
            "signature": "MD5 of the file.",
            "image_url": "Image URL; it expires.",
            "displayable": "Whether the image shows in the library, as source text.",
            "create_time": "Upload time text, in UTC.",
            "modify_time": "Last modification time text, in UTC.",
        },
    ),
    "identities": Listing(
        path="identity/get/",
        key="identity_id",
        page_size=100,
        selector="data.identity_list",
        description=(
            "Identities ads can post as, read in full each run and merged on "
            "identity_id."
        ),
        fields={
            "identity_id": "Identity the ad posts as; merge key.",
            "identity_type": (
                "Identity kind: CUSTOMIZED_USER, AUTH_CODE, TT_USER or BC_AUTH_TT."
            ),
            "identity_authorized_bc_id": (
                "Business Center authorized to use a BC_AUTH_TT identity."
            ),
            "display_name": "Name shown on ads posted as the identity.",
            "profile_image": "Avatar URL of the identity.",
            "available_status": "Whether the identity can be used for new ads.",
        },
    ),
    "spark_ad_posts": Listing(
        path="tt_video/list/",
        key="item_id",
        page_size=50,
        description=(
            "TikTok posts the account is authorized to promote as Spark Ads, "
            "read in full each run and merged on item_id."
        ),
        paths={
            "item_id": ("item_info", "item_id"),
            "post_text": ("item_info", "text"),
            "post_status": ("item_info", "status"),
            "identity_id": ("user_info", "identity_id"),
            "tiktok_name": ("user_info", "tiktok_name"),
            "ad_auth_status": ("auth_info", "ad_auth_status"),
            "auth_start_time": ("auth_info", "auth_start_time"),
            "auth_end_time": ("auth_info", "auth_end_time"),
            "invite_start_time": ("auth_info", "invite_start_time"),
            "duration": ("video_info", "duration"),
            "width": ("video_info", "width"),
            "height": ("video_info", "height"),
            "poster_url": ("video_info", "poster_url"),
            "preview_url": ("video_info", "preview_url"),
        },
        fields={
            "item_id": "TikTok post identity; tiktok_item_id in ads; merge key.",
            "post_text": "Caption of the TikTok post.",
            "post_status": "Post status TikTok reports.",
            "identity_id": "Identity of the account that posted it.",
            "tiktok_name": "TikTok username of the account that posted it.",
            "ad_auth_status": "Whether the post's ad authorization is in force.",
            "auth_start_time": "Time text the authorization starts, in UTC.",
            "auth_end_time": "Time text the authorization ends, in UTC.",
            "invite_start_time": "Time text the authorization was requested, in UTC.",
            "duration": "Video length in seconds, as source text.",
            "width": "Video width in pixels, as source text.",
            "height": "Video height in pixels, as source text.",
            "poster_url": "Cover image URL; it expires.",
            "preview_url": "Preview URL; it expires.",
        },
    ),
}


def pick(row: Mapping[str, object], path: tuple[str, ...]) -> object:
    """The value at ``path`` in a nested response row, or None."""
    found: object = row
    for part in path:
        if not isinstance(found, dict):
            return None
        found = cast(Mapping[str, object], found).get(part)
    return found
