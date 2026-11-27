"""The raw Rivo tables: their endpoints and declared columns.

Rivo answers ``{"type", "id", "attributes": {...}}`` records; a row is the
record's ``attributes`` with the record's own ``id``, since some lists repeat
it there as ``[shop, id]`` and others leave it out. Only the columns declared
here load: a field Rivo adds is dropped until it is declared. An object is
flattened into columns (``customer__id``); a list, or an object keyed by
names Rivo's users choose (``multi_balance_settings_by_tiers``), stays JSON.
Points events and redemptions embed their whole customer; only the
customer's id is kept. Times are UTC.
"""

from collections.abc import Mapping
from dataclasses import dataclass

from dlt.common.data_types import TDataType

from analytics_ingestion.kit import windowed

Fields = Mapping[str, tuple[TDataType, str]]
KEY = ("id",)

_ID: TDataType = "bigint"
_TEXT: TDataType = "text"
_TIME: TDataType = "timestamp"
_BOOL: TDataType = "bool"
_JSON: TDataType = "json"
_NUMBER: TDataType = "decimal"


@dataclass(frozen=True)
class Spec:
    """One Rivo list and the table it loads; ``window`` None is a snapshot."""

    name: str
    path: str
    fields: Fields
    description: str
    window: str | None = None
    # Extra query parameters, such as the optional customer fields.
    params: Mapping[str, str] | None = None

    @property
    def manifest(self) -> windowed.Table:
        return windowed.Table(self.name, KEY, self.window, self.description)


POINTS_EVENT_FIELDS: Fields = {
    "id": (_ID, "Rivo points event identity; merge key."),
    "customer__id": (_ID, "Shopify customer ID of the customer."),
    "points_amount": (_ID, "Points the event is worth, unsigned."),
    "points_diff": (
        _ID,
        "Change to the customer's balance: earned positive, spent negative.",
    ),
    "credits_amount": (_TEXT, "Store credit the event is worth, as Rivo writes it."),
    "source": (
        _TEXT,
        "What caused the event, such as order_placed, points_purchase or revoked.",
    ),
    "title": (_TEXT, "The event's title as the customer sees it."),
    "internal_note": (_TEXT, "The merchant's note on the event."),
    "external_note": (_TEXT, "The note shown to the customer."),
    "custom_action_name": (
        _TEXT,
        "The custom action's name, for source custom_action.",
    ),
    "order_id": (_ID, "Shopify order ID behind the event, if any."),
    "points_purchases_id": (_ID, "The redemption the points were spent on, if any."),
    "earning_rule_id": (_ID, "The earning rule that awarded the points, if any."),
    "sourceable_id": (_ID, "Rivo's identity of the record that caused the event."),
    "hidden": (_BOOL, "Whether the event is hidden from the customer."),
    "applied_at": (_TIME, "When the points applied; the window."),
    "approved_at": (_TIME, "When the points were approved."),
    "revoked_at": (_TIME, "When the event was revoked, if it was."),
    "per_event_expiration_at": (_TIME, "When these points expire, if they do."),
}
REDEMPTION_FIELDS: Fields = {
    "id": (_ID, "Rivo redemption identity."),
    "customer__id": (_ID, "Shopify customer ID of the customer."),
    "reward__id": (_ID, "The reward redeemed."),
    "name": (_TEXT, "The reward as redeemed, such as $5 off coupon."),
    "code": (_TEXT, "The discount code issued."),
    "points_amount": (_ID, "Points spent."),
    "credits_amount": (_TEXT, "Store credit spent, as Rivo writes it."),
    "applied_at": (_TIME, "When the customer redeemed."),
    "expires_at": (_TIME, "When the code expires, if it does."),
    "used_at": (_TIME, "When the code was used on an order, if it was."),
    "refunded_at": (_TIME, "When the redemption was refunded, if it was."),
    "revoked_at": (_TIME, "When the redemption was revoked, if it was."),
}
CUSTOMER_FIELDS: Fields = {
    "id": (_ID, "Shopify customer ID; Rivo's customer identity."),
    "email": (_TEXT, "The customer's email address."),
    "first_name": (_TEXT, "The customer's first name."),
    "last_name": (_TEXT, "The customer's last name."),
    "dob": (_TEXT, "The customer's date of birth, as they gave it."),
    "accepts_marketing": (_BOOL, "Whether the customer accepts email marketing."),
    "verified_email": (_BOOL, "Whether the email address is verified."),
    "orders_count": (_ID, "Orders the customer has placed."),
    "total_spent": (_NUMBER, "What the customer has spent, in the shop's currency."),
    "shopify_tags": (_JSON, "The customer's Shopify tags, a JSON list."),
    "loyalty_status": (_TEXT, "Program status: member, guest or excluded."),
    "points_tally": (_ID, "The customer's points balance now."),
    "credits_tally": (_TEXT, "The customer's store credit balance, as Rivo writes it."),
    "lifetime_earnings_tally": (_NUMBER, "Points the customer has earned in all."),
    "vip_tier": (_JSON, "The customer's VIP tier, as Rivo describes it."),
    "next_vip_tier": (_JSON, "The next VIP tier, as Rivo describes it."),
    "referral_code": (_TEXT, "The customer's referral code."),
    "referral_url": (_TEXT, "The customer's referral link."),
    "completed_earning_rule_ids": (
        _JSON,
        "Earning rules the customer completed, a JSON list.",
    ),
    "points_expire_at": (_TIME, "When the customer's points expire."),
    "dob_last_updated_at": (_TIME, "When the date of birth last changed."),
    "loyalty_status_last_changed_at": (_TIME, "When the program status last changed."),
    "remote_updated_at": (_TIME, "When Shopify last changed the customer."),
}
REFERRAL_FIELDS: Fields = {
    "id": (_ID, "Rivo referral identity."),
    "referral_campaign_id": (_ID, "The referral campaign."),
    "referrer_customer_id": (_ID, "Rivo's identity of the referring customer."),
    "referred_customer_id": (
        _ID,
        "Rivo's identity of the referred friend, once a customer.",
    ),
    "referred_email": (_TEXT, "The referred friend's email address."),
    "status": (
        _TEXT,
        "Referral status, such as unclaimed, pending, completed or blocked.",
    ),
    "block_reason": (_TEXT, "Why Rivo blocked the referral."),
    "advocate_reward_status": (_TEXT, "Status of the referrer's reward."),
    "referrer_discount_code": (_TEXT, "The referrer's discount code."),
    "referred_discount_code": (_TEXT, "The friend's discount code."),
    "referrer_order_id": (
        _ID,
        "Shopify order ID of the referrer's order with their code.",
    ),
    "referred_order_id": (_ID, "Shopify order ID of the friend's order."),
    "additional_details": (_JSON, "Other details Rivo keeps, JSON."),
    "signup_ip": (_TEXT, "IP address the friend signed up from."),
    "visitor_token": (_TEXT, "Rivo's token of the friend's browser."),
    "created_at": (_TIME, "When the referral was made."),
    "updated_at": (_TIME, "When Rivo last changed the referral."),
    "claimed_at": (_TIME, "When the friend claimed it."),
    "status_last_changed_at": (_TIME, "When the status last changed."),
    "referrer_discount_code_used_at": (_TIME, "When the referrer used their code."),
    "referred_discount_code_used_at": (_TIME, "When the friend used their code."),
    "advocate_reward_status_last_updated_at": (
        _TIME,
        "When the referrer's reward status last changed.",
    ),
}
REWARD_FIELDS: Fields = {
    "id": (_ID, "Rivo reward identity."),
    "name": (_TEXT, "The reward's name."),
    "enabled": (_BOOL, "Whether customers can redeem it."),
    "reward_type": (_TEXT, "Reward type, such as a fixed or percentage discount."),
    "source": (_TEXT, "How it is earned: points, vip_tier and so on."),
    "points_type": (_TEXT, "Whether its points cost is fixed or variable."),
    "points_amount": (_ID, "Points it costs."),
    "reward_value": (_NUMBER, "The discount it gives."),
    "customer_points_get": (_NUMBER, "Value a variable reward gives per point."),
    "increment_points_value": (_ID, "Step of a variable reward's points."),
    "min_points_to_redeem_value": (_ID, "Fewest points a variable reward takes."),
    "max_points_to_spend_value": (_ID, "Most points a variable reward takes."),
    "pretty_display_rewards": (_TEXT, "The reward as the customer sees it."),
    "purchase_type": (_TEXT, "Orders it applies to: one_time, subscription or both."),
    "min_order_value_in_cents": (_ID, "Smallest order it applies to, in cents."),
    "min_order_quantity": (_ID, "Fewest items it applies to."),
    "expiry_months": (_ID, "Months until an issued code expires."),
    "recurring_cycle_limit": (_ID, "Subscription orders it applies to."),
    "product_id": (_ID, "Shopify product it gives or applies to, if any."),
    "variant_ids": (_JSON, "Shopify variants it applies to, JSON."),
    "min_vip_tier_id": (_ID, "Lowest VIP tier that may redeem it."),
    "redeemed_count": (_ID, "Times it was redeemed."),
    "icon_url": (_TEXT, "Its icon."),
    "terms_of_service__reward_type": (_TEXT, "Its terms: reward type."),
    "terms_of_service__applies_to": (_TEXT, "Its terms: what it applies to."),
    "terms_of_service__show_tos": (_BOOL, "Whether its terms are shown."),
    "created_at": (_TIME, "When it was created."),
    "updated_at": (_TIME, "When it last changed."),
}
VIP_TIER_FIELDS: Fields = {
    "id": (_ID, "Rivo VIP tier identity."),
    "name": (_TEXT, "The tier's name."),
    "threshold": (_ID, "What a customer needs to enter the tier."),
    "perks": (_JSON, "The tier's perks, a JSON list."),
    "icon_url": (_TEXT, "Its icon."),
    "created_at": (_TIME, "When it was created."),
    "updated_at": (_TIME, "When it last changed."),
}
EARNING_RULE_FIELDS: Fields = {
    "id": (_ID, "Rivo earning rule identity."),
    "name": (_TEXT, "The rule's name."),
    "title": (_TEXT, "The rule as the customer sees it."),
    "status": (_TEXT, "Whether the rule is active."),
    "trigger": (_TEXT, "What earns the points, such as order_placed."),
    "points_type": (_TEXT, "Whether points are fixed or per amount spent."),
    "points_amount": (_ID, "Points it gives."),
    "credits_amount": (_NUMBER, "Store credit it gives."),
    "balance_amount": (_ID, "Points per currency_base_amount spent."),
    "currency_base_amount": (_ID, "Amount spent that balance_amount is per."),
    "multi_balance_settings_by_tiers": (
        _JSON,
        "Points per VIP tier, JSON keyed by tier name.",
    ),
    "multipliers": (_JSON, "Points multipliers, a JSON list."),
    "pretty_earnings_text": (_TEXT, "The earning as the customer sees it."),
    "description": (_TEXT, "The rule's description."),
    "button_text": (_TEXT, "Its button's text."),
    "url": (_TEXT, "Its link."),
    "card_click_method": (_TEXT, "What clicking its card does."),
    "hidden_from_ui": (_BOOL, "Whether it is hidden from customers."),
    "creation_source": (_TEXT, "How the rule was created."),
    "translations": (_JSON, "Its translations, a JSON list."),
}
REFERRAL_CAMPAIGN_FIELDS: Fields = {
    "id": (_ID, "Rivo referral campaign identity."),
    "name": (_TEXT, "The campaign's name."),
    "status": (_TEXT, "Whether the campaign is active."),
    "display_type": (_TEXT, "How the campaign is shown."),
    "advocate_reward_id": (_ID, "The referrer's reward."),
    "friend_reward_id": (_ID, "The friend's reward."),
    "completion_minimum_spend_in_cents": (
        _ID,
        "Smallest friend order that completes a referral, in cents.",
    ),
    "expires_at": (_TIME, "When the campaign ends, if it does."),
    "created_at": (_TIME, "When it was created."),
    "updated_at": (_TIME, "When it last changed."),
}
VIP_TIER_MEMBERSHIP_FIELDS: Fields = {
    "id": (_ID, "Rivo VIP tier membership identity."),
    "customer_id": (_ID, "Rivo's identity of the customer."),
    "vip_tier_id": (_ID, "The VIP tier."),
    "source": (_TEXT, "How the customer entered the tier, such as earned."),
    "external_note": (_TEXT, "The note shown to the customer."),
    "started_at": (_TIME, "When the membership began."),
    "ended_at": (_TIME, "When it ended; null while current."),
    "revoked_at": (_TIME, "When it was revoked, if it was."),
}
WIDGET_EVENT_FIELDS: Fields = {
    "id": (_TEXT, "Rivo widget event identity, a UUID; merge key."),
    "uid": (_TEXT, "Rivo's other identity of the event."),
    "customer_id": (_ID, "Rivo's identity of the customer, if known."),
    "app_widget_type": (_TEXT, "The widget, such as advocate_signup_panel."),
    "action_type": (_TEXT, "What the visitor did: view, click or dismiss."),
    "source": (_TEXT, "Where the event came from."),
    "url_path": (_TEXT, "The page path."),
    "visitor_token": (_TEXT, "Rivo's token of the visitor's browser."),
    "properties": (_JSON, "The event's properties, JSON; may hold an email address."),
    "shop_id": (_ID, "Rivo's identity of the shop."),
    "time_at": (_TIME, "When it happened; the window."),
}
METRIC_FIELDS: Fields = {
    "id": (_ID, "Rivo metric identity; merge key."),
    "metric_type": (_TEXT, "The metric, such as participation_rate."),
    "time_threshold": (_TEXT, "The period the score covers: hour, day or month."),
    "score": (_TEXT, "The metric's value, as Rivo writes it."),
    "started_at": (_TIME, "When the period began; the window."),
    "created_at": (_TIME, "When Rivo computed it."),
    "updated_at": (_TIME, "When Rivo last recomputed it."),
}

SPECS = (
    Spec(
        "points_events",
        "points_events",
        POINTS_EVENT_FIELDS,
        "Rivo's points ledger by time applied: every earn, spend, expiry and "
        "revocation, one row an event.",
        window="applied_at",
    ),
    Spec(
        "widget_events",
        "widget_events",
        WIDGET_EVENT_FIELDS,
        "Views, clicks and dismissals of Rivo's referral widgets, by time.",
        window="time_at",
    ),
    Spec(
        "metrics",
        "analytics/metrics",
        METRIC_FIELDS,
        "Rivo's program analytics by period start, such as participation "
        "rate and member AOV, at their latest computation.",
        window="started_at",
    ),
    Spec(
        "customers",
        "customers",
        CUSTOMER_FIELDS,
        "Every Rivo customer now, members and guests, with points balance "
        "and VIP tier.",
        params={"fields": "next_vip_tier,lifetime_earnings_tally"},
    ),
    Spec(
        "points_redemptions",
        "points_redemptions",
        REDEMPTION_FIELDS,
        "Every reward redeemed with points, with its code and whether it was "
        "used, refunded or revoked, as it is now.",
    ),
    Spec(
        "referrals",
        "referrals",
        REFERRAL_FIELDS,
        "Every referral, with its status and codes, as it is now.",
    ),
    Spec(
        "vip_tier_memberships",
        "vip_tier_memberships",
        VIP_TIER_MEMBERSHIP_FIELDS,
        "Every customer's VIP tier memberships, current and ended.",
    ),
    Spec("rewards", "rewards", REWARD_FIELDS, "The program's rewards as they are now."),
    Spec(
        "vip_tiers",
        "vip_tiers",
        VIP_TIER_FIELDS,
        "The program's VIP tiers as they are now.",
    ),
    Spec(
        "earning_rules",
        "earning_rules",
        EARNING_RULE_FIELDS,
        "The program's ways to earn points as they are now.",
    ),
    Spec(
        "referral_campaigns",
        "referral_campaigns",
        REFERRAL_CAMPAIGN_FIELDS,
        "The program's referral campaigns as they are now.",
    ),
)
