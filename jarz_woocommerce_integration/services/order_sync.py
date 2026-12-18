from __future__ import annotations

import json
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Tuple

from frappe.utils.background_jobs import get_redis_conn
from frappe.utils import get_datetime

import frappe

from jarz_woocommerce_integration.utils.http_client import (
    WooAPIError,
    WooClient,
    WooTransientError,
)
from jarz_woocommerce_integration.utils.custom_fields import ensure_custom_fields
from jarz_woocommerce_integration.services.customer_sync import (
    ensure_customer_with_addresses,
    _is_duplicate_key_error,
    _resolve_territory_from_state,
)
from jarz_woocommerce_integration.services import geo_passthrough as _geo_passthrough
from jarz_woocommerce_integration.services.order_map_status import (
    RETIRED_DUPLICATE_MAP_STATUS,
    RETIRED_DUPLICATE_REASON,
    is_retired_duplicate_row,
    is_retired_duplicate_status,
)


DEFAULT_LIVE_ORDER_OVERLAP_MINUTES = 15
DEFAULT_LIVE_ORDER_MAX_PAGES = 6
DEFAULT_LIVE_BOOTSTRAP_LOOKBACK_MINUTES = 240

DEFAULT_CANCELLED_ORDER_OVERLAP_MINUTES = 180
DEFAULT_CANCELLED_ORDER_MAX_PAGES = 12
DEFAULT_CANCELLED_BOOTSTRAP_LOOKBACK_MINUTES = 1440

DEFAULT_RECONCILE_LOOKBACK_MINUTES = 1440
DEFAULT_RECONCILE_MAX_PAGES = 20
#: ``preparing`` is the custom store status the POS pushes for ``In Progress``
#: (see ``outbound_sync.WOO_STATUS_PREPARING``). Inbound must treat it exactly
#: like ``processing``: it is a live, paid-or-payable order, and the hourly
#: reconcile has to keep listing it or a customer edit/cancel made while the
#: kitchen is working would never be seen.
PROCESSING_EQUIVALENT_WOO_STATUSES = (
    "processing",
    "preparing",
    "pre-nasrcity",
    "pre-ismailia",
    "pre-hadayk",
)
LEGACY_WOO_STATUS_ALIASES = {
    "pre-hadayek": "pre-hadayk",
    # The store's "preparing" status was labelled "Pre-Dokki" for a while, and
    # that label (not a slug) is what leaked into this list. No such slug exists
    # on the store; kept only so a stray value still normalises.
    "pre-dokki": "preparing",
}
RECONCILE_TARGET_WOO_STATUSES = PROCESSING_EQUIVALENT_WOO_STATUSES + (
    "completed", "cancelled", "refunded", "failed"
)
CANCELLED_CURSOR_TARGET_WOO_STATUSES = ("cancelled", "refunded", "failed")
# Value actually sent to Woo REST API — custom statuses are filtered client-side
RECONCILE_API_STATUS_FILTER = "any"
# Local-membership constant (not sent to Woo API). Used for set membership checks and tests.
RECONCILE_ORDER_STATUSES = ",".join(RECONCILE_TARGET_WOO_STATUSES)
KASHIER_AUTO_PAY_METHODS = {"Kashier Card", "Kashier Wallet"}
NON_PAYABLE_WOO_STATUSES = {"cancelled", "refunded", "failed"}
#: ``custom_payment_method`` for a B2B order a shop took on account: delivered,
#: not paid, the receivable left open. jarz_pos owns this value; this app must
#: never invent it and never overwrite it.
CREDIT_PAYMENT_METHOD = "Credit"
#: Permanent stamp jarz_pos writes on a credit invoice at creation. Read
#: defensively: an un-migrated bench has no such column.
CREDIT_TERMS_FIELD = "custom_credit_terms_days"

#: Woo statuses that mean "this order is dead" and must reach ERPNext even when
#: the invoice is already submitted. "failed" is deliberately excluded: it means
#: payment failed, not that the customer cancelled, and an order can recover
#: from it — cancelling on a payment blip would destroy a live order.
#:
#: "trash" is included: an admin trashing an order is at least as strong a signal
#: as a customer cancelling it. Note that including it here only helps when a
#: trash arrives as a status update — Woo's ``status=any`` list filter excludes
#: trashed posts, so polling alone never surfaces them. That hole, and permanent
#: deletes (which cannot appear in any list response at all), are covered by
#: :func:`reconcile_deleted_orders_cron`.
TERMINAL_CANCELLATION_STATUSES = {"cancelled", "refunded", "trash"}

#: WooCommerce prices are deliberately ignored when invoice lines are built
#: (see :func:`_build_invoice_items`) — the ERPNext price list is the single
#: source of truth for what we bill. That policy stays. What was missing is the
#: *check*: when the store's prices and ERPNext's disagree the customer sees one
#: number and the invoice carries another, and nothing ever noticed. These
#: tolerances drive a post-build reconciliation that FLAGS the order for a human;
#: it never blocks an order.
#:
#: The absolute floor absorbs per-line rounding (BundleProcessor spreads one
#: uniform discount percentage across the children, so a few piastres of drift is
#: normal); the relative component keeps large orders from tripping on that same
#: rounding. Both can be overridden from WooCommerce Settings when those fields
#: exist — read defensively so this keeps working on a bench without them.
WOO_PRICE_RECONCILE_ABS_TOLERANCE = 1.0
WOO_PRICE_RECONCILE_PCT_TOLERANCE = 0.5  # percent of the compared amount

#: The POS keeps its order notes in a DocType owned by jarz_pos. This app never
#: imports that app — it addresses the DocType by name only, exactly like
#: ``outbound_sync._INVOICE_NOTE_DOCTYPE``, so everything here is simply inert on
#: a bench where jarz_pos is not installed.
_INVOICE_NOTE_DOCTYPE = "Jarz Invoice Note"

#: Trailer stamped on every note this module materialises from WooCommerce. It is
#: the idempotency key (the Woo note id is unique per store) and it is also what
#: keeps the two lanes from looping: a note we wrote inbound is never pushed back
#: out (outbound is suppressed on insert), and a note we pushed OUT carries
#: ``outbound_sync.sync_invoice_note``'s own "(Jarz POS)" signature, which we skip
#: on the way in.
WOO_ORDER_NOTE_MARKER = "— WooCommerce order note #"
#: Trailer on a checkout customer note. Staff read it, so it carries no machine
#: key: a customer note has no Woo id, and the row is matched on its full text
#: instead (see ``_invoice_has_note_text``).
WOO_CUSTOMER_NOTE_MARKER = "— WooCommerce customer note"
#: The first shape (8d6f567) appended a sha1 digest to the trailer — noise on
#: the staff's card. Rows in that shape still count as already-materialised, and
#: ``patches/strip_customer_note_digest`` removes the digest from them.
_LEGACY_CUSTOMER_NOTE_DIGEST = re.compile(r"(— WooCommerce customer note) \([0-9a-f]{12}\)\s*$")
POS_OUTBOUND_NOTE_SIGNATURE = "(Jarz POS)"

#: Note bodies this app writes OUTBOUND that carry neither signature below,
#: because they are machine statements rather than someone's note:
#: ``sync_invoice_return`` ("Jarz POS: Full return recorded against this order…",
#: partial, and reversed) and ``_report_unpayable_transition`` ("Jarz POS: this
#: order is no longer settled in ERPNext…"). Without this prefix they come back
#: inbound as Jarz Invoice Notes duplicating information ERPNext already holds —
#: the same echo the signatures below exist to stop, just from newer writers.
POS_OUTBOUND_NOTE_PREFIX = "Jarz POS:"

#: ``author`` values that mean "WooCommerce wrote this itself", not a person.
#:
#: The check used to compare against ``"system"``, which **this store never
#: returns**. A census of every note on the six most recent orders came back
#: ``{"WooCommerce": 7}`` — status-change logs, e-mail failures and notes posted
#: through the REST API are ALL authored ``WooCommerce``. So the skip never fired
#: and WooCommerce's own bookkeeping was being materialised as staff-visible
#: Jarz Invoice Notes: one order had accumulated six of them.
#:
#: A note a human adds in wp-admin carries that person's display name instead
#: (the status logs only mention the user inside the body), so real staff notes
#: still come through. ``"system"`` is kept because other stores/plugins do use it.
WOO_SYSTEM_NOTE_AUTHORS = frozenset({"system", "woocommerce"})

#: ``outbound_sync.sync_invoice_note`` signs a note TWO ways, because the author
#: is optional on ``Jarz Invoice Note``:
#:
#:     authored   -> "<text>\n\n— <name> (Jarz POS)"
#:     unauthored -> "<text>\n\n— Jarz POS"
#:
#: Only the authored form carries the parenthesised signature above, so checking
#: for that alone lets every unauthored note we pushed come straight back in on
#: the next poll and be materialised as a duplicate Jarz Invoice Note of the very
#: note that produced it. Both shapes have to be recognised.
POS_OUTBOUND_NOTE_SIGNATURE_NO_AUTHOR = "— Jarz POS"

ORDER_SYNC_CURSOR_FIELDS = {
    "live": {
        "modified": "live_order_cursor_modified_gmt",
        "order_id": "live_order_cursor_order_id",
        "synced_on": "live_order_cursor_synced_on",
    },
    "cancelled": {
        "modified": "cancelled_order_cursor_modified_gmt",
        "order_id": "cancelled_order_cursor_order_id",
        "synced_on": "cancelled_order_cursor_synced_on",
    },
}


def _normalize_customer_error_code(reason: Any) -> str:
    normalized = re.sub(r"[^a-z0-9_]+", "_", str(reason or "").strip().lower()).strip("_")
    return normalized or "internal_error"


def _build_customer_error_result(
    woo_order_id: Any,
    reason: Any,
    *,
    detail: Any | None = None,
) -> dict[str, Any]:
    """Report an order that could not get past customer/address creation.

    This is a **dropped order**, not a skip: no Order Map row is written, so
    nothing in the Desk or the POS shows that the order exists at all, and the
    only trace is ``remote_response_json`` on a Sync Event nobody reads.  Woo
    order 17052 sat here for 16 hours behind ``customer_error:internal_error``
    while every ``CronLive`` run logged ``Success`` — skips are not counted as
    errors, so the sync looked perfectly healthy the entire time.

    So log it.  One Error Log per order per hour is the cheapest thing that
    reaches a human, and ``internal_error`` is exactly the bucket where the
    ``detail`` is the only clue to what actually broke.
    """
    code = _normalize_customer_error_code(reason)
    result = {
        "status": "skipped",
        "reason": f"customer_error:{code}",
        "woo_order_id": woo_order_id,
    }
    if detail not in (None, ""):
        result["detail"] = str(detail)[:500]

    _log_throttled_error(
        key=f"customer_error:{woo_order_id}:{code}",
        title=f"WooCommerce: order {woo_order_id} dropped ({code})",
        message={
            "woo_order_id": woo_order_id,
            "reason": result["reason"],
            "detail": result.get("detail"),
            "impact": (
                "No Sales Invoice and no WooCommerce Order Map row were created. "
                "The order is invisible to the POS and to Desk. It will keep "
                "retrying until the Sync Event exhausts its attempts, then stop."
            ),
        },
    )
    return result


def _exception_text(exc: BaseException, limit: int = 300) -> str:
    """One-line, HTML-free text of an exception, for a result dict or a log.

    ``frappe.throw`` messages can carry markup; a Sync Event's JSON and an Error
    Log title should not.
    """
    try:
        text = str(exc) or exc.__class__.__name__
        text = re.sub(r"<[^>]+>", "", text)
        text = re.sub(r"\s+", " ", text).strip()
        return text[:limit]
    except Exception:  # noqa: BLE001
        return ""


def _bundle_selection_gap(
    line_items: list[dict],
    parent_product_id: Any,
    parent_line: dict | None,
    parent_qty: int,
    cache: "MigrationCache | None" = None,
) -> list[dict]:
    """Flavours the customer chose (``_woosb_ids``) that have no child line.

    WooSB records the whole selection on the parent line, but it only writes a
    child line for a pick it could actually add. Pick an out-of-stock flavour and
    it is silently left off: the order bills the full bundle price for fewer jars
    (Woo order 24129, 2026-12-18 — 4 flavours x 2 chosen, Tiramisu Large out of
    stock, 6 jars on the lines, BundleProcessor refused "expected 8, received 6").

    Returns ``[{"woo_id", "qty", "item_code"}]`` per missing pick; ``[]`` when
    there is no selection string, nothing is missing, or anything goes wrong —
    this is a diagnostic and must never take the order sync down.
    """
    try:
        if not parent_line:
            return []
        raw = _get_line_meta_value(parent_line.get("meta_data"), "_woosb_ids")
        if not raw:
            return []
        # Several instances of one bundle share child `_woosb_parent_id`, so a
        # child cannot be attributed to one of them; don't guess.
        if _count_bundle_parent_instances(line_items, parent_product_id) > 1:
            return []

        parent_pid = str(parent_product_id)
        present: set[str] = set()
        for li in line_items or []:
            if str(_get_line_meta_value(li.get("meta_data"), "_woosb_parent_id") or "").strip() != parent_pid:
                continue
            if float(li.get("quantity") or 0) <= 0:
                continue
            for key in ("variation_id", "product_id"):
                value = str(li.get(key) or "").strip()
                if value and value != "0":
                    present.add(value)
        # No child lines at all: the payload simply doesn't carry them and the
        # selection string IS the source — nothing was left off.
        if not present:
            return []

        gap: list[dict] = []
        for entry in _split_woosb_ids(raw):
            parts = entry.split("/", 3)
            if len(parts) < 3:
                continue
            child_id = str(parts[0] or "").strip()
            if not child_id or child_id in present:
                continue
            try:
                child_qty = int(float(parts[2] or 0))
            except Exception:  # noqa: BLE001
                child_qty = 0
            per_bundle = child_qty // max(1, parent_qty) or child_qty
            try:
                item_code = _resolve_bundle_selection_item_code(child_id, cache=cache)
            except Exception:  # noqa: BLE001
                item_code = None
            gap.append({"woo_id": child_id, "qty": per_bundle, "item_code": item_code})
        return gap
    except Exception:  # noqa: BLE001
        return []


def _describe_unmapped_items(missing: list[dict]) -> str:
    """Human sentence for an ``unmapped_items`` refusal (Error Log / detail)."""
    parts: list[str] = []
    for entry in missing or []:
        if not isinstance(entry, dict):
            continue
        name = entry.get("name") or entry.get("sku") or entry.get("product_id") or "?"
        reason = entry.get("reason") or "no matching ERPNext item"
        text = f"{name}: {reason}"
        if entry.get("error"):
            text += f" ({entry['error']})"
        gap = entry.get("missing_from_order") or []
        if gap:
            picks = ", ".join(
                f"{g.get('item_code') or 'Woo ' + str(g.get('woo_id'))} x{g.get('qty')}" for g in gap
            )
            text += (
                f". Chosen by the customer but missing from the order lines "
                f"(usually out of stock on Woo): {picks}"
            )
        parts.append(text)
    return "; ".join(parts)[:1000]


def _build_unmapped_items_result(woo_order_id: Any, missing: list[dict], order: dict | None = None) -> dict[str, Any]:
    """Report an order refused because a line could not be turned into items.

    Like ``_build_customer_error_result`` this is a **dropped order**: no Order
    Map row, no Sales Invoice, nothing in the POS or Desk. Its Sync Event goes to
    NeedsReview, which nobody watches — Woo order 24129 (2026-12-18, paid by
    InstaPay) sat there four times as a bare ``unmapped_items``. So add a
    readable ``detail`` and one Error Log per order per hour.

    ``reason`` stays exactly ``unmapped_items``: the Sync Event review routing
    keys off it.
    """
    result: dict[str, Any] = {
        "status": "skipped",
        "reason": "unmapped_items",
        "details": missing,
        "woo_order_id": woo_order_id,
    }
    detail = _describe_unmapped_items(missing)
    if detail:
        result["detail"] = detail

    order = order or {}
    _log_throttled_error(
        key=f"unmapped_items:{woo_order_id}",
        title=f"WooCommerce: order {woo_order_id} refused (unmapped items)",
        message={
            "woo_order_id": woo_order_id,
            "woo_status": order.get("status"),
            "total": order.get("total"),
            "payment_method": order.get("payment_method_title") or order.get("payment_method"),
            "detail": detail,
            "details": missing,
            "impact": (
                "No Sales Invoice and no WooCommerce Order Map row were created. "
                "The order is invisible to the POS and to Desk. Fix the order in "
                "WooCommerce (e.g. replace an out-of-stock bundle flavour); saving "
                "it there re-sends it automatically."
            ),
        },
    )
    return result


def _normalize_woo_status(woo_status: Any) -> str:
    status = str(woo_status or "").strip().lower()
    if status.startswith("wc-"):
        status = status[3:]
    return LEGACY_WOO_STATUS_ALIASES.get(status, status)


def _log_throttled_error(*, key: str, title: str, message: Any, ttl_seconds: int = 3600) -> None:
    """``frappe.log_error`` at most once per ``key`` per ``ttl_seconds``.

    Several of the failures worth surfacing here are per-order but store-wide in
    *cause* — one unrecognised meta format, one delivery zone nobody mapped. One
    Error Log per affected order would bury the log, and ``logger().warning`` is
    invisible on staging/production because the default level there is ERROR.
    Same trick and same reason as ``utils.http_client._log_rest_route_fallback``.

    Never raises: a diagnostic must not be able to take an order sync down.
    """
    try:
        cache = frappe.cache()
        cache_key = f"woo_throttled_log::{key}"
        if cache.get_value(cache_key):
            return
        cache.set_value(cache_key, "1", expires_in_sec=ttl_seconds)
    except Exception:  # noqa: BLE001
        # No cache (unit tests / no site). Fall through and log anyway — dropping
        # the diagnostic entirely would be worse than logging it twice.
        pass
    try:
        payload = message if isinstance(message, str) else frappe.as_json(message)
        frappe.log_error(title=str(title)[:140], message=payload)
    except Exception:  # noqa: BLE001
        pass


class MigrationCache:
    """In-memory lookup caches for historical migration.

    Pre-loads Items, Item Prices, Bundles, and Territory chains so that
    per-order processing can use dict lookups instead of DB queries.
    """

    def __init__(self, price_list: str | None = None, company: str | None = None):
        self.sku_to_item: dict[str, str] = {}          # item_code → item_code
        self.woo_pid_to_item: dict[str, str] = {}      # woo_product_id → item_code
        self.woo_vid_to_item: dict[str, str] = {}      # woo_variation_id → item_code
        self.item_prices: dict[tuple[str, str], float] = {}  # (price_list, item_code) → rate
        self.bundle_map: dict[str, str] = {}            # woo_bundle_id → bundle_code
        self.bundle_free_shipping: dict[str, bool] = {}  # bundle_code → free_shipping
        self.territory_chain: dict[str, dict] = {}      # territory → {pos_profile, warehouse, price_list}
        self.customer_cache: dict[str, str] = {}        # composite key → customer name
        self.order_map_set: set[int] = set()            # woo_order_ids already mapped
        self.item_groups: dict[str, str] = {}           # item_code → item_group
        self.company_accounts: dict[str, str | None] = {}  # account_key → account name
        self.link_field: str = "erpnext_sales_invoice"  # Order Map link field name
        self.address_cache: dict[tuple, str] = {}       # (customer, type, line1_hash) → address name
        self.territory_state_cache: dict[str, str | None] = {}  # state_value → territory name
        self._price_list = price_list
        self._company = company

    def load(self):
        """Pre-load all lookup tables from DB."""
        self._load_items()
        self._load_prices()
        self._load_bundles()
        self._load_territory_chain()
        self._load_existing_maps()
        self._load_company_accounts()
        self._load_link_field()

    def _load_items(self):
        rows = frappe.db.sql(
            "SELECT name, IFNULL(item_name, '') as item_name, "
            "IFNULL(woo_product_id, '') as woo_product_id, "
            "IFNULL(woo_variation_id, '') as woo_variation_id, "
            "IFNULL(disabled, 0) as disabled, "
            "IFNULL(item_group, '') as item_group "
            "FROM `tabItem`",
            as_dict=True,
        )
        self.item_name_to_item: dict[str, str] = {}  # lower(item_name) → item_code
        for r in rows:
            if r.item_group:
                self.item_groups[r.name] = r.item_group
            if not r.disabled:
                # Active items: available for SKU and product_id resolution
                self.sku_to_item[r.name] = r.name
                if r.woo_product_id:
                    self.woo_pid_to_item[str(r.woo_product_id).strip()] = r.name
                if r.woo_variation_id:
                    self.woo_vid_to_item[str(r.woo_variation_id).strip()] = r.name
            # All items (including disabled): available for name-based historical matching
            if r.item_name:
                self.item_name_to_item[r.item_name.strip().lower()] = r.name

    def _load_prices(self):
        rows = frappe.db.sql(
            "SELECT price_list, item_code, price_list_rate FROM `tabItem Price` "
            "WHERE selling = 1 AND IFNULL(price_list_rate, 0) > 0 "
            "AND IFNULL(customer, '') = ''",
            as_dict=True,
        )
        for r in rows:
            self.item_prices[(r.price_list, r.item_code)] = float(r.price_list_rate)

    def _load_bundles(self):
        rows = frappe.db.sql(
            "SELECT name, woo_bundle_id, IFNULL(free_shipping, 0) AS free_shipping "
            "FROM `tabWoo Jarz Bundle`",
            as_dict=True,
        )
        for r in rows:
            self.bundle_free_shipping[r.name] = bool(r.free_shipping)
            if r.woo_bundle_id:
                self.bundle_map[str(r.woo_bundle_id).strip()] = r.name

    def _load_territory_chain(self):
        territories = frappe.db.sql(
            "SELECT name, IFNULL(pos_profile, '') as pos_profile, "
            "IFNULL(delivery_income, 0) as delivery_income "
            "FROM `tabTerritory`",
            as_dict=True,
        )
        pos_profiles = {}
        pp_rows = frappe.db.sql(
            "SELECT name, IFNULL(warehouse, '') as warehouse, "
            "IFNULL(selling_price_list, '') as price_list "
            "FROM `tabPOS Profile`",
            as_dict=True,
        )
        for p in pp_rows:
            pos_profiles[p.name] = {"warehouse": p.warehouse, "price_list": p.price_list}

        for t in territories:
            pp = t.pos_profile
            pp_data = pos_profiles.get(pp, {}) if pp else {}
            self.territory_chain[t.name] = {
                "pos_profile": pp or None,
                "warehouse": pp_data.get("warehouse") or None,
                "price_list": pp_data.get("price_list") or None,
                "delivery_income": float(t.delivery_income or 0),
            }

    def _load_existing_maps(self):
        rows = frappe.db.sql(
            "SELECT woo_order_id FROM `tabWooCommerce Order Map` "
            "WHERE IFNULL(erpnext_sales_invoice, '') != ''",
            as_dict=True,
        )
        for r in rows:
            if r.woo_order_id:
                self.order_map_set.add(int(r.woo_order_id))

    def _load_company_accounts(self):
        company = self._company
        if not company:
            company = frappe.defaults.get_global_default("company")
        if not company:
            return
        row = frappe.db.get_value(
            "Company", company,
            ["default_cash_account", "default_bank_account",
             "custom_kashier_account", "default_receivable_account"],
            as_dict=True,
        )
        if row:
            self.company_accounts["Cash"] = row.get("default_cash_account")
            self.company_accounts["Instapay"] = row.get("default_bank_account")
            self.company_accounts["Kashier Card"] = row.get("custom_kashier_account")
            self.company_accounts["Kashier Wallet"] = row.get("custom_kashier_account")
            self.company_accounts["default_receivable_account"] = row.get("default_receivable_account")
        # Mobile Wallet: from Mode of Payment Account
        mw = frappe.db.get_value(
            "Mode of Payment Account",
            {"parent": "Mobile Wallet", "company": company},
            "default_account",
        )
        self.company_accounts["Mobile Wallet"] = mw or row.get("default_bank_account") if row else mw

    def _load_link_field(self):
        try:
            cols = frappe.db.get_table_columns("WooCommerce Order Map") or []
            if "erpnext_sales_invoice" in cols:
                self.link_field = "erpnext_sales_invoice"
            elif "sales_invoice" in cols:
                self.link_field = "sales_invoice"
        except Exception:
            pass

    def resolve_item(self, sku: str, product_id, variation_id=None) -> str | None:
        """Resolve a Woo line item to an ERPNext item_code via cache.

        Resolution order: variation_id → sku → product_id.
        """
        if variation_id and int(variation_id) > 0:
            found = self.woo_vid_to_item.get(str(variation_id).strip())
            if found:
                return found
        if sku and sku in self.sku_to_item:
            return self.sku_to_item[sku]
        if product_id:
            return self.woo_pid_to_item.get(str(product_id).strip())
        return None

    def resolve_item_by_name(self, item_name: str) -> str | None:
        """Resolve a Woo line item to an ERPNext item_code by item name (case-insensitive)."""
        if not item_name:
            return None
        return self.item_name_to_item.get(item_name.strip().lower())

    def get_price(self, item_code: str, price_list: str | None = None) -> float | None:
        pl = price_list or self._price_list
        if pl:
            return self.item_prices.get((pl, item_code))
        return None

    def get_bundle_code(self, product_id) -> str | None:
        if product_id:
            return self.bundle_map.get(str(product_id).strip())
        return None

    def bundle_has_free_shipping(self, bundle_code: str | None) -> bool:
        if not bundle_code:
            return False
        return bool(self.bundle_free_shipping.get(bundle_code))

    def get_territory_data(self, territory_name: str | None) -> dict:
        if not territory_name:
            return {}
        return self.territory_chain.get(territory_name, {})


def _is_processing_equivalent_woo_status(woo_status: str | None) -> bool:
    return _normalize_woo_status(woo_status) in PROCESSING_EQUIVALENT_WOO_STATUSES


def _map_status(woo_status: str | None, is_historical: bool = False) -> dict[str, Any]:
    """Map Woo status to ERPNext docstatus and custom state.
    
    Args:
        woo_status: WooCommerce order status
        is_historical: If True, creates paid invoices for completed orders (historical migration)
                      If False, creates unpaid submitted invoices (live orders)
    """
    s = _normalize_woo_status(woo_status)
    if s == "completed":
        if is_historical:
            # Historical: mark as paid (submitted + paid status)
            return {"docstatus": 1, "custom_state": "Completed", "is_paid": True}
        else:
            # Live: mark as submitted but unpaid
            return {"docstatus": 1, "custom_state": "Completed", "is_paid": False}
    if _is_processing_equivalent_woo_status(s):
        # Processing = payment received, not shipped yet. Submit but never mark as paid.
        return {"docstatus": 1, "custom_state": "Processing", "is_paid": False}
    if s == "out-for-delivery":
        return {"docstatus": 1, "custom_state": "Out for Delivery", "is_paid": False}
    if s in {"cancelled", "refunded", "failed"}:
        if is_historical:
            # Historical: keep as Draft to avoid GL entry pollution from submit+cancel cycle
            return {"docstatus": 0, "custom_state": "Cancelled", "is_paid": False}
        return {"docstatus": 2, "custom_state": "Cancelled", "is_paid": False}
    return {"docstatus": 0, "custom_state": "Draft", "is_paid": False}


def _map_payment_method(woo_payment_method: str | None, woo_payment_method_title: str | None = None) -> str | None:
    """Map a WooCommerce payment method onto ERPNext ``custom_payment_method``.

    The table itself lives in :mod:`jarz_woocommerce_integration.services.payment_map`
    so inbound and outbound cannot drift apart: this used to be a hand-rolled
    if/elif chain here and a separate one in ``outbound_sync``, which is how a
    method could map one way in and a different way back out.

    Behaviour is unchanged — ``payment_map.woo_to_erpnext`` accepts the same
    inputs this chain did, including the legacy aliases (``card``, and ``kashier``
    with its title-aware wallet/card split) that the store still sends but that we
    never emit:

    - ``cod`` -> Cash
    - ``instapay`` -> Instapay
    - ``wallet`` -> Mobile Wallet
    - ``card`` / ``kashier_card`` -> Kashier Card
    - ``kashier`` -> title-aware (title contains "wallet" -> Kashier Wallet, else Kashier Card)
    - ``kashier_wallet`` -> Kashier Wallet
    - ``credit`` / ``on_account`` -> Credit (the id this app now *emits* for a B2B
      on-account sale, so the round trip is stable instead of echoing back ``cod``)
    - anything else / blank -> ``None`` (caller logs and skips the Payment Entry)
    """
    if not woo_payment_method:
        return None

    # Local import for the same reason BundleProcessor is imported locally below:
    # no hard dependency at module import time, so a missing sibling module can
    # never take the whole inbound lane (crons, hooks, outbound) down with it.
    from jarz_woocommerce_integration.services.payment_map import woo_to_erpnext

    # Input normalisation stays on this side. The old chain did `.lower().strip()`
    # before matching, and 10.7k historical orders were mapped that way; keeping it
    # here means inbound behaviour is identical no matter how the shared table
    # chooses to normalise. The title is passed through untouched — the wallet/card
    # split on the legacy "kashier" alias is the table's contract, not ours.
    method = str(woo_payment_method).strip().lower()
    if not method:
        return None

    return woo_to_erpnext(method, woo_payment_method_title)


def _is_credit_payment_method(value: Any) -> bool:
    """True when an ERPNext-side spelling means the on-account credit sale."""
    try:
        from jarz_woocommerce_integration.services.payment_map import is_credit

        return bool(is_credit(value))
    except Exception:
        # Never let a mapping import failure decide that a credit invoice is
        # safe to overwrite; fall back to the literal comparison.
        return str(value or "").strip().casefold() == CREDIT_PAYMENT_METHOD.casefold()


def _read_invoice_field(inv, fieldname: str) -> Any:
    """Read a possibly-absent field off an invoice doc (or a test stub)."""
    try:
        getter = getattr(inv, "get", None)
        if callable(getter):
            value = getter(fieldname)
            if value is not None:
                return value
    except Exception:
        pass
    try:
        return getattr(inv, fieldname, None)
    except Exception:
        return None


def _invoice_is_on_account(inv) -> tuple[bool, str]:
    """``(is_on_account, reason)`` for an invoice this app is about to rewrite.

    Two independent signals, either of which is enough:

    * ``custom_payment_method == "Credit"`` -- the value itself;
    * ``custom_credit_terms_days > 0`` -- the permanent stamp jarz_pos writes at
      order creation, which survives even if something already clobbered the
      payment method.

    The terms field is read defensively: it does not exist on an un-migrated
    bench, and a missing column must not raise inside the inbound lane.
    """
    if _is_credit_payment_method(_read_invoice_field(inv, "custom_payment_method")):
        return True, "custom_payment_method=Credit"

    try:
        terms = _read_invoice_field(inv, CREDIT_TERMS_FIELD)
        if terms is not None and float(terms) > 0:
            return True, f"{CREDIT_TERMS_FIELD}={terms}"
    except Exception:
        pass

    return False, ""


# jarz_pos's dispatch moves an unpaid COD receivable onto this ledger with a
# Payment Entry against the invoice. That entry is a transfer, not the customer
# paying, so it must never count as "already paid" here.
COURIER_OUTSTANDING_ACCOUNT_PREFIX = "Courier Outstanding"
CASH_PAYMENT_METHOD = "Cash"


def _invoice_customer_payment_entries(invoice_name: str | None) -> list[str]:
    """Submitted customer Payment Entries against a Sales Invoice.

    Excludes the Courier Outstanding transfer dispatch posts (see above). Any
    lookup failure returns ``[]`` so the caller falls back to the old behaviour
    rather than raising inside the inbound lane.
    """
    if not invoice_name:
        return []
    try:
        parents = frappe.get_all(
            "Payment Entry Reference",
            filters={"reference_doctype": "Sales Invoice", "reference_name": invoice_name},
            pluck="parent",
        )
        if not parents:
            return []
        rows = frappe.get_all(
            "Payment Entry",
            filters={"name": ["in", list(set(parents))], "docstatus": 1, "payment_type": "Receive"},
            fields=["name", "paid_to"],
        )
    except Exception:
        return []
    return [
        r.get("name")
        for r in rows or []
        if not str(r.get("paid_to") or "").startswith(COURIER_OUTSTANDING_ACCOUNT_PREFIX)
    ]


def _apply_inbound_payment_method(inv, custom_payment_method: str | None, woo_id: Any = None) -> None:
    """Write the inbound-mapped payment method -- unless that would erase a credit sale.

    The store has no concept of an on-account order. jarz_pos writes
    ``custom_payment_method = "Credit"`` when a B2B shop takes one, then the Woo
    order still carries whatever gateway id it was placed with (historically
    ``cod``), so every later inbound update mapped that back to ``Cash`` and this
    echo wrote it onto the *submitted* invoice. In jarz_pos the ledger and the
    credit-limit queries key on that column, so the debt vanished from both while
    the money was still owed, and a later re-dispatch would charge the courier
    for a cash collection that never happens.

    So: never downgrade a credit invoice.

    Nor a paid one. A COD order a line manager settles in the POS (e.g. Kashier,
    Woo 17783) is re-stamped ``Kashier Card`` with a real Payment Entry, but the
    store still says ``cod``; the next Woo webhook mapped that to ``Cash`` and
    the badge and receipt promised cash collection again. So a submitted invoice
    that already holds a customer Payment Entry keeps its non-cash method when
    the inbound value is ``Cash``.

    Anything else behaves exactly as before. Skips are logged -- a real
    mismatch should be visible, not silent.
    """
    incoming = str(custom_payment_method or "").strip()
    if not incoming:
        return

    if not _is_credit_payment_method(incoming):
        on_account, reason = _invoice_is_on_account(inv)
        if on_account:
            existing = _read_invoice_field(inv, "custom_payment_method")
            frappe.logger("jarz_woocommerce.order_sync").warning({
                "event": "woo_credit_payment_method_preserved",
                "invoice": getattr(inv, "name", None),
                "woo_order_id": woo_id,
                "existing": existing,
                "rejected_inbound_value": incoming,
                "reason": reason,
            })
            create_sync_log_entry(
                "CreditPaymentMethodPreserved",
                "NeedsReview",
                (
                    f"woo_credit_payment_method_preserved: invoice "
                    f"{getattr(inv, 'name', None)} is an on-account sale ({reason}); "
                    f"kept custom_payment_method={existing!r} instead of writing "
                    f"{incoming!r} from WooCommerce order {woo_id}. "
                    "If the shop really paid by another method, change it in ERPNext."
                ),
                woo_order_id=woo_id,
            )
            return

    if incoming.casefold() == CASH_PAYMENT_METHOD.casefold() and getattr(inv, "docstatus", 0) == 1:
        existing = str(_read_invoice_field(inv, "custom_payment_method") or "").strip()
        if existing and existing.casefold() != CASH_PAYMENT_METHOD.casefold():
            payments = _invoice_customer_payment_entries(getattr(inv, "name", None))
            if payments:
                frappe.logger("jarz_woocommerce.order_sync").warning({
                    "event": "woo_paid_payment_method_preserved",
                    "invoice": getattr(inv, "name", None),
                    "woo_order_id": woo_id,
                    "existing": existing,
                    "rejected_inbound_value": incoming,
                    "payment_entries": payments,
                })
                create_sync_log_entry(
                    "PaidPaymentMethodPreserved",
                    "NeedsReview",
                    (
                        f"woo_paid_payment_method_preserved: invoice "
                        f"{getattr(inv, 'name', None)} is already paid "
                        f"({', '.join(payments)}); kept custom_payment_method={existing!r} "
                        f"instead of writing {incoming!r} from WooCommerce order {woo_id}."
                    ),
                    woo_order_id=woo_id,
                )
                return

    try:
        if inv.docstatus == 1:
            inv.db_set("custom_payment_method", incoming, commit=False)
        else:
            inv.custom_payment_method = incoming
    except Exception:
        pass


def _carry_credit_terms_from_source(
    inv_data: dict[str, Any],
    source_invoice_name: str | None,
    woo_id: Any = None,
) -> None:
    """Preserve an on-account sale across a Woo-initiated amendment.

    The replacement invoice is built from the Woo payload, and the store only
    ever carried the gateway id the order was placed with -- never the fact that
    a shop took it on account. Without this, amending a credit order converts an
    open receivable into a Cash sale on the replacement.
    """
    if not source_invoice_name:
        return

    def _source_value(fieldname: str) -> Any:
        try:
            return frappe.db.get_value("Sales Invoice", source_invoice_name, fieldname)
        except Exception:
            # Un-migrated bench: the credit-terms column may not exist.
            return None

    source_method = _source_value("custom_payment_method")
    terms = _source_value(CREDIT_TERMS_FIELD)

    terms_days = 0.0
    try:
        terms_days = float(terms) if terms is not None else 0.0
    except Exception:
        terms_days = 0.0

    if not (_is_credit_payment_method(source_method) or terms_days > 0):
        return

    # A credit sale the shop already settled is no longer an open receivable, and
    # the amendment's paid lane will rebuild that payment from the source's own
    # method. Carrying "Credit" onto the replacement there would hand the paid
    # lane a method with no bank account behind it, so leave that case alone --
    # the debt this guard exists to protect is the *unsettled* one.
    try:
        settled = frappe.db.exists(
            "Payment Entry Reference",
            {
                "reference_doctype": "Sales Invoice",
                "reference_name": source_invoice_name,
                "docstatus": 1,
            },
        )
    except Exception:
        settled = None
    if settled:
        return

    inv_data["custom_payment_method"] = CREDIT_PAYMENT_METHOD
    if terms_days > 0:
        inv_data[CREDIT_TERMS_FIELD] = terms

    frappe.logger("jarz_woocommerce.order_sync").warning({
        "event": "woo_credit_carried_to_amendment",
        "source_invoice": source_invoice_name,
        "woo_order_id": woo_id,
        "credit_terms_days": terms,
    })


def _sales_invoice_has_field(fieldname: str) -> bool:
    try:
        return bool(frappe.get_meta("Sales Invoice").has_field(fieldname))
    except Exception:
        return False


def _is_checked(value: Any) -> bool:
    """Strict Check-field truthiness (a MagicMock or arbitrary object is NOT checked)."""
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return int(value) == 1
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes"}
    return False


def _invoice_is_pickup(inv: Any) -> bool:
    """True when the invoice is flagged ``custom_is_pickup`` (no delivery fee)."""
    if inv is None:
        return False
    try:
        return _is_checked(_row_value(inv, "custom_is_pickup", 0))
    except Exception:
        return False


#: jarz_pos-owned Sales Invoice fields a Woo amendment replacement inherits from
#: its source (the same set jarz_pos's own amendment carries).
_CARRIED_CONTEXT_TEXT_FIELDS = (
    "custom_order_purpose",
    "custom_commercial_policy",
    "custom_policy_reason",
)
_CARRIED_CONTEXT_CHECK_FIELDS = (
    "custom_is_pickup",
    "custom_no_courier",
)


_STANDARD_ORDER_PURPOSES = {"", "standard"}


def _source_zero_shipping_was_a_policy_decision(source_invoice_name: str | None) -> bool:
    """True when the amendment source carried a commercial context that suppresses delivery.

    A non-Standard ``custom_order_purpose`` / ``custom_commercial_policy`` (B2B
    Supply, Sample - No Courier, Free Shipping Waiver, ...) or ``custom_no_courier``.
    Only then is "the source billed no Shipping Income" a decision the
    replacement must keep; a Standard order's zero came from its basket or
    address and must be re-derived. Fields missing from meta or unreadable
    source -> False (keep the normal policy).
    """
    if not source_invoice_name:
        return False
    try:
        fields = [
            f for f in ("custom_order_purpose", "custom_commercial_policy", "custom_no_courier")
            if _sales_invoice_has_field(f)
        ]
        if not fields:
            return False
        row = frappe.db.get_value("Sales Invoice", source_invoice_name, fields, as_dict=True) or {}
    except Exception:
        return False
    for fieldname in ("custom_order_purpose", "custom_commercial_policy"):
        value = str(row.get(fieldname) or "").strip().lower()
        if fieldname in row and value not in _STANDARD_ORDER_PURPOSES:
            return True
    return _is_checked(row.get("custom_no_courier"))


def _source_invoice_had_shipping_row(source_invoice_name: str | None, company: str | None = None) -> bool | None:
    """Did the source invoice charge the customer a delivery fee?

    ``True`` / ``False`` when the source's ``Sales Taxes and Charges`` rows could
    be read; ``None`` when they could not (callers must then keep their default
    behaviour). A row counts as the delivery charge when it has a positive
    amount and is identified the way the app identifies its own row:

    * booked to the company's Shipping Income account, or to the legacy
      Freight account (``_get_shipping_income_account`` /
      ``_legacy_shipping_income_account`` — the accounts this app writes), or
    * described ``Shipping Income ...`` (``_get_delivery_charge_rows``), or
    * described with "ship" / "delivery" — the same fallback outbound uses for
      rows booked elsewhere (``outbound_sync._compute_shipping_total``), so a
      POS-written delivery row under another description is not missed.

    Deliberately wide: a false "had shipping" only keeps today's behaviour,
    while a false "no shipping" would drop a charge the customer owes.
    """
    if not source_invoice_name:
        return None
    try:
        rows = frappe.get_all(
            "Sales Taxes and Charges",
            filters={"parent": source_invoice_name, "parenttype": "Sales Invoice"},
            fields=["charge_type", "account_head", "description", "tax_amount"],
        ) or []
    except Exception:
        return None

    shipping_accounts: set[str] = set()
    if company:
        for resolver in (_get_shipping_income_account, _legacy_shipping_income_account):
            try:
                account = str(resolver(company) or "").strip().casefold()
            except Exception:
                account = ""
            if account:
                shipping_accounts.add(account)

    for row in rows:
        try:
            amount = float(_row_value(row, "tax_amount", 0) or 0)
        except Exception:
            amount = 0.0
        if amount <= 0:
            continue
        account = str(_row_value(row, "account_head", "") or "").strip().casefold()
        description = str(_row_value(row, "description", "") or "").strip()
        if account and account in shipping_accounts:
            return True
        if description.startswith("Shipping Income"):
            return True
        folded = description.casefold()
        if "ship" in folded or "delivery" in folded:
            return True
    return False


def _carry_order_context_from_source(
    inv_data: dict[str, Any],
    source_invoice_name: str | None,
    woo_id: Any = None,
) -> None:
    """Keep the source invoice's order context on a Woo amendment.

    The replacement is built from the Woo payload, which knows nothing of the
    POS-side context of the order: its purpose ("B2B Supply", "Employee",
    "Sample - No Courier", ...), the commercial policy that purpose resolved to
    (and its reason), whether it needs no courier, or that the customer collects
    it. Woo 17756's replacement -2 came back as purpose "Standard", lost
    ``custom_is_pickup`` and gained a 60 EGP territory shipping charge. These
    are the same fields jarz_pos's own amendment carries over. They are owned by
    jarz_pos, so they are read and written as plain Sales Invoice columns, and
    only when the site's meta has them.

    Text fields are carried when the source has a non-blank value; Check fields
    only when the source has them ticked (an unticked source leaves the
    replacement on its default).

    ``custom_is_pickup`` is set on ``inv_data`` BEFORE the doc is built, so
    ``_apply_delivery_charge_policy`` on the create path sees it and adds no
    shipping row (see ``_resolve_delivery_charge_policy``).
    """
    if not source_invoice_name:
        return

    fields = [
        fieldname
        for fieldname in (*_CARRIED_CONTEXT_TEXT_FIELDS, *_CARRIED_CONTEXT_CHECK_FIELDS)
        if _sales_invoice_has_field(fieldname)
    ]
    if not fields:
        return

    try:
        source = frappe.db.get_value("Sales Invoice", source_invoice_name, fields, as_dict=True) or {}
    except Exception:
        return

    carried: dict[str, Any] = {}
    for fieldname in _CARRIED_CONTEXT_TEXT_FIELDS:
        if fieldname not in fields:
            continue
        value = str(source.get(fieldname) or "").strip()
        if value:
            inv_data[fieldname] = value
            carried[fieldname] = value
    for fieldname in _CARRIED_CONTEXT_CHECK_FIELDS:
        if fieldname in fields and _is_checked(source.get(fieldname)):
            inv_data[fieldname] = 1
            carried[fieldname] = 1

    if carried:
        try:
            frappe.logger("jarz_woocommerce.order_sync").warning({
                "event": "woo_order_context_carried_to_amendment",
                "source_invoice": source_invoice_name,
                "woo_order_id": woo_id,
                **carried,
            })
        except Exception:
            pass


def _resolve_invoice_bound_price_list(
    resolved_price_list: str | None,
    *,
    woo_id: Any = None,
    amended_from: str | None = None,
    linked_invoice_name: str | None = None,
) -> str | None:
    """Price an already-invoiced Woo order from the list its invoice was sold on.

    The territory / POS Profile lookup only knows the branch's DEFAULT list. That
    is right for an order born on the website, but not for one the POS created
    and mirrored to Woo on another list (B2B Selling, Employee, Sample, ...).

    Woo order 17756 (2026-10-01): a B2B order for "Cloud nine specialty coffee"
    was sold on "B2B Selling" (Medium jar 77) and amended in the POS to
    ACC-SINV-2026-18624-1. The outbound push fired ``order.updated``; the payload
    held exactly the same four lines at 77.00, but inbound rebuilt them from the
    profile's "Standard Selling" list at 120. The line signature then carried rate
    and price_list_rate (it compares identity only since — see
    ``_invoice_line_identity``), so ``_submitted_invoice_matches_target_lines`` said "items
    changed", the item-edit gate enqueued a Woo amendment, and the replacement
    ACC-SINV-2026-18624-2 billed the shop 540 instead of 308. The echo guard
    cannot save this: it leaves the stored hash stale on purpose, so the next
    poll re-runs the same wrong comparison. Any hash change on an order priced
    from a non-default list was being read as a customer item edit and re-priced
    at retail.

    So, when this Woo order already belongs to an ERPNext invoice, that invoice's
    ``selling_price_list`` wins:

    1. ``amended_from`` (the cancelled source of a Woo amendment), else
    2. the linked invoice, but only while it is submitted (docstatus 1) — that is
       the document the item-edit gate compares against. Drafts keep the old
       behaviour: their items are rebuilt from the payload anyway.

    The list is only adopted when it is non-empty, differs from the resolved one,
    and names an enabled selling Price List. Anything else — including any DB
    error — returns ``resolved_price_list`` unchanged, so website orders (whose
    invoice list IS the profile list) behave exactly as before.
    """
    if not amended_from and not linked_invoice_name:
        return resolved_price_list

    source_invoice = amended_from or linked_invoice_name
    source_kind = "amended_from" if amended_from else "linked_invoice"
    try:
        if amended_from:
            # The source is already cancelled (docstatus 2) by the amendment job
            # when this runs; its header still records what it was sold on.
            bound_list = frappe.db.get_value("Sales Invoice", amended_from, "selling_price_list")
        else:
            row = frappe.db.get_value(
                "Sales Invoice",
                linked_invoice_name,
                ["docstatus", "selling_price_list"],
                as_dict=True,
            )
            if not row or int(row.get("docstatus") or 0) != 1:
                return resolved_price_list
            bound_list = row.get("selling_price_list")

        bound_list = str(bound_list or "").strip()
        if not bound_list or bound_list == str(resolved_price_list or "").strip():
            return resolved_price_list

        pl_row = frappe.db.get_value(
            "Price List",
            bound_list,
            ["selling", "enabled"],
            as_dict=True,
        )
        if not pl_row or not int(pl_row.get("selling") or 0) or not int(pl_row.get("enabled") or 0):
            frappe.logger("jarz_woocommerce.order_sync").warning({
                "event": "woo_invoice_price_list_not_usable",
                "woo_order_id": woo_id,
                "source_invoice": source_invoice,
                "source_kind": source_kind,
                "invoice_price_list": bound_list,
                "kept_price_list": resolved_price_list,
                "reason": "missing" if not pl_row else "disabled_or_not_selling",
            })
            return resolved_price_list
    except Exception:
        # A DB hiccup must never block the order; fall back to the profile list.
        return resolved_price_list

    try:
        frappe.logger("jarz_woocommerce.order_sync").warning({
            "event": "woo_invoice_price_list_preserved",
            "woo_order_id": woo_id,
            "source_invoice": source_invoice,
            "source_kind": source_kind,
            "invoice_price_list": bound_list,
            "profile_price_list": resolved_price_list,
        })
    except Exception:
        pass
    return bound_list


def _should_treat_inbound_order_as_paid(
    woo_status: str | None,
    custom_payment_method: str | None,
    status_map: dict[str, Any] | None = None,
    is_historical: bool = False,
) -> bool:
    """Return whether inbound processing should settle the invoice with a Payment Entry."""
    status = _normalize_woo_status(woo_status)
    if status in NON_PAYABLE_WOO_STATUSES:
        return False
    # An on-account sale is unpaid by definition: the receivable stays open
    # against the shop until it settles off-store. No store status can settle it.
    # (Without this a historical re-import of a completed credit order would take
    # the is_paid branch below; _resolve_paid_to_account has no account for
    # "Credit", so it only ever produced a Payment Entry Creation Failed error --
    # but "unpaid on purpose" should be stated here, not discovered downstream.)
    if _is_credit_payment_method(custom_payment_method):
        return False
    if status_map and status_map.get("is_paid"):
        return True
    if is_historical:
        return False
    return (
        (custom_payment_method or "").strip() in KASHIER_AUTO_PAY_METHODS
        and (_is_processing_equivalent_woo_status(status) or status == "completed")
    )


def _add_payment_failure_comment(invoice_name: str, woo_order_id: Any) -> None:
    message = (
        f"Order {woo_order_id} cancelled because WooCommerce reported a payment failure."
    )

    existing = frappe.get_all(
        "Comment",
        filters={
            "reference_doctype": "Sales Invoice",
            "reference_name": invoice_name,
            "comment_type": "Comment",
            "content": ["like", "%payment failure%"],
        },
        limit=1,
    )
    if not existing:
        try:
            frappe.get_doc("Sales Invoice", invoice_name).add_comment("Comment", message)
        except Exception:
            frappe.log_error(
                frappe.get_traceback(),
                "Woo Payment Failure Comment Error",
            )


def _format_datetime_for_woo(dt_val: datetime) -> str:
    if dt_val.tzinfo is None:
        dt_val = dt_val.replace(tzinfo=timezone.utc)
    dt_utc = dt_val.astimezone(timezone.utc)
    return dt_utc.replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _minutes_ago_for_woo(minutes: int) -> str:
    return _format_datetime_for_woo(datetime.now(timezone.utc) - timedelta(minutes=int(minutes)))


def _extract_order_modified_ts(order: dict[str, Any]) -> datetime | None:
    for key in ("date_modified_gmt", "date_modified", "date_created_gmt", "date_created"):
        raw = order.get(key)
        if not raw:
            continue
        try:
            dt_val = get_datetime(raw)
            if dt_val is None:
                continue
            if dt_val.tzinfo is None:
                dt_val = dt_val.replace(tzinfo=timezone.utc)
            return dt_val.astimezone(timezone.utc)
        except Exception:  # noqa: BLE001
            continue
    return None


def _extract_order_cursor(order: dict[str, Any]) -> tuple[datetime | None, int]:
    modified_at = _extract_order_modified_ts(order)
    try:
        order_id = int(order.get("id") or 0)
    except Exception:  # noqa: BLE001
        order_id = 0
    return modified_at, order_id


def _safe_int(value: Any, default: int) -> int:
    try:
        return int(value)
    except Exception:  # noqa: BLE001
        return int(default)


def _safe_float(value: Any, default: float) -> float:
    """Float coercion that treats blank/None as "not configured", not as zero."""
    if value in (None, ""):
        return float(default)
    try:
        return float(value)
    except Exception:  # noqa: BLE001
        return float(default)


def _get_setting_int(settings: Any, fieldname: str, default: int) -> int:
    return max(1, _safe_int(getattr(settings, fieldname, default) or default, default))


def _get_order_sync_cursor(settings: Any, cursor_name: str) -> tuple[datetime | None, int]:
    fields = ORDER_SYNC_CURSOR_FIELDS[cursor_name]
    raw_modified = getattr(settings, fields["modified"], None)
    modified_at = None
    if raw_modified:
        try:
            modified_at = get_datetime(raw_modified)
            if modified_at is not None and modified_at.tzinfo is None:
                modified_at = modified_at.replace(tzinfo=timezone.utc)
            if modified_at is not None:
                modified_at = modified_at.astimezone(timezone.utc)
        except Exception:  # noqa: BLE001
            modified_at = None
    order_id = _safe_int(getattr(settings, fields["order_id"], 0) or 0, 0)
    return modified_at, order_id


def _set_order_sync_cursor(
    settings: Any,
    cursor_name: str,
    modified_at: datetime | None,
    order_id: int,
    synced_on: datetime | None = None,
) -> None:
    fields = ORDER_SYNC_CURSOR_FIELDS[cursor_name]
    updates = {
        fields["order_id"]: int(order_id or 0),
        fields["synced_on"]: synced_on or frappe.utils.now_datetime(),
    }
    if modified_at is not None:
        updates[fields["modified"]] = _format_datetime_for_woo(modified_at)

    for fieldname, value in updates.items():
        frappe.db.set_single_value("WooCommerce Settings", fieldname, value)
        setattr(settings, fieldname, value)


def _window_saturated_without_progress(metrics: dict[str, Any], cursor_before: datetime) -> bool:
    """True when a window read hit its page budget yet saw nothing past the cursor."""
    pages_fetched = _safe_int(metrics.get("pages_fetched") or 0, 0)
    total_pages = _safe_int(metrics.get("total_pages") or 0, 0)
    max_pages = _safe_int(metrics.get("max_pages") or 0, 0)
    if not pages_fetched or not max_pages or pages_fetched < max_pages or total_pages <= pages_fetched:
        return False
    latest_raw = metrics.get("latest_seen_modified_gmt")
    if not latest_raw:
        return True
    try:
        latest_dt = get_datetime(latest_raw)
        if latest_dt.tzinfo is None:
            latest_dt = latest_dt.replace(tzinfo=timezone.utc)
        return latest_dt.astimezone(timezone.utc) <= cursor_before
    except Exception:  # noqa: BLE001
        return False


def _update_order_sync_cursor_from_metrics(settings: Any, cursor_name: str, metrics: dict[str, Any]) -> None:
    latest_raw = metrics.get("latest_seen_modified_gmt")
    latest_dt = None
    if latest_raw:
        try:
            latest_dt = get_datetime(latest_raw)
            if latest_dt is not None and latest_dt.tzinfo is None:
                latest_dt = latest_dt.replace(tzinfo=timezone.utc)
            if latest_dt is not None:
                latest_dt = latest_dt.astimezone(timezone.utc)
        except Exception:  # noqa: BLE001
            latest_dt = None
    latest_order_id = _safe_int(metrics.get("latest_seen_order_id") or 0, 0)
    # Never move backwards. A run that only re-read the overlap reports a
    # latest-seen time BEFORE the cursor; writing it back widened the next
    # window and could walk the cursor into a block it can never leave.
    current_dt, current_order_id = _get_order_sync_cursor(settings, cursor_name)
    if latest_dt is None:
        latest_order_id = current_order_id
    elif current_dt is not None and (
        latest_dt < current_dt or (latest_dt == current_dt and latest_order_id < current_order_id)
    ):
        latest_dt, latest_order_id = current_dt, current_order_id
    _set_order_sync_cursor(settings, cursor_name, latest_dt, latest_order_id)


def _serialize_sync_message(message: Any, limit: int = 1000) -> str:
    if message is None:
        return ""
    if isinstance(message, str):
        text = message
    else:
        try:
            text = json.dumps(message, ensure_ascii=False, default=str, sort_keys=True)
        except Exception:  # noqa: BLE001
            text = str(message)
    return text[:limit]


def create_sync_log_entry(
    operation: str,
    status: str,
    message: Any,
    *,
    woo_order_id: int | None = None,
    started_on: datetime | None = None,
):
    try:
        return frappe.get_doc(
            {
                "doctype": "WooCommerce Sync Log",
                "operation": operation,
                "woo_order_id": woo_order_id,
                "status": status,
                "message": _serialize_sync_message(message),
                "started_on": started_on or frappe.utils.now_datetime(),
            }
        ).insert(ignore_permissions=True)
    except Exception:  # noqa: BLE001
        return None


def finish_sync_log_entry(
    log_doc: Any,
    status: str,
    message: Any,
    *,
    traceback: str | None = None,
    started_on: datetime | None = None,
) -> None:
    if not log_doc:
        return
    ended_on = frappe.utils.now_datetime()
    duration = None
    if started_on is not None:
        duration = (ended_on - started_on).total_seconds()
    try:
        updates = {
            "status": status,
            "message": _serialize_sync_message(message),
            "ended_on": ended_on,
        }
        if duration is not None:
            updates["duration"] = duration
        if traceback:
            updates["traceback"] = traceback[:2000]
        log_doc.db_set(updates, commit=True)
    except Exception:  # noqa: BLE001
        pass


def _list_orders_window(
    client: WooClient,
    params: dict[str, Any],
    max_pages: int = 1,
) -> tuple[list[dict[str, Any]], int, int]:
    base_params = (params or {}).copy()
    per_page = max(1, min(int(base_params.get("per_page") or 20), 100))
    page = max(1, int(base_params.get("page") or 1))
    page_limit = max(1, int(max_pages or 1))
    base_params["per_page"] = per_page

    orders: list[dict[str, Any]] = []
    pages_fetched = 0
    total_pages = 0

    while pages_fetched < page_limit:
        current_params = base_params.copy()
        current_params["page"] = page
        page_orders, _, response_total_pages = client.list_orders_with_meta(params=current_params)
        pages_fetched += 1
        total_pages = max(total_pages, int(response_total_pages or 0))

        if not page_orders:
            break

        orders.extend(page_orders)

        if len(page_orders) < per_page:
            break
        if response_total_pages and page >= int(response_total_pages):
            break

        page += 1

    return orders, pages_fetched, total_pages


def _transient_window_skip(
    exc: WooTransientError,
    *,
    operation: str,
    params: dict[str, Any],
    max_pages: int,
) -> dict[str, Any]:
    """Record a transient Woo fetch failure as a soft skip.

    The store answered in a way we cannot parse (HTML/WAF/rate-limit page, 429,
    5xx) even after the HTTP client exhausted its retries. That is the store's
    problem, not a bug here: log a warning, skip this window, and let the next
    scheduled run pick it up again. The sync cursor is deliberately left where it
    was, so nothing is silently lost.
    """

    detail = {
        "event": "woo_order_window_transient_skip",
        "operation": operation,
        "status_code": getattr(exc, "status_code", None),
        "url": getattr(exc, "url", None),  # already credential-sanitized by http_client
        "message": str(exc)[:500],
        "params": dict(params or {}),  # window bounds only — never credentials
        "max_pages": max_pages,
    }
    try:
        # warning, not error: transient upstream noise must not page us.
        frappe.logger().warning(detail)
    except Exception:  # noqa: BLE001
        pass
    return detail


def _resolve_posting_date(order: dict, is_historical: bool) -> str:
    """Return the posting_date to use for a Sales Invoice.

    For historical imports, use the original WooCommerce order creation date.
    For live orders, use today.
    """
    if is_historical:
        raw = order.get("date_created") or order.get("date_completed") or ""
        if raw:
            # WooCommerce dates come as "2025-01-15T12:30:00" or "2025-01-15"
            date_part = str(raw).split("T")[0].strip()
            if date_part and len(date_part) >= 10:
                return date_part
    return frappe.utils.today()


ORDER_CONTACT_SNAPSHOT_FIELDS = (
    "woo_order_display_name",
    "woo_billing_name",
    "woo_shipping_name",
    "woo_order_phone",
    "woo_order_phone_normalized",
    "woo_order_email",
    "woo_customer_id_snapshot",
    "woo_contact_hash",
)

ORDER_TERRITORY_SNAPSHOT_FIELDS = (
    "woo_billing_state",
    "woo_shipping_state",
    "resolved_order_territory",
    "woo_territory_hash",
)


def _normalize_order_contact_text(value: Any) -> str:
    return " ".join(str(value or "").split()).strip()


def _normalize_order_contact_email(value: Any) -> str:
    return _normalize_order_contact_text(value).lower()


def _normalize_order_contact_phone(value: Any) -> str:
    raw = _normalize_order_contact_text(value)
    if not raw:
        return ""
    digits = "".join(ch for ch in raw if ch.isdigit())
    if not digits:
        return ""
    return f"+{digits}" if raw.startswith("+") else digits


def _compose_order_contact_name(address: dict) -> str:
    first_name = _normalize_order_contact_text(address.get("first_name"))
    last_name = _normalize_order_contact_text(address.get("last_name"))
    if first_name or last_name:
        return " ".join(part for part in (first_name, last_name) if part)
    return _normalize_order_contact_text(address.get("company"))


def _compose_order_address_fingerprint(address: dict) -> str:
    """Street-level fingerprint of one Woo address block.

    Deliberately excludes ``state``: that drives Territory resolution and is
    already covered by :func:`_compute_territory_hash`, which triggers different
    downstream work. This covers the part nothing else watched.
    """
    return "|".join(
        _normalize_order_contact_text(address.get(key)).lower()
        for key in ("address_1", "address_2", "city", "postcode", "country")
    )


def _compute_contact_hash(snapshot: dict[str, Any]) -> str:
    import hashlib

    payload = {
        "woo_order_display_name": snapshot.get("woo_order_display_name") or "",
        "woo_billing_name": snapshot.get("woo_billing_name") or "",
        "woo_shipping_name": snapshot.get("woo_shipping_name") or "",
        "woo_order_phone_normalized": snapshot.get("woo_order_phone_normalized") or "",
        "woo_order_email": snapshot.get("woo_order_email") or "",
        "woo_customer_id_snapshot": snapshot.get("woo_customer_id_snapshot") or "",
        # Street address was watched by nothing: not by _compute_order_hash
        # (id/total/currency/shipping/lines), not by the territory hash (states
        # only), and not here. A customer correcting their building number on
        # the website therefore matched all three hashes and the order was
        # dropped as "unchanged" before any address code ran.
        "woo_billing_address_fingerprint": snapshot.get("woo_billing_address_fingerprint") or "",
        "woo_shipping_address_fingerprint": snapshot.get("woo_shipping_address_fingerprint") or "",
    }
    encoded = json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _extract_order_contact_snapshot(order: dict) -> dict[str, Any]:
    billing = order.get("billing") or {}
    shipping = order.get("shipping") or {}
    billing_name = _compose_order_contact_name(billing)
    shipping_name = _compose_order_contact_name(shipping)
    order_display_name = (
        shipping_name
        or billing_name
        or _normalize_order_contact_email(billing.get("email") or order.get("customer_email"))
        or f"Woo Guest {order.get('id')}"
    )
    raw_phone = _normalize_order_contact_text(shipping.get("phone") or billing.get("phone"))
    customer_id = order.get("customer_id")

    snapshot = {
        "customer_name": order_display_name,
        "woo_order_display_name": order_display_name,
        "woo_billing_name": billing_name,
        "woo_shipping_name": shipping_name,
        "woo_order_phone": raw_phone,
        "woo_order_phone_normalized": _normalize_order_contact_phone(raw_phone),
        "woo_order_email": _normalize_order_contact_email(billing.get("email") or order.get("customer_email")),
        "woo_customer_id_snapshot": str(customer_id) if customer_id not in (None, "", 0, "0") else "",
        # Hash inputs only — not in ORDER_CONTACT_SNAPSHOT_FIELDS, so they are
        # not persisted as columns and need no schema change. The resulting
        # woo_contact_hash is what gets stored and compared.
        "woo_billing_address_fingerprint": _compose_order_address_fingerprint(billing),
        "woo_shipping_address_fingerprint": _compose_order_address_fingerprint(shipping),
    }
    snapshot["woo_contact_hash"] = _compute_contact_hash(snapshot)
    return snapshot


def _compute_territory_hash(snapshot: dict[str, Any]) -> str:
    import hashlib

    payload = {
        "woo_billing_state": snapshot.get("woo_billing_state") or "",
        "woo_shipping_state": snapshot.get("woo_shipping_state") or "",
        "resolved_order_territory": snapshot.get("resolved_order_territory") or "",
    }
    encoded = json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _extract_order_territory_snapshot(
    order: dict,
    *,
    territory_state_cache: dict | None = None,
) -> dict[str, Any]:
    billing = order.get("billing") or {}
    shipping = order.get("shipping") or {}
    billing_state = _normalize_order_contact_text(billing.get("state"))
    shipping_state = _normalize_order_contact_text(shipping.get("state"))

    resolved_order_territory = ""
    for state_value in (shipping_state, billing_state):
        if not state_value:
            continue
        try:
            territory = _resolve_territory_from_state(
                state_value,
                territory_state_cache=territory_state_cache,
            )
        except Exception:
            territory = None
        if territory:
            resolved_order_territory = territory
            break

    snapshot = {
        "woo_billing_state": billing_state,
        "woo_shipping_state": shipping_state,
        "resolved_order_territory": resolved_order_territory,
    }
    snapshot["woo_territory_hash"] = _compute_territory_hash(snapshot)
    return snapshot


def _audit_order_territory_resolution(
    *,
    woo_id: Any,
    territory_snapshot: dict[str, Any],
    effective_territory: str | None,
    customer: str | None,
) -> str:
    """Return a one-line diagnosis of how this order's Territory was resolved.

    Inbound resolves Territory from ``shipping.state`` then ``billing.state`` and,
    when neither maps, silently falls back to ``Customer.territory``. That fallback
    is correct — the Woo payload is the only input available at this point and we
    are deliberately NOT changing what wins — but it was invisible: the Order Map's
    ``needs_territory_recheck`` flag only ever fires when the *POS Profile* could
    not be resolved, so an order whose own states resolve to nothing but whose
    customer happens to carry a territory looked perfectly healthy.

    This makes that case auditable without changing the outcome: the returned
    string is stored on ``WooCommerce Order Map.last_territory_error`` (a field
    that already existed in the schema and was written by nothing), and an
    unresolved order additionally raises a throttled Error Log so the states that
    map to no Territory can be found and fixed at the source.

    Returns "" when the order resolved its own Territory — the healthy case.
    """
    resolved = str(territory_snapshot.get("resolved_order_territory") or "").strip()
    if resolved:
        return ""

    shipping_state = str(territory_snapshot.get("woo_shipping_state") or "").strip()
    billing_state = str(territory_snapshot.get("woo_billing_state") or "").strip()
    effective = str(effective_territory or "").strip()

    if effective:
        detail = (
            f"Order-level territory unresolved (shipping_state={shipping_state!r}, "
            f"billing_state={billing_state!r}); fell back to Customer.territory "
            f"{effective!r}."
        )
    else:
        detail = (
            f"Order-level territory unresolved (shipping_state={shipping_state!r}, "
            f"billing_state={billing_state!r}) and the customer carries no territory "
            f"either — this invoice has NO territory, so it gets no delivery income "
            f"and no branch POS Profile from territory."
        )

    _log_throttled_error(
        # Throttle on the state pair, not the order: the cause is a missing
        # Territory mapping for that state, and it repeats for every order from
        # that area until somebody maps it.
        key=f"territory_unresolved::{shipping_state.lower()}::{billing_state.lower()}",
        title="Woo: order territory unresolved from Woo state",
        message={
            "event": "woo_order_territory_unresolved",
            "woo_order_id": woo_id,
            "shipping_state": shipping_state,
            "billing_state": billing_state,
            "customer": customer,
            "effective_territory": effective or None,
            "detail": detail,
        },
    )
    return detail


def _apply_contact_snapshot_to_invoice_values(values: dict[str, Any], snapshot: dict[str, Any]) -> None:
    values["customer_name"] = snapshot.get("customer_name") or values.get("customer_name") or ""
    for fieldname in ORDER_CONTACT_SNAPSHOT_FIELDS:
        values[fieldname] = snapshot.get(fieldname) or ""


def _apply_contact_snapshot_to_invoice_doc(inv: Any, snapshot: dict[str, Any]) -> None:
    inv.customer_name = snapshot.get("customer_name") or getattr(inv, "customer_name", "")
    for fieldname in ORDER_CONTACT_SNAPSHOT_FIELDS:
        try:
            setattr(inv, fieldname, snapshot.get(fieldname) or "")
        except Exception:
            continue


def _build_order_map_snapshot_values(
    order: dict,
    snapshot: dict[str, Any],
    *,
    link_field: str | None = None,
    invoice_name: str | None = None,
    order_hash: str | None = None,
    needs_territory_recheck: int | None = None,
    territory_snapshot: dict[str, Any] | None = None,
    territory_error: str | None = None,
) -> dict[str, Any]:
    values = {
        "woo_order_number": order.get("number"),
        "status": order.get("status"),
        "currency": order.get("currency"),
        "total": order.get("total"),
        "payment_method": order.get("payment_method"),
        "synced_on": frappe.utils.now_datetime(),
    }
    if order_hash is not None:
        values["hash"] = order_hash
    if link_field and invoice_name:
        values[link_field] = invoice_name
    if needs_territory_recheck is not None:
        values["needs_territory_recheck"] = needs_territory_recheck
    # Only written when the caller has actually evaluated territory resolution.
    # An unconditional "" here would silently clear the last recorded diagnosis
    # from callers that never look at territory at all (e.g. the contact-snapshot
    # refresh, which diffs these values against the row).
    if territory_error is not None:
        values["last_territory_error"] = territory_error
    for fieldname in ORDER_CONTACT_SNAPSHOT_FIELDS:
        values[fieldname] = snapshot.get(fieldname) or ""
    territory_snapshot = territory_snapshot or {}
    for fieldname in ORDER_TERRITORY_SNAPSHOT_FIELDS:
        values[fieldname] = territory_snapshot.get(fieldname) or ""
    return values


def _collect_changed_values(current_values: dict[str, Any] | None, desired_values: dict[str, Any]) -> dict[str, Any]:
    changed: dict[str, Any] = {}
    current_values = current_values or {}
    for fieldname, desired_value in desired_values.items():
        current_value = current_values.get(fieldname)
        if str(current_value or "") != str(desired_value or ""):
            changed[fieldname] = desired_value
    return changed


#: Reasons a *skipped* pull still counts as a success. A reason missing from this
#: set makes `pull_single_order_phase1` report ``success=False``, which
#: `cancellation_reconcile` then counts as a failed order. Module-level so it can
#: be asserted on directly instead of through the function's source text.
SKIPPED_SUCCESS_REASONS = {
    "already_mapped",
    "unchanged",
    "pending_payment",
    "processing",
    "submitted_frozen",  # PROD-WOO-001: submitted SI is intentionally frozen
    # Our own push echoing back. Skipping it is the guard working, not a failed
    # pull; counting it as one put every outbound write into the failed-order
    # metrics.
    "outbound_echo_suppressed",
    # The amendment job re-checked the edit under the invoice lock and the
    # current invoice already holds exactly the lines Woo describes — nothing to
    # amend. A correct no-op, not a failed pull.
    "items_already_match",
    # Another worker holds this order right now. That is the lock doing its job,
    # not a failure — the other worker will finish it. Counting these as errors
    # made `cancellation_reconcile` report failures for orders that were being
    # processed correctly one connection over.
    "locked",
    "db_locked",
    # The Order Map row was retired as a duplicate of another Woo order for the
    # same invoice (order_map_status). Ignoring it is the point; counting it as
    # a failure would have reconcile and the outbox retry it forever.
    RETIRED_DUPLICATE_REASON,
    # The POS created this order for a live invoice; outbound adopts it (see
    # `_order_owner_invoice`). Counting it as a failure would retry an import
    # that must never happen.
    "owned_by_pos_invoice",
}

#: Skip reason: the order's ``erpnext_sales_invoice`` meta names a live invoice
#: that does not record the order yet (a create whose reply was lost).
OWNED_BY_POS_INVOICE_REASON = "owned_by_pos_invoice"


def _order_owner_invoice(order: dict) -> str | None:
    """The live Sales Invoice whose outbound push created this Woo order, if any.

    Every order outbound creates carries ``erpnext_sales_invoice`` in its meta.
    Returns that invoice only while it is live (draft or submitted); a cancelled
    owner gives None and leaves the order to the ordinary inbound rules.
    """
    for entry in order.get("meta_data") or []:
        if not isinstance(entry, dict) or str(entry.get("key") or "") != "erpnext_sales_invoice":
            continue
        name = str(entry.get("value") or "").strip()
        if not name:
            return None
        try:
            docstatus = frappe.db.get_value("Sales Invoice", name, "docstatus")
        except Exception:  # noqa: BLE001
            return None
        if docstatus is not None and int(docstatus) in (0, 1):
            return name
        return None
    return None


def _compute_order_hash(order: dict) -> str:
    import hashlib
    import json as _json

    line_items = order.get("line_items") or []
    line_fingerprints = [
        {
            "product_id": item.get("product_id"),
            "variation_id": item.get("variation_id"),
            "quantity": item.get("quantity"),
            "total": item.get("total"),
            "subtotal": item.get("subtotal"),
        }
        for item in sorted(
            line_items,
            key=lambda x: (x.get("product_id") or 0, x.get("variation_id") or 0),
        )
    ]
    shipping_lines = order.get("shipping_lines") or []
    shipping_total = sum(
        float(s.get("total") or 0) for s in shipping_lines if s.get("total")
    )
    payload = {
        "id": order.get("id"),
        "total": order.get("total"),
        "currency": order.get("currency"),
        "shipping_total": f"{shipping_total:.2f}",
        "lines": line_fingerprints,
    }
    b = _json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(b).hexdigest()


def _stable_line_value(value: Any, *, places: int = 6) -> Any:
    if value in (None, ""):
        return None
    try:
        return round(float(value), places)
    except Exception:
        return str(value).strip()


def _row_flag(row: Any, fieldname: str) -> int:
    try:
        return int(float(_row_value(row, fieldname, 0) or 0))
    except Exception:
        return 0


def _invoice_line_identity(row: Any, bundle_items: dict[str, str] | None = None) -> tuple[Any, ...]:
    """What a Woo edit can change on a line: which item, how many, which bundle.

    Deliberately carries NO price field (rate, price_list_rate,
    discount_percentage, discount_amount). WooCommerce never supplies prices to
    ERPNext — ``_build_invoice_items`` rebuilds every target line from the
    ERPNext price list (standalone) or BundleProcessor (bundles), and Woo
    coupons / coupon-less discounts land on the invoice HEADER, never in a line
    discount field. So a rate gap between the submitted invoice and the rebuilt
    target can only be an ERPNext-side pricing decision: a POS line discount, a
    ``custom_rate_override``, a 100%-discount Sample/Employee line, or a price
    list that moved since the sale. A Woo amendment must not "correct" any of
    those. Comparing rates here made every hash change on such an order — our
    own outbound echo, a status or meta change — read as "items changed" and
    rebuild the order at list price (Woo 17756, 2026-10-01).

    ``bundle_items`` maps a bundle link key to its parent row's ERPNext item
    (``_bundle_link_items``). With it, a bundle is named by WHICH bundle it is,
    not by the record that recorded it: the POS links a bundle's rows by its
    ``Jarz Bundle`` name (``jdu98tulvs``), the Woo BundleProcessor by its ``Woo
    Jarz Bundle`` name (``cdi9cu8jaf``) — same item, same jars, different key. Keyed
    on the record name, every POS bundle order mirrored to Woo looked edited on
    any hash change, and our own echo cancelled and re-issued it with identical
    lines (ACC-SINV-2026-18442-1, 18627-1, 18624-1).
    """
    bundle_code = str(_row_value(row, "bundle_code", "") or "").strip()
    parent_bundle = str(_row_value(row, "parent_bundle", "") or "").strip()
    if bundle_items is not None:
        bundle_code = bundle_items.get(bundle_code, bundle_code) if bundle_code else ""
        parent_bundle = bundle_items.get(parent_bundle, parent_bundle) if parent_bundle else ""
    return (
        str(_row_value(row, "item_code", "") or ""),
        _stable_line_value(_row_value(row, "qty", 0) or 0),
        _row_flag(row, "is_bundle_parent"),
        _row_flag(row, "is_bundle_child"),
        bundle_code,
        parent_bundle,
    )


def _bundle_link_items(rows: list[Any]) -> dict[str, str]:
    """Bundle link key -> the ERPNext item of the bundle's parent row, on one side.

    Parent rows carry the key in ``bundle_code`` (falling back to
    ``parent_bundle``); a key with no parent row on this side is left as-is.
    """
    mapping: dict[str, str] = {}
    for row in rows or []:
        if not _row_flag(row, "is_bundle_parent"):
            continue
        item_code = str(_row_value(row, "item_code", "") or "").strip()
        for fieldname in ("bundle_code", "parent_bundle"):
            key = str(_row_value(row, fieldname, "") or "").strip()
            if key and item_code:
                mapping.setdefault(key, item_code)
    return mapping


def _submitted_invoice_matches_target_lines(inv: Any, target_lines: list[dict]) -> bool:
    """True when the submitted invoice holds the same lines Woo now describes.

    Identity only (see ``_invoice_line_identity``): the same total qty per (item,
    bundle flags, bundle item of the row's bundle) — ``_aggregate_line_identity``.
    Prices are out on purpose, and so are the bundle record names and how a
    quantity happens to be split across rows.
    """
    invoice_lines = list(inv.get("items", []) or [])
    target_lines = list(target_lines or [])
    return _aggregate_line_identity(invoice_lines) == _aggregate_line_identity(target_lines)


def _aggregate_line_identity(rows: list[Any]) -> dict[tuple[Any, ...], float]:
    """Total qty per (item, bundle flags, bundle item) on one side.

    Summed rather than compared row by row: the same jars can be split over two
    rows on one side and merged into one on the other (Woo 17748: Lotus Medium as
    1 + 1 on the invoice, 2 on the rebuild) without anything having been edited.
    """
    bundle_items = _bundle_link_items(rows)
    totals: dict[tuple[Any, ...], float] = {}
    for row in rows:
        identity = _invoice_line_identity(row, bundle_items)
        key = identity[:1] + identity[2:]
        try:
            qty = float(identity[1] or 0)
        except (TypeError, ValueError):
            qty = 0.0
        totals[key] = round(totals.get(key, 0.0) + qty, 6)
    return {key: qty for key, qty in totals.items() if qty}


def _effective_line_amount(row: Any) -> tuple[float, float] | None:
    """(qty, amount) for one row, the amount at the row's own selling rate.

    ``rate`` is what the line actually sells at (after any line discount or
    override); a missing rate falls back to ``amount``. A row at 100% discount
    sells at 0 whatever its ``rate`` says: an unsaved BundleProcessor parent row
    carries ``rate = price_list_rate`` with ``discount_percentage = 100`` and only
    becomes 0 when ERPNext computes it on save. ``None`` for a row with no
    usable qty.
    """
    try:
        qty = float(_row_value(row, "qty", 0) or 0)
    except Exception:
        return None
    if qty <= 0:
        return None
    try:
        if float(_row_value(row, "discount_percentage", 0) or 0) >= 100:
            return qty, 0.0
    except Exception:
        pass
    rate = _row_value(row, "rate", None)
    if rate in (None, ""):
        amount = _row_value(row, "amount", None)
        if amount in (None, ""):
            return None
        try:
            return qty, float(amount)
        except Exception:
            return None
    try:
        return qty, float(rate) * qty
    except Exception:
        return None


def _standalone_unit_rates(rows: list[Any]) -> dict[str, float]:
    """Weighted unit selling rate per item_code over NON-bundle rows only."""
    totals: dict[str, list[float]] = {}
    for row in rows or []:
        if _row_flag(row, "is_bundle_parent") or _row_flag(row, "is_bundle_child"):
            continue
        item_code = str(_row_value(row, "item_code", "") or "").strip()
        if not item_code:
            continue
        qty_amount = _effective_line_amount(row)
        if not qty_amount:
            continue
        bucket = totals.setdefault(item_code, [0.0, 0.0])
        bucket[0] += qty_amount[0]
        bucket[1] += qty_amount[1]
    return {code: amount / qty for code, (qty, amount) in totals.items() if qty > 0}


def _to_cents(value: float) -> int:
    """Money as integer piastres/cents, half-up, so a 0.01 boundary is exact."""
    from decimal import ROUND_HALF_UP, Decimal

    return int((Decimal(str(value)) * 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def _bundle_row_link_key(row: Any) -> str:
    """Same precedence as outbound_sync._get_bundle_link_key: parent_bundle, then bundle_code."""
    for fieldname in ("parent_bundle", "bundle_code"):
        value = str(_row_value(row, fieldname, "") or "").strip()
        if value:
            return value
    return ""


def _row_carries_discount(row: Any) -> bool:
    try:
        if float(_row_value(row, "discount_percentage", 0) or 0) > 0:
            return True
        price_list_rate = float(_row_value(row, "price_list_rate", 0) or 0)
        rate = _row_value(row, "rate", None)
        return price_list_rate > 0 and rate not in (None, "") and float(rate) < price_list_rate - 0.005
    except Exception:
        return False


def _bundle_instance_totals(rows: list[Any]) -> dict[str, dict[str, Any]]:
    """Billed total of each bundle COPY on one side (parent + its children).

    Rows are walked in order. A parent row opens a new copy of its link key
    (``parent_bundle`` / ``bundle_code``); children join the most recent copy of
    their key — the same instance rule as ``outbound_sync._bundle_instance_key``
    (Woo 17748: the same bundle twice). Each copy is then labelled by its parent
    row's item_code (``<item>``, ``<item>#2``, ...), falling back to the link key
    when the side has no parent row, so an invoice and a rebuild that name the
    bundle link differently still pair up by the bundle's ERPNext item.
    """
    occurrence_by_key: dict[str, int] = {}
    current_instance: dict[str, str] = {}
    instances: dict[str, dict[str, Any]] = {}
    for row in rows or []:
        is_parent = _row_flag(row, "is_bundle_parent")
        is_child = _row_flag(row, "is_bundle_child")
        if not (is_parent or is_child):
            continue
        key = _bundle_row_link_key(row)
        if not key:
            continue
        if is_parent:
            occurrence = occurrence_by_key.get(key, 0)
            occurrence_by_key[key] = occurrence + 1
            instance = key if occurrence == 0 else f"{key}#{occurrence + 1}"
            current_instance[key] = instance
        else:
            instance = current_instance.get(key, key)
        data = instances.setdefault(instance, {
            "link_key": key,
            "parent_item": "",
            "amount": 0.0,
            "children": 0,
            "child_units": 0.0,
            "discounted_children": 0,
            "child_list_rates": {},
        })
        if is_parent and not data["parent_item"]:
            data["parent_item"] = str(_row_value(row, "item_code", "") or "").strip()
        qty_amount = _effective_line_amount(row)
        if qty_amount:
            data["amount"] += qty_amount[1]
        if is_child and not is_parent:
            data["children"] += 1
            data["child_units"] += qty_amount[0] if qty_amount else 0.0
            if _row_carries_discount(row):
                data["discounted_children"] += 1
            child_code = str(_row_value(row, "item_code", "") or "").strip()
            child_plr = _row_value(row, "price_list_rate", None)
            if child_code and child_plr not in (None, ""):
                try:
                    data["child_list_rates"].setdefault(child_code, float(child_plr))
                except (TypeError, ValueError):
                    pass

    labelled: dict[str, dict[str, Any]] = {}
    seen: dict[str, int] = {}
    for data in instances.values():
        base = data["parent_item"] or data["link_key"]
        occurrence = seen.get(base, 0)
        seen[base] = occurrence + 1
        labelled[base if occurrence == 0 else f"{base}#{occurrence + 1}"] = data
    return labelled


def _bundle_totals_that_would_change(inv_rows: list[Any], target_rows: list[Any]) -> list[dict]:
    """Bundle copies whose billed total the rebuild would change.

    A bundle's total is its configured price, NOT a function of its mix:
    BundleProcessor spreads ``bundle_price`` over whichever children were picked
    with one uniform discount, and puts the rounding residual on the last child.
    So a pure mix edit leaves the total where it was, while a POS-side bundle
    discount or override shows up as an invoice total below the rebuild's.

    Two cases where the total DOES follow the mix, so no comparison is made:

    * the children carry no discount on either side. BundleProcessor then bills
      the children at full price because the bundle price exceeds the picked
      children's list sum (``calculate_child_discount_percentage``), and the
      total is that sum — it moves with every mix change. That only holds while
      both sides price the children on the SAME basis: jarz_pos prices a POS
      bundle's children from the order's list (B2B Selling 77), the Woo
      BundleProcessor from ``Item.standard_rate`` (retail 120). So when a child
      present in both copies carries a different list rate, the rebuild would
      re-bill the bundle on another basis and the copy IS reported;
    * rounding: each child rate is rounded to the rate precision, so the total
      can drift by up to half a piastre per child unit. Tolerance is therefore
      1 piastre plus half a piastre per child unit (larger side), rounded up.
    """
    import math

    invoice_bundles = _bundle_instance_totals(inv_rows)
    target_bundles = _bundle_instance_totals(target_rows)
    differences: list[dict] = []
    for label in sorted(set(invoice_bundles) & set(target_bundles)):
        inv_data = invoice_bundles[label]
        tgt_data = target_bundles[label]
        if not inv_data["discounted_children"] or not tgt_data["discounted_children"]:
            common_children = set(inv_data["child_list_rates"]) & set(tgt_data["child_list_rates"])
            basis_changed = any(
                abs(_to_cents(inv_data["child_list_rates"][code]) - _to_cents(tgt_data["child_list_rates"][code])) > 1
                for code in common_children
            )
            if basis_changed and abs(_to_cents(inv_data["amount"]) - _to_cents(tgt_data["amount"])) > 1:
                differences.append({
                    "item_code": label,
                    "kind": "bundle",
                    "invoice_rate": round(inv_data["amount"], 2),
                    "rebuild_rate": round(tgt_data["amount"], 2),
                })
            continue
        tolerance = 1 + math.ceil(0.5 * max(inv_data["child_units"], tgt_data["child_units"]))
        if abs(_to_cents(inv_data["amount"]) - _to_cents(tgt_data["amount"])) > tolerance:
            differences.append({
                "item_code": label,
                "kind": "bundle",
                "invoice_rate": round(inv_data["amount"], 2),
                "rebuild_rate": round(tgt_data["amount"], 2),
            })
    return differences


def _amendment_would_reprice_unchanged_lines(inv: Any, target_lines: list[dict]) -> list[dict]:
    """Lines a Woo amendment rebuild would silently re-price.

    A genuine Woo item edit rebuilds the WHOLE order from the ERPNext price list
    and BundleProcessor, so anything the POS priced by hand would come back at
    list price. Two checks, both over what is present on BOTH sides:

    * standalone lines (neither bundle flag): one entry per item_code whose
      weighted unit selling rate differs by MORE than 0.01 (compared in integer
      piastres, so exactly 0.01 does not count) — line discount, rate override,
      100%-discount Sample/Employee line:
      ``{"item_code", "invoice_rate", "rebuild_rate"}``;
    * bundle copies: one entry per copy whose billed total (parent + children)
      would change — ``{"item_code": <bundle item>, "kind": "bundle",
      "invoice_rate": <invoice total>, "rebuild_rate": <rebuild total>}``. See
      ``_bundle_totals_that_would_change``: a pure mix edit keeps the total, so
      it still auto-amends.

    Empty list = safe to auto-amend.
    """
    invoice_rows = list(inv.get("items", []) or [])
    target_rows = list(target_lines or [])
    invoice_rates = _standalone_unit_rates(invoice_rows)
    target_rates = _standalone_unit_rates(target_rows)
    differences: list[dict] = []
    for item_code in sorted(set(invoice_rates) & set(target_rates)):
        invoice_rate = round(invoice_rates[item_code], 4)
        rebuild_rate = round(target_rates[item_code], 4)
        if abs(_to_cents(invoice_rate) - _to_cents(rebuild_rate)) > 1:
            differences.append({
                "item_code": item_code,
                "invoice_rate": invoice_rate,
                "rebuild_rate": rebuild_rate,
            })
    differences.extend(_bundle_totals_that_would_change(invoice_rows, target_rows))
    return differences


def _header_discount_rebuild_would_lose(inv: Any, order: dict | None) -> list[dict]:
    """The POS header discount a Woo amendment rebuild could not reproduce.

    Only for orders the POS created (``_jarz_order_origin`` / ``rest-api``): on a
    website order every header discount came FROM Woo, and the rebuild reads it
    back the same way. A POS header discount reaches the store as a negative fee
    line (``outbound_sync._build_discount_fee_lines``) and the coupon-less rebuild
    restores it from there (``_apply_noncoupon_woo_discount``) — so the common case
    is safe, and this reports only where that round trip breaks:

    * a percentage discount (``additional_discount_percentage``): the rebuild only
      knows the old amount, which is wrong for an edited basket;
    * coupons on the order but no promo codes on the invoice: the rebuild hands the
      discount to jarz_pos's promo engine, which knows nothing of a manual one;
    * otherwise, the Woo non-coupon discount (fee line + ``discount_total``) does
      not equal the invoice's ``discount_amount`` — the push never landed, or
      the two drifted.

    Returns at most one ``{"item_code": "Header discount", "kind":
    "header_discount", "invoice_rate", "rebuild_rate"}`` entry; ``rebuild_rate`` is
    ``None`` where the rebuild's amount cannot be known.
    """
    if not isinstance(order, dict):
        return []
    try:
        from jarz_woocommerce_integration.services.outbound_sync import (
            _invoice_promo_codes,
            _order_is_jarz_originated,
        )

        if not _order_is_jarz_originated(order):
            return []
    except Exception:
        frappe.logger("jarz_woocommerce.order_sync").warning(
            {"event": "woo_header_discount_check_skipped", "woo_order_id": order.get("id")}
        )
        return []

    def _money(fieldname: str) -> float:
        try:
            return float(_row_value(inv, fieldname, 0) or 0)
        except (TypeError, ValueError):
            return 0.0

    invoice_discount = _money("discount_amount")
    if _to_cents(invoice_discount) <= 0:
        return []

    entry = {
        "item_code": "Header discount",
        "kind": "header_discount",
        "invoice_rate": round(invoice_discount, 2),
        "rebuild_rate": None,
    }
    if _money("additional_discount_percentage") > 0:
        return [entry]

    # Promo codes: the rebuild hands Woo's coupon_lines to jarz_pos's promo engine,
    # which re-evaluates them (percentage, caps, minimum basket) for the edited
    # basket. That only reproduces the invoice's discount when the codes are the
    # same. Outbound never pushes coupons (an ERPNext promo is a fee line), so a POS
    # promo order arrives with NO coupon_lines: the rebuild would keep the old fixed
    # fee and drop the code — a percentage promo frozen at the old basket, and the
    # redemption gone from usage limits and promo reporting. Both cases -> review.
    def _codes(values) -> set[str]:
        return {str(code).strip().upper() for code in values if str(code or "").strip()}

    woo_codes = _codes(c.get("code") for c in (order.get("coupon_lines") or []) if isinstance(c, dict))
    invoice_codes = _codes(_invoice_promo_codes(inv))
    if woo_codes or invoice_codes:
        return [] if woo_codes == invoice_codes else [entry]

    rebuild_discount = _woo_noncoupon_discount_total(order)
    if abs(_to_cents(invoice_discount) - _to_cents(rebuild_discount)) > 1:
        entry["rebuild_rate"] = round(rebuild_discount, 2)
        return [entry]
    return []


def _describe_repriced_lines(differences: list[dict], limit: int = 10) -> str:
    def _one(d: dict) -> str:
        if d.get("kind") == "header_discount":
            rebuilt = "unknown" if d.get("rebuild_rate") is None else f"{d['rebuild_rate']:.2f}"
            return f"header discount: invoice {d['invoice_rate']:.2f} -> rebuild {rebuilt}"
        if d.get("kind") == "bundle":
            return f"{d['item_code']} (bundle total): invoice {d['invoice_rate']:.2f} -> rebuild {d['rebuild_rate']:.2f}"
        return f"{d['item_code']}: invoice rate {d['invoice_rate']:.2f} -> rebuild rate {d['rebuild_rate']:.2f}"

    parts = [_one(d) for d in differences[:limit]]
    if len(differences) > limit:
        parts.append(f"... and {len(differences) - limit} more")
    return ", ".join(parts)


def _rebuild_target_lines_for_invoice(order: dict, invoice: Any, *, woo_id: Any = None) -> list[dict]:
    """The lines a Woo amendment would bill for ``order``, priced as the gate prices them.

    Used by ``order_amendment.run_woo_amendment_job`` to re-check, under the
    invoice lock, that the edit the gate saw is still real against the CURRENT
    source. Pricing follows ``_process_order_phase1``: the submitted invoice's own
    ``selling_price_list`` wins (``_resolve_invoice_bound_price_list``); the
    fallback when that list is unusable is the source's POS Profile list, then
    the company default (the gate's fallback is the territory's POS Profile,
    which for a POS order is the same profile).

    Raises instead of returning a partial list (unmapped items, no lines), so the
    caller can refuse to amend rather than compare against half an order.
    """
    resolved_price_list = None
    try:
        pos_profile = _row_value(invoice, "pos_profile", None)
        if pos_profile:
            resolved_price_list = frappe.db.get_value("POS Profile", pos_profile, "selling_price_list")
        if not resolved_price_list:
            company = _row_value(invoice, "company", None)
            if company:
                resolved_price_list = frappe.db.get_value("Company", company, "default_selling_price_list")
    except Exception:
        resolved_price_list = None

    price_list = _resolve_invoice_bound_price_list(
        resolved_price_list,
        woo_id=woo_id,
        linked_invoice_name=getattr(invoice, "name", None) or _row_value(invoice, "name", None),
    )
    lines, missing, _bundle_context = _build_invoice_items(order, price_list=price_list)
    if missing:
        raise ValueError(f"unmapped_items: {missing}")
    if not lines:
        raise ValueError("no_lines")
    return lines


def _get_line_meta_value(meta_data_list: list[dict] | None, target_key: str) -> Any | None:
    for md in (meta_data_list or []):
        key = (md.get("key") or md.get("display_key") or "").strip()
        if key == target_key:
            value = md.get("value")
            return value if value not in (None, "") else md.get("display_value")
    return None


def _split_woosb_ids(raw_value: Any) -> list[str]:
    if raw_value in (None, ""):
        return []

    entries: list[str] = []
    current: list[str] = []
    brace_depth = 0

    for ch in str(raw_value):
        if ch == "," and brace_depth == 0:
            entry = "".join(current).strip()
            if entry:
                entries.append(entry)
            current = []
            continue
        if ch == "{":
            brace_depth += 1
        elif ch == "}" and brace_depth > 0:
            brace_depth -= 1
        current.append(ch)

    entry = "".join(current).strip()
    if entry:
        entries.append(entry)
    return entries


def _resolve_bundle_selection_item_code(
    selection_identifier: Any,
    cache: "MigrationCache | None" = None,
) -> str | None:
    identifier = str(selection_identifier or "").strip()
    if not identifier:
        return None

    if cache:
        return cache.resolve_item("", identifier, variation_id=identifier)

    item_code = frappe.db.get_value("Item", {"woo_variation_id": identifier}, "name")
    if item_code:
        return item_code
    return frappe.db.get_value("Item", {"woo_product_id": identifier}, "name")


def _append_bundle_selection(
    selected_items: dict[str, list[dict]],
    item_group: str,
    item_code: str,
    quantity: int,
) -> None:
    group_list = selected_items.setdefault(item_group, [])
    for entry in group_list:
        if entry["item_code"] == item_code:
            entry["selected_qty"] += quantity
            return
    group_list.append({"item_code": item_code, "selected_qty": quantity})


def _build_bundle_selections_from_parent_meta(
    parent_line: dict,
    parent_qty: int,
    cache: "MigrationCache | None" = None,
) -> dict:
    raw_selection_value = _get_line_meta_value(parent_line.get("meta_data"), "_woosb_ids")
    if not raw_selection_value:
        return {}

    selected_items: dict[str, list[dict]] = {}
    parent_line_id = parent_line.get("id") or "unknown"

    for entry in _split_woosb_ids(raw_selection_value):
        parts = entry.split("/", 3)
        if len(parts) < 3:
            frappe.logger().warning(
                f"Bundle selection: invalid _woosb_ids entry '{entry}' on parent line {parent_line_id}"
            )
            return {}

        child_identifier = str(parts[0] or "").strip()
        try:
            child_qty = int(float(parts[2] or 0))
        except Exception:
            frappe.logger().warning(
                f"Bundle selection: invalid quantity in _woosb_ids entry '{entry}' on parent line {parent_line_id}"
            )
            return {}

        if not child_identifier or child_qty <= 0:
            frappe.logger().warning(
                f"Bundle selection: empty child identifier or quantity in _woosb_ids entry '{entry}' on parent line {parent_line_id}"
            )
            return {}

        per_bundle_qty = child_qty // max(1, parent_qty)
        if per_bundle_qty <= 0:
            per_bundle_qty = child_qty

        wc_item_code = _resolve_bundle_selection_item_code(child_identifier, cache=cache)
        if not wc_item_code:
            frappe.logger().warning(
                f"Bundle selection: cannot map _woosb_ids child={child_identifier} on parent line {parent_line_id}"
            )
            return {}

        wc_item_group = (
            cache.item_groups.get(wc_item_code) if cache else None
        ) or frappe.db.get_value("Item", wc_item_code, "item_group")
        if not wc_item_group:
            frappe.logger().warning(
                f"Bundle selection: item {wc_item_code} has no item_group on parent line {parent_line_id}"
            )
            return {}

        _append_bundle_selection(selected_items, wc_item_group, wc_item_code, per_bundle_qty)

    if selected_items:
        frappe.logger().info(
            f"Bundle selections built from parent _woosb_ids: "
            f"{{{', '.join(f'{g}: {len(v)} item(s)' for g, v in selected_items.items())}}}"
        )
    return selected_items


def _build_bundle_selections_from_children(
    line_items: list[dict],
    parent_product_id: int | str,
    parent_qty: int,
    cache: "MigrationCache | None" = None,
) -> dict:
    """Build *selected_items* by scanning the WooSB child line items.

    Children are the rows whose ``meta_data`` carries
    ``_woosb_parent_id == parent_product_id``. Returns ``{}`` when there are no
    such rows, when any one of them cannot be mapped to an ERPNext Item, or when
    a mapped Item has no ``item_group`` — a partial reconstruction is worse than
    none, because the caller can still fall back to something truthful.
    """
    parent_pid_str = str(parent_product_id)

    # Collect Woo child lines belonging to this bundle parent
    woo_children: list[dict] = []
    for _li in line_items:
        for md in (_li.get("meta_data") or []):
            key = (md.get("key") or md.get("display_key") or "").strip()
            if key == "_woosb_parent_id":
                val = str(md.get("value") or md.get("display_value") or "").strip()
                if val == parent_pid_str:
                    woo_children.append(_li)
                break  # only one _woosb_parent_id per line item

    if not woo_children:
        return {}

    selected_items: dict[str, list[dict]] = {}

    for wc in woo_children:
        wc_sku = (wc.get("sku") or "").strip()
        wc_product_id = wc.get("product_id")
        wc_variation_id = wc.get("variation_id")
        wc_qty = int(float(wc.get("quantity") or 0))
        if wc_qty <= 0:
            continue

        # Resolve to ERPNext Item code
        wc_item_code = None
        if cache:
            wc_item_code = cache.resolve_item(wc_sku, wc_product_id, variation_id=wc_variation_id)
        else:
            # Variation lookup first
            if wc_variation_id and int(wc_variation_id) > 0:
                wc_item_code = frappe.db.get_value(
                    "Item", {"woo_variation_id": str(wc_variation_id)}, "name"
                )
            if not wc_item_code and wc_sku and frappe.db.exists("Item", wc_sku):
                wc_item_code = wc_sku
            if not wc_item_code and wc_product_id:
                wc_item_code = frappe.db.get_value(
                    "Item", {"woo_product_id": str(wc_product_id)}, "name"
                )

        if not wc_item_code:
            frappe.logger().warning(
                f"Bundle selection: cannot map child sku={wc_sku}, "
                f"product_id={wc_product_id} to ERPNext – falling back to defaults"
            )
            return {}  # partial mapping is unreliable → fall back

        # Per-bundle quantity (WOOSB sends total = per_bundle × parent_qty)
        per_bundle_qty = wc_qty // max(1, parent_qty)
        if per_bundle_qty <= 0:
            per_bundle_qty = wc_qty  # assume already per-bundle

        # Determine item group so BundleProcessor can match to the right bundle row
        wc_item_group = (cache.item_groups.get(wc_item_code) if cache else None) or frappe.db.get_value("Item", wc_item_code, "item_group")
        if not wc_item_group:
            frappe.logger().warning(
                f"Bundle selection: item {wc_item_code} has no item_group – falling back"
            )
            return {}

        # Aggregate into selected_items (same item may appear from multiple child lines)
        _append_bundle_selection(selected_items, wc_item_group, wc_item_code, per_bundle_qty)

    if selected_items:
        frappe.logger().info(
            f"Bundle selections built from WooCommerce children: "
            f"{{{', '.join(f'{g}: {len(v)} item(s)' for g, v in selected_items.items())}}}"
        )
    return selected_items


def _count_bundle_parent_instances(
    line_items: list[dict],
    parent_product_id: int | str,
) -> int:
    """How many lines on this order are bundle-parent instances of one product.

    Two of them means the same bundle is in the order twice, with contents
    chosen separately each time — and since every WooSB child carries only
    ``_woosb_parent_id = <product_id>``, identical for both, the children cannot
    be split between them.

    Counts by ``product_id`` alone, deliberately **not** "lines that carry a
    ``_woosb_ids``". A parent can legitimately arrive without one: outbound omits
    the key whenever `_build_woosb_ids_value` renders empty (a child with no
    product id, or qty <= 0). Requiring the string would then count 1 where there
    are 2, skip the ambiguity branch, and let the child scan attribute *both*
    instances' children to *each* parent — an invoice with the bundle's contents
    doubled. Lines that are themselves children are excluded; only a parent can
    share the parent's ``product_id`` without being one.
    """
    parent_pid_str = str(parent_product_id)
    count = 0
    for li in line_items or []:
        if str(li.get("product_id")) != parent_pid_str:
            continue
        if _get_line_meta_value(li.get("meta_data"), "_woosb_parent_id"):
            continue
        count += 1
    return count


def _build_bundle_selections(
    line_items: list[dict],
    parent_product_id: int | str,
    parent_qty: int,
    cache: "MigrationCache | None" = None,
    parent_line: dict | None = None,
) -> dict:
    """Build *selected_items* for BundleProcessor from a Woo order's bundle lines.

    Precedence rule: **the child line items win over a ``_woosb_ids`` that
    disagrees with them.**

    Why. WooSB rewrites the child lines on every edit of the order, so they are
    what the store actually bills, picks and ships. ``_woosb_ids`` is a *selection
    string* rendered on the parent — and our own outbound sync deliberately
    freezes the store's copy of it (``_preserve_native_bundle_selection``) rather
    than overwrite a value the plugin wrote. That freeze made the two sources
    drift: on Woo order 17278 (2026-09-09) a POS operator amended the jar mix of a
    "Jarz Royal Feast", the push rewrote the children to 4/3/3 but left the parent
    string saying 4/4/1/1, and the ``order.updated`` echo of our own push was read
    back as a customer edit — reverting the operator's amendment and shipping the
    wrong jars. When the two disagree, believe the children.

    ``_woosb_ids`` still wins in the one case where it is the *only attributable*
    source: two or more instances of the same bundle product on one order. Every
    WooSB child carries ``_woosb_parent_id = <product_id>``, which is identical
    for both parent lines, so the children cannot be split between them — whereas
    ``_woosb_ids`` is per-parent-line. It is also the fallback whenever the child
    scan yields nothing (no children on the payload, or a child we cannot map).

    Returns
    -------
    dict
        ``{item_group_name: [{"item_code": ..., "selected_qty": ...}, ...]}``
        Empty dict when nothing could be reconstructed from either source (the
        caller then falls back to default bundle expansion, or refuses the line
        when the order clearly declared an explicit selection).
    """
    parent_woosb_ids = (
        _get_line_meta_value(parent_line.get("meta_data"), "_woosb_ids") if parent_line else None
    )
    def _from_parent_meta() -> dict:
        # Built on demand, not up front: without a MigrationCache it costs up to
        # two DB reads per selection entry, and it warns about a malformed
        # string. Doing that eagerly meant paying for — and complaining about —
        # a result the winning path throws away.
        if not parent_line:
            return {}
        return _build_bundle_selections_from_parent_meta(parent_line, parent_qty, cache=cache)

    # Ambiguous by construction: two instances of one bundle share a product_id,
    # and so do their children's `_woosb_parent_id`, so the child scan would give
    # each parent the union of both selections. Only the per-line string can
    # attribute them. Gated on the COUNT alone — if this particular parent has no
    # string we return {} and let the caller expand the bundle's defaults, which
    # is wrong but bounded, where the child scan would silently double the order.
    if _count_bundle_parent_instances(line_items, parent_product_id) > 1:
        return _from_parent_meta()

    child_selections = _build_bundle_selections_from_children(
        line_items, parent_product_id, parent_qty, cache=cache
    )
    if child_selections:
        if parent_woosb_ids and child_selections != _from_parent_meta():
            # Not an error: this is the drift the rule above exists for. Logged
            # at WARNING because it is the only fingerprint of a stale selection
            # string on the store — and `frappe.logger().info()` is silent on
            # staging and production, so an info line would never be seen in the
            # one place it matters.
            frappe.logger().warning(
                "Bundle selection: child line items disagree with parent _woosb_ids on "
                f"product {parent_product_id}; using the children (they are what the "
                "store bills and ships). The store's own bundle display stays stale "
                "until an outbound push refreshes it."
            )
        return child_selections

    # No usable children (none present, or one of them was unmappable). The
    # selection string is then the best evidence we have — better than silently
    # expanding the bundle's defaults, which would invent a mix nobody chose.
    return _from_parent_meta()


def _build_invoice_items(order: dict, price_list: str | None = None, cache: "MigrationCache | None" = None, is_historical: bool = False) -> Tuple[list[dict], list[dict], dict[str, Any]]:
    """Build Sales Invoice Item rows from Woo order line_items.

        Pricing policy:
        - Always use ERPNext Price List rates for standalone items.
        - WooCommerce prices/totals/discounts are NEVER used for item rates.
    - Prefer Woo Jarz Bundle expansion for bundles (uses internal pricing from Woo Jarz Bundle),
            even when Woo sends woosb parent/child lines; expand once from the parent and skip
            the related children to avoid duplication.

    Returns: (items, missing_items_info, bundle_context)
    missing contains entries for lines we could not map (no item code/sku).
    """
    items: list[dict] = []
    missing: list[dict] = []
    bundle_codes: set[str] = set()
    free_shipping_bundle_codes: set[str] = set()

    line_items = order.get("line_items") or []

    # 0) Pre-scan for woosb children and collect their parent IDs
    def _get_parent_id_from_meta(md_list: list[dict] | None) -> str | None:
        value = _get_line_meta_value(md_list, "_woosb_parent_id")
        if value in (None, ""):
            return None
        return str(value).strip()

    child_parent_ids: set[str] = set()
    for _li in line_items:
        _pid = _get_parent_id_from_meta(_li.get("meta_data"))
        if _pid:
            child_parent_ids.add(str(_pid))
    has_woosb_children = len(child_parent_ids) > 0
    handled_parents: set[str] = set()

    for li in line_items:
        sku = (li.get("sku") or "").strip()
        product_id = li.get("product_id")
        variation_id = li.get("variation_id")
        qty = float(li.get("quantity") or 0) or 0
        if qty <= 0:
            continue

        # 1) Prefer Woo Jarz Bundle expansion for bundle parents (even if woosb children exist)
        bundle_code = None
        if product_id:
            if cache:
                bundle_code = cache.get_bundle_code(product_id)
            else:
                try:
                    bundle_code = frappe.db.get_value("Woo Jarz Bundle", {"woo_bundle_id": str(product_id)}, "name")
                except Exception:
                    bundle_code = None
        if bundle_code and (str(product_id) in child_parent_ids or not has_woosb_children):
            try:
                # Import locally to avoid hard dependency at module import time
                from jarz_woocommerce_integration.services.bundle_processing import BundleProcessor  # type: ignore

                # --- Build selected_items from WooCommerce child line items ---
                has_explicit_bundle_selections = bool(
                    _get_line_meta_value(li.get("meta_data"), "_woosb_ids")
                ) or str(product_id) in child_parent_ids
                selected_items = _build_bundle_selections(
                    line_items,
                    product_id,
                    int(qty),
                    cache=cache,
                    parent_line=li,
                )

                if has_explicit_bundle_selections and not selected_items:
                    raise ValueError(
                        f"Bundle {bundle_code}: explicit Woo selections could not be reconstructed"
                    )

                bp = BundleProcessor(
                    bundle_code,
                    int(qty),
                    selected_items=selected_items or None,
                )
                bp.load_bundle()
                bundle_lines = bp.get_invoice_items()

                # Log what BundleProcessor returned
                frappe.logger().info(f"===== BUNDLE EXPANSION DEBUG =====")
                frappe.logger().info(f"Bundle Code: {bundle_code}, Product ID: {product_id}, Qty: {qty}")
                frappe.logger().info(f"Selected items passed: {bool(selected_items)}")
                frappe.logger().info(f"BundleProcessor returned {len(bundle_lines)} items:")
                for idx, bl in enumerate(bundle_lines):
                    item_code = bl.get("item_code", "UNKNOWN")
                    item_qty = bl.get("qty", 0)
                    item_rate = bl.get("rate", 0)
                    is_parent = bl.get("is_bundle_parent", False)
                    is_child = bl.get("is_bundle_child", False)
                    frappe.logger().info(f"  [{idx}] {item_code} x{item_qty} @ {item_rate} (parent={is_parent}, child={is_child})")
                frappe.logger().info(f"====================================")

                frappe.logger().info(f"Bundle {bundle_code} expanded into {len(bundle_lines)} line items for qty {qty}")
                bundle_codes.add(bundle_code)
                if _bundle_has_free_shipping(bundle_code, cache=cache):
                    free_shipping_bundle_codes.add(bundle_code)
                
                # CRITICAL: Use BundleProcessor items AS-IS with price_list_rate and discount_percentage
                # BundleProcessor follows the integration's bundle logic:
                # - Parent: 100% discount (rate becomes 0)
                # - Children: uniform discount_percentage so their total equals bundle_price
                # ERPNext will calculate the final rate from price_list_rate and discount_percentage
                
                allowed = {"item_code", "item_name", "description", "qty", "rate", "price_list_rate", 
                          "discount_percentage", "discount_amount", "is_bundle_child", "is_bundle_parent",
                          "bundle_code", "parent_bundle"}
                
                for bl in bundle_lines:
                    # Keep all fields that BundleProcessor returned - they are already correct
                    filtered = {k: v for k, v in bl.items() if k in allowed}
                    items.append(filtered)
                handled_parents.add(str(product_id))
                continue  # done with this Woo line
            except Exception as exc:
                # If bundle expansion fails, report as missing to skip safely —
                # but keep WHY. Woo order 24129 (2026-12-18) was refused four
                # times with nothing but "bundle_error": the real message
                # ("expected 8 selection(s) from 'Large', received 6") and the
                # cause (an out-of-stock flavour the customer picked that WooSB
                # left off the order) were both thrown away.
                entry = {"name": li.get("name"), "sku": sku, "product_id": product_id, "reason": "bundle_error"}
                error_text = _exception_text(exc)
                if error_text:
                    entry["error"] = error_text
                gap = _bundle_selection_gap(line_items, product_id, li, int(qty), cache=cache)
                if gap:
                    entry["missing_from_order"] = gap
                missing.append(entry)
                continue

        # 1b) Unregistered WOOSB parent — flag as missing rather than creating flat items
        if not bundle_code and product_id and str(product_id) in child_parent_ids:
            frappe.logger().error(
                f"Unregistered WOOSB bundle parent: product_id={product_id}, "
                f"name={li.get('name')}. Register it in the Woo Jarz Bundle table."
            )
            missing.append({"name": li.get("name"), "sku": sku, "product_id": product_id, "reason": "unregistered_bundle"})
            handled_parents.add(str(product_id))
            continue

        # 2) If this is a woosb child for a parent we've already handled via Woo Jarz Bundle, skip it
        parent_id_in_meta = _get_parent_id_from_meta(li.get("meta_data"))
        if parent_id_in_meta and str(parent_id_in_meta) in handled_parents:
            continue

        # 3) Fall back to direct Item by variation_id, SKU, or woo_product_id
        item_code = None
        if cache:
            item_code = cache.resolve_item(sku, product_id, variation_id=variation_id)
        else:
            # Variation lookup first
            if variation_id and int(variation_id) > 0:
                item_code = frappe.db.get_value("Item", {"woo_variation_id": str(variation_id)}, "name")
            if not item_code and sku and frappe.db.exists("Item", sku):
                item_code = sku
            if not item_code and product_id:
                item_code = frappe.db.get_value("Item", {"woo_product_id": str(product_id)}, "name")

        # 3b) Name-based fallback when product_id is absent/zero (legacy orders where product_id
        #     was not stored in WooCommerce). Also applies in historical migration mode.
        if not item_code and (is_historical or not product_id or int(product_id or 0) == 0):
            woo_item_name = (li.get("name") or "").strip()
            if woo_item_name:
                if cache:
                    item_code = cache.resolve_item_by_name(woo_item_name)
                else:
                    item_code = frappe.db.get_value(
                        "Item", {"item_name": woo_item_name}, "name"
                    )
                if item_code:
                    frappe.logger().info(
                        f"Resolved product_id=0 item by name: '{woo_item_name}' → {item_code}"
                    )

        if not item_code:
            # If this is a woosb parent and has no mapped Item, don't fail the whole order.
            # We'll still apply parent's discount to children; parent line is skipped silently.
            if product_id is not None and str(product_id) in child_parent_ids:
                continue
            missing.append({"name": li.get("name"), "sku": sku, "product_id": product_id})
            continue

        # Pricing: always use ERPNext Price List rate.
        # Bundle items are already handled by BundleProcessor above (with their own
        # discount_percentage logic).  Standalone items always get ERPNext prices.
        erp_price = None
        if cache:
            erp_price = cache.get_price(item_code, price_list)
        else:
            try:
                if price_list:
                    # Generic selling rows only. Once an invoiced order is priced
                    # from its own list (B2B Selling, see
                    # `_resolve_invoice_bound_price_list`), a customer-scoped
                    # negotiated row on that list must not be picked up for some
                    # other shop's order — get_value returns whichever row is first.
                    erp_price = frappe.db.get_value(
                        "Item Price",
                        {
                            "item_code": item_code,
                            "price_list": price_list,
                            "selling": 1,
                            "customer": ["is", "not set"],
                        },
                        "price_list_rate",
                    )
            except Exception:
                erp_price = None

        rate_value = float(erp_price or 0) if erp_price is not None else 0

        if rate_value == 0:
            frappe.logger().warning(f"Item {item_code} has zero rate (price_list={price_list}, sku={sku})")
        row = {
            "item_code": item_code,
            "qty": qty,
            "rate": rate_value,
        }
        if erp_price is not None:
            row["price_list_rate"] = float(erp_price)
        items.append(row)
    return (
        items,
        missing,
        {
            "bundle_codes": sorted(bundle_codes),
            "free_shipping_bundle_codes": sorted(free_shipping_bundle_codes),
            "has_free_shipping_bundle": bool(free_shipping_bundle_codes),
        },
    )


def _woo_line_amounts(order: dict) -> tuple[float, float]:
    """Merchandise totals exactly as WooCommerce charged them.

    Returns ``(gross, net)``:

    * ``gross`` sums ``line_items[].subtotal`` — the price before any
      coupon/dynamic-pricing discount;
    * ``net`` sums ``line_items[].total`` — what the customer actually paid for
      the lines.

    They differ on discounted lines (a real order shows a bundle child at
    subtotal 960.00 / total 720.00). ``subtotal`` is the one to compare against
    the ERPNext lines, because ERPNext lines are always built at full price-list
    rate and any Woo discount is carried separately as a HEADER discount.
    """
    gross = 0.0
    net = 0.0
    for line in order.get("line_items") or []:
        if not isinstance(line, dict):
            continue
        line_net = _safe_float(line.get("total"), 0.0)
        raw_subtotal = line.get("subtotal")
        line_gross = _safe_float(raw_subtotal, line_net) if raw_subtotal not in (None, "") else line_net
        gross += line_gross
        net += line_net
    return round(gross, 2), round(net, 2)


def _erpnext_line_amount_total(lines: list[dict]) -> float:
    """What the built invoice rows will bill, before header discount and shipping.

    Same arithmetic as :func:`_get_invoice_merchandise_subtotal` (which the
    delivery-promotion engine already trusts): ERPNext derives the final rate
    from ``price_list_rate`` and ``discount_percentage``, so a bundle nets out to
    its bundle price — zero-rated parent plus discounted children.
    """
    total = 0.0
    for row in lines or []:
        qty = _safe_float(_row_value(row, "qty", 0), 0.0)
        price_list_rate = _row_value(row, "price_list_rate", None)
        if price_list_rate in (None, ""):
            price_list_rate = _row_value(row, "rate", 0)
        rate = _safe_float(price_list_rate, 0.0)
        discount_pct = min(max(_safe_float(_row_value(row, "discount_percentage", 0), 0.0), 0.0), 100.0)
        total += rate * qty * (1 - discount_pct / 100.0)
    return round(total, 2)


def _woo_price_tolerance(expected: float, settings: Any = None) -> float:
    """Absolute floor, or a share of the order — whichever is larger."""
    abs_tolerance = _safe_float(
        getattr(settings, "woo_price_tolerance_amount", None),
        WOO_PRICE_RECONCILE_ABS_TOLERANCE,
    )
    pct_tolerance = _safe_float(
        getattr(settings, "woo_price_tolerance_percent", None),
        WOO_PRICE_RECONCILE_PCT_TOLERANCE,
    )
    return max(abs(abs_tolerance), abs(float(expected or 0)) * abs(pct_tolerance) / 100.0)


def _reconcile_woo_line_prices(order: dict, lines: list[dict], *, settings: Any = None) -> dict[str, Any]:
    """Compare what WooCommerce charged for the lines with what ERPNext will bill.

    ``_build_invoice_items`` ignores every Woo price on purpose and re-prices from
    the ERPNext price list (and, for bundles, from ``Woo Jarz Bundle``). That
    policy is unchanged and this function never touches an invoice — it only
    reports. Until now the divergence was completely silent: a product priced
    differently on the store than in ERPNext produced an invoice that quietly
    disagreed with what the customer was shown, and nothing anywhere noticed.

    Compared like-for-like:

    * Woo ``subtotal`` (pre-discount) against the ERPNext line amounts, because
      ERPNext lines carry full price-list rates and the Woo discount is applied
      at header level (``_apply_noncoupon_woo_discount``, or the jarz_pos coupon
      hook). Comparing against ``total`` instead would flag every discounted
      order as a price mismatch.
    * Bundles net out on both sides: Woo puts the bundle price on the parent line
      and zeroes the children; ERPNext zero-rates the parent and discounts the
      children down to the same total.

    Returns a decision dict; ``matched`` False means "worth a human's attention",
    never "stop".
    """
    woo_gross, woo_net = _woo_line_amounts(order)
    erpnext_total = _erpnext_line_amount_total(lines)
    # Fall back to the net when a payload carries no subtotals at all (older Woo
    # payloads and some plugins) — better a slightly noisier comparison than none.
    # ``_woo_line_amounts`` already substitutes net for a missing subtotal per
    # line, so this only decides which label the flag reports.
    has_subtotals = any(
        line.get("subtotal") not in (None, "")
        for line in (order.get("line_items") or [])
        if isinstance(line, dict)
    )
    expected = woo_gross if has_subtotals else woo_net
    tolerance = _woo_price_tolerance(expected, settings)
    delta = round(erpnext_total - expected, 2)
    return {
        "matched": abs(delta) <= tolerance,
        "compared_against": "subtotal" if has_subtotals else "total",
        "woo_line_subtotal": woo_gross,
        "woo_line_total": woo_net,
        "woo_discount_total": _safe_float(order.get("discount_total"), 0.0),
        "erpnext_line_total": erpnext_total,
        "delta": delta,
        "tolerance": round(tolerance, 2),
    }


def _flag_woo_price_mismatch(*, woo_id: Any, invoice_name: str, decision: dict[str, Any]) -> None:
    """Surface a price divergence for a human. Never blocks the order."""
    reason = (
        f"WooCommerce line prices disagree with the ERPNext price list. "
        f"Woo lines: {decision['woo_line_subtotal']:.2f} before discount / "
        f"{decision['woo_line_total']:.2f} charged (Woo discount_total "
        f"{decision['woo_discount_total']:.2f}). ERPNext lines: "
        f"{decision['erpnext_line_total']:.2f}. Difference {decision['delta']:+.2f} "
        f"(tolerance {decision['tolerance']:.2f}). ERPNext prices always win by "
        f"policy — review which side is wrong."
    )
    _flag_order_map_for_manual_review(woo_id=woo_id, invoice_name=invoice_name, reason=reason)
    create_sync_log_entry(
        "PriceMismatch",
        "NeedsReview",
        {"invoice": invoice_name, **decision},
        woo_order_id=woo_id,
    )


#: One half of a Woo time slot, with an OPTIONAL meridiem: "13:00", "1:00 PM",
#: "1:00pm", "1:00 p.m.". Anchored as a pair below so it can only ever match a
#: complete "<start>-<end>" slot.
_SLOT_HALF_PATTERN = r"(?P<{p}h>\d{{1,2}}):(?P<{p}m>\d{{2}})(?::(?P<{p}s>\d{{2}}))?\s*(?P<{p}mer>[ap]\.?\s?m\.?)?"
_MERIDIEM_SLOT_RE = re.compile(
    "^" + _SLOT_HALF_PATTERN.format(p="s") + r"\-" + _SLOT_HALF_PATTERN.format(p="e") + "$",
    re.IGNORECASE,
)


def _normalize_meridiem(raw: Any) -> str | None:
    """"PM" / "pm" / "p.m." / "P M" -> "pm"; anything else -> None."""
    token = re.sub(r"[^apm]", "", str(raw or "").lower())
    return token if token in ("am", "pm") else None


def _apply_meridiem(hour: int, meridiem: str | None) -> int:
    """Convert a clock hour to 24-hour form.

    The two cases naive implementations get wrong are noon and midnight:
    12 PM is hour 12 (NOT 24) and 12 AM is hour 0 (NOT 12).
    """
    if meridiem == "pm":
        return hour if hour >= 12 else hour + 12
    if meridiem == "am":
        return 0 if hour == 12 else hour
    return hour


def _extract_meridiem_slot(normalized: str) -> tuple[str, str] | None:
    """Rewrite a 12-hour slot into the plain 24-hour strings the caller expects.

    Returns ``None`` for anything without a meridiem, so every slot that parses
    today keeps going down the exact same code path it always did — the 24-hour
    forms ("19:00 - 20:30", "12:00-14:00") carry essentially all of the ~10.7k
    historical orders and must not move.

    Without this, ``_parse_delivery_parts`` stripped the meridiem and read
    "01:00 PM - 02:00 PM" with ``%H:%M``, booking the order for 01:00 — twelve
    hours early. That is visible in the staging data as a low cluster of
    01:00/01:30/02:30 delivery windows among otherwise sane afternoon slots.
    """
    match = _MERIDIEM_SLOT_RE.match(normalized)
    if not match:
        return None

    start_meridiem = _normalize_meridiem(match.group("smer"))
    end_meridiem = _normalize_meridiem(match.group("emer"))
    if not start_meridiem and not end_meridiem:
        # No meridiem anywhere: identical to the strict 24-hour regex the caller
        # already tried, so hand it back untouched rather than re-implementing it.
        return None

    start_hour_raw = int(match.group("sh"))
    end_hour_raw = int(match.group("eh"))
    start_minute = int(match.group("sm"))
    end_minute = int(match.group("em"))
    start_second = match.group("ss")
    end_second = match.group("es")

    start_hour = _apply_meridiem(start_hour_raw, start_meridiem)
    end_hour = _apply_meridiem(end_hour_raw, end_meridiem)

    # Only one side carries a marker ("1:00 - 3:00 PM"). Borrow the other side's,
    # and if that makes the window run backwards take the opposite reading —
    # "11:00 - 1:00 PM" is 11:00->13:00, not 23:00->13:00.
    if start_meridiem is None and end_meridiem is not None:
        borrowed = _apply_meridiem(start_hour_raw, end_meridiem)
        flipped = _apply_meridiem(start_hour_raw, "am" if end_meridiem == "pm" else "pm")
        start_hour = (
            borrowed
            if borrowed * 60 + start_minute <= end_hour * 60 + end_minute
            else flipped
        )
    elif end_meridiem is None and start_meridiem is not None:
        borrowed = _apply_meridiem(end_hour_raw, start_meridiem)
        flipped = _apply_meridiem(end_hour_raw, "am" if start_meridiem == "pm" else "pm")
        end_hour = (
            borrowed
            if borrowed * 60 + end_minute >= start_hour * 60 + start_minute
            else flipped
        )

    if not (0 <= start_hour <= 23 and 0 <= end_hour <= 23):
        return None

    def _format(hour: int, minute: int, second: str | None) -> str:
        if second is None:
            return f"{hour:02d}:{minute:02d}"
        return f"{hour:02d}:{minute:02d}:{int(second):02d}"

    return (
        _format(start_hour, start_minute, start_second),
        _format(end_hour, end_minute, end_second),
    )


def _parse_delivery_parts(o: dict) -> tuple[str | None, str | None, int | None]:
    """Extract delivery date, start time, and duration (minutes) from Woo meta.

    All-or-nothing at the call site: the caller drops date, time AND duration
    together unless all three come back, so anything this function fails to read
    costs the order its entire delivery window. Every change here is therefore
    strictly additive — a format that parses today must keep parsing identically.
    """
    import re
    from datetime import datetime as dt

    delivery_date_str = None
    time_slot_str = None
    for md in (o.get("meta_data") or []):
        key = (md.get("key") or md.get("display_key") or "").strip()
        if key == "Delivery Date":
            delivery_date_str = (md.get("value") or md.get("display_value") or "").strip()
        elif key == "Time Slot":
            time_slot_str = (md.get("value") or md.get("display_value") or "").strip()

    date_part: str | None = None
    if delivery_date_str:
        for fmt in (
            # --- formats that already work. Order preserved: the production
            #     store writes "5 August, 2026" (-> "%d %B %Y" once commas are
            #     stripped) and that shape carries nearly every historical order.
            #     The two comma-bearing entries can never match a comma-stripped
            #     string; they are dead but kept, because removing a format is
            #     exactly the kind of "harmless" edit that loses 10k orders.
            "%d %B %Y", "%d %B, %Y", "%B %d %Y", "%B %d, %Y",
            "%Y-%m-%d", "%d/%m/%Y", "%m/%d/%Y",
            # --- added 2026-08-19: the date picker can be configured to label
            #     the day, e.g. "Sunday, August 02, 2026". That matched NONE of
            #     the formats above, so those orders silently lost date, time and
            #     duration. Seen on the demo store; harmless where absent.
            "%A %B %d %Y",  # "Sunday, August 02, 2026"
            "%A %d %B %Y",  # "Sunday, 02 August 2026"
            "%A %Y-%m-%d",  # "Sunday, 2026-08-02"
        ):
            try:
                date_part = dt.strptime(delivery_date_str.replace(",", ""), fmt).date().isoformat()
                break
            except Exception:
                continue
        if not date_part:
            _log_throttled_error(
                key=f"delivery_date_unparsed::{delivery_date_str[:60]}",
                title="Woo: unparsable Delivery Date meta",
                message={
                    "event": "woo_delivery_date_unparsed",
                    "woo_order_id": o.get("id"),
                    "raw_value": delivery_date_str[:140],
                    "detail": "Delivery date/time/duration were all dropped for this order.",
                },
            )

    time_from: str | None = None
    duration_minutes: int | None = None
    if time_slot_str:
        normalized = (
            time_slot_str.replace("—", "-").replace("–", "-")
            .replace(" to ", "-").replace("TO", "-").replace("To", "-")
        )
        normalized = re.sub(r"\s*\-\s*", "-", normalized.strip())
        m = re.match(r"^(\d{1,2}:\d{2}(?::\d{2})?)\-(\d{1,2}:\d{2}(?::\d{2})?)$", normalized)
        if not m:
            # Try 12-hour form BEFORE the loose fallback below: that fallback
            # scrapes the first two "H:MM" tokens and reads them as 24-hour,
            # which is precisely how "01:00 PM" became 01:00.
            meridiem_slot = _extract_meridiem_slot(normalized)
            if meridiem_slot:
                start_s, end_s = meridiem_slot
            else:
                times = re.findall(r"\d{1,2}:\d{2}(?::\d{2})?", normalized)
                if len(times) >= 2:
                    start_s, end_s = times[0], times[1]
                else:
                    start_s = end_s = None
        else:
            start_s, end_s = m.group(1), m.group(2)

        if start_s and end_s:
            fmt1 = "%H:%M:%S" if start_s.count(":") == 2 else "%H:%M"
            fmt2 = "%H:%M:%S" if end_s.count(":") == 2 else "%H:%M"
            try:
                t1 = dt.strptime(start_s, fmt1)
                t2 = dt.strptime(end_s, fmt2)
                time_from = f"{t1.hour:02d}:{t1.minute:02d}:{(t1.second if t1.second else 0):02d}"
                delta_sec = (t2 - t1).total_seconds()
                if delta_sec < 0:
                    delta_sec += 24 * 3600
                duration_minutes = max(1, int(round(delta_sec / 60.0)))
            except Exception:
                time_from = None
                duration_minutes = None
        if time_from is None:
            _log_throttled_error(
                key=f"time_slot_unparsed::{time_slot_str[:60]}",
                title="Woo: unparsable Time Slot meta",
                message={
                    "event": "woo_time_slot_unparsed",
                    "woo_order_id": o.get("id"),
                    "raw_value": time_slot_str[:140],
                    "detail": "Delivery date/time/duration were all dropped for this order.",
                },
            )

    return date_part, time_from, duration_minutes


# Maps WooCommerce Order Attribution meta_data keys to ERPNext Sales Invoice fieldnames.
ATTRIBUTION_META_MAP: dict[str, str] = {
    "_wc_order_attribution_source_type": "woo_source_type",
    "_wc_order_attribution_utm_source": "woo_utm_source",
    "_wc_order_attribution_utm_medium": "woo_utm_medium",
    "_wc_order_attribution_utm_campaign": "woo_utm_campaign",
    "_wc_order_attribution_utm_content": "woo_utm_content",
    "_wc_order_attribution_utm_term": "woo_utm_term",
    "_wc_order_attribution_utm_id": "woo_utm_id",
    "_wc_order_attribution_referrer": "woo_referrer",
    "_wc_order_attribution_device_type": "woo_device_type",
    "_wc_order_attribution_session_entry": "woo_session_entry",
    "_wc_order_attribution_session_start_time": "woo_session_start",
    "_wc_order_attribution_session_pages": "woo_session_pages",
    "_wc_order_attribution_session_count": "woo_session_count",
    "_wc_order_attribution_user_agent": "woo_user_agent",
}

# First-touch fields to copy from Sales Invoice attribution → Customer record.
# Only the 6 business-critical fields — session analytics are per-order, not per-customer.
ATTRIBUTION_FIRST_TOUCH_FIELDS = {
    "woo_source_type": "woo_first_source_type",
    "woo_utm_source": "woo_first_utm_source",
    "woo_utm_medium": "woo_first_utm_medium",
    "woo_utm_campaign": "woo_first_utm_campaign",
    "woo_referrer": "woo_first_referrer",
    "woo_device_type": "woo_first_device_type",
}


def _extract_attribution(meta_data_list: "list[dict] | None") -> dict:
    """Extract WooCommerce Order Attribution fields from order-level meta_data.

    Returns a dict of {erpnext_fieldname: value} for every attribution key found.
    Only includes keys that have a non-empty value.
    Integer fields (session_pages, session_count) are cast to int where possible.
    HTML tags from display_value fallbacks are stripped.
    """
    _strip_html = re.compile(r"<[^>]+>")
    result: dict = {}
    for md in (meta_data_list or []):
        key = (md.get("key") or md.get("display_key") or "").strip()
        field = ATTRIBUTION_META_MAP.get(key)
        if not field:
            continue
        value = md.get("value")
        if value is None or str(value).strip() == "":
            # Fallback to display_value but strip HTML tags
            value = md.get("display_value") or ""
        value = _strip_html.sub("", str(value)).strip()
        if not value:
            continue
        # Cast integer fields
        if field in ("woo_session_pages", "woo_session_count"):
            try:
                value = int(float(value))
            except (ValueError, TypeError):
                continue
        # Truncate string values for Data fields (140 char limit)
        if isinstance(value, str) and len(value) > 140:
            value = value[:140]
        result[field] = value
    return result


def _company_leaf_account(company: str, account_name: str) -> str | None:
    abbr = frappe.db.get_value("Company", company, "abbr") or ""
    candidates = [{"name": f"{account_name} - {abbr}"}] if abbr else []
    candidates.append({"account_name": account_name})
    for filters in candidates:
        try:
            account = frappe.db.get_value("Account", {"company": company, "is_group": 0, **filters}, "name")
            if account:
                return account
        except Exception:
            continue
    return None


def _legacy_shipping_income_account(company: str) -> str | None:
    """Freight and Forwarding Charges — where the delivery charge was booked before 2026-09.

    It is the courier *expense* ledger, so crediting the customer's charge to it
    netted income against cost. Still recognised when READING old invoices'
    rows; only written on a site that has no ``Shipping Income`` account yet.
    """
    return _company_leaf_account(company, "Freight and Forwarding Charges")


def _get_shipping_income_account(company: str) -> str | None:
    """Return the account the customer's delivery charge is credited to.

    ``Shipping Income - <abbr>`` (created by jarz_pos's
    ``create_expense_classification_accounts`` patch). Falls back to the legacy
    Freight account, then the company's default income account, so an order
    never fails to import over a missing ledger.
    """
    return (
        _company_leaf_account(company, "Shipping Income")
        or _legacy_shipping_income_account(company)
        or frappe.db.get_value("Company", company, "default_income_account")
    )


def add_delivery_charges_to_taxes(inv, amount: float, delivery_description: str | None = None, account_head: str | None = None) -> None:
    """Append an 'Actual' charge row for delivery/shipping income on the invoice taxes table."""
    try:
        amt = float(amount) if amount is not None else 0.0
    except Exception:
        amt = 0.0
    if amt <= 0:
        return
    desc = delivery_description or "Shipping Income"
    if not account_head:
        account_head = _get_shipping_income_account(inv.company)
    # Try update existing matching row
    for t in inv.get("taxes", []) or []:
        if getattr(t, "charge_type", None) == "Actual" and (t.get("description") or getattr(t, "description", "") or "").startswith(desc):
            t.tax_amount = amt
            if account_head and not getattr(t, "account_head", None):
                t.account_head = account_head
            return
    # Else append
    row = {
        "charge_type": "Actual",
        "description": desc,
        "tax_amount": amt,
    }
    if account_head:
        row["account_head"] = account_head
    inv.append("taxes", row)


def _tax_row_value(row: Any, fieldname: str, default: Any = None) -> Any:
    if hasattr(row, "get"):
        try:
            return row.get(fieldname, default)
        except TypeError:
            value = row.get(fieldname)
            return default if value is None else value
    return getattr(row, fieldname, default)


def _bundle_has_free_shipping(bundle_code: str | None, cache: "MigrationCache | None" = None) -> bool:
    if not bundle_code:
        return False
    if cache:
        return cache.bundle_has_free_shipping(bundle_code)
    try:
        return bool(int(frappe.db.get_value("Woo Jarz Bundle", bundle_code, "free_shipping") or 0))
    except Exception:
        return False


def _row_value(row: Any, fieldname: str, default: Any = None) -> Any:
    if hasattr(row, "get"):
        try:
            return row.get(fieldname, default)
        except TypeError:
            value = row.get(fieldname)
            return default if value is None else value
    return getattr(row, fieldname, default)


def _get_invoice_item_qty(inv) -> float:
    total_qty = 0.0
    for item in inv.get("items", []) or []:
        try:
            total_qty += float(_row_value(item, "qty", 0) or 0)
        except Exception:
            continue
    return total_qty


def _get_invoice_merchandise_subtotal(inv) -> float:
    subtotal = 0.0
    for item in inv.get("items", []) or []:
        try:
            qty = float(_row_value(item, "qty", 0) or 0)
            price_list_rate = _row_value(item, "price_list_rate", None)
            if price_list_rate in (None, ""):
                price_list_rate = _row_value(item, "rate", 0) or 0
            discount_pct = float(_row_value(item, "discount_percentage", 0) or 0)
        except Exception:
            continue
        discount_pct = min(max(discount_pct, 0.0), 100.0)
        subtotal += float(price_list_rate or 0) * qty * (1 - discount_pct / 100.0)
    return round(subtotal, 2)


def _apply_delivery_promotion_audit(inv, decision: dict[str, Any]) -> None:
    if not decision.get("matched") or not decision.get("rule_name"):
        return

    marker = (
        f"[DELIVERY PROMO] {decision['rule_name']} | "
        f"merchandise_subtotal={float(decision.get('merchandise_subtotal', 0) or 0):.2f}"
    )
    if float(decision.get("promo_discount", 0) or 0) > 0:
        marker += f" net_of_codes={float(decision.get('threshold_subtotal', 0) or 0):.2f}"
    existing = (getattr(inv, "remarks", "") or "").strip()
    if marker in existing:
        return
    inv.remarks = (existing + "\n" if existing else "") + marker


def _woo_order_has_free_shipping(order: dict[str, Any] | None) -> bool:
    if not isinstance(order, dict):
        return False

    try:
        shipping_total = float(order.get("shipping_total") or 0)
    except Exception:
        shipping_total = 0.0

    shipping_lines = order.get("shipping_lines") or []
    method_ids = {
        str(line.get("method_id") or "").strip().lower()
        for line in shipping_lines
        if isinstance(line, dict)
    }

    if shipping_total > 0:
        return False
    if "free_shipping" in method_ids:
        return True
    if not shipping_lines:
        return True

    try:
        return all(float(line.get("total") or 0) <= 0 for line in shipping_lines if isinstance(line, dict))
    except Exception:
        return False


def _resolve_delivery_promotion(
    inv,
    *,
    territory_name: str | None,
    customer_name: str | None = None,
    pos_profile_name: str | None = None,
    channel: str = "woo",
    is_pickup: bool = False,
    promo_discount: float = 0.0,
) -> dict[str, Any]:
    merchandise_subtotal = _get_invoice_merchandise_subtotal(inv)
    try:
        promo_discount = max(float(promo_discount or 0), 0.0)
    except Exception:
        promo_discount = 0.0
    # Coupon / code discounts must not count toward a free-delivery threshold
    # (same as the website's free_shipping min amount, ignore_discounts = no).
    threshold_subtotal = round(max(merchandise_subtotal - promo_discount, 0.0), 2)
    decision = {
        "matched": False,
        "rule_name": None,
        "rule_type": None,
        "merchandise_subtotal": merchandise_subtotal,
        "promo_discount": promo_discount,
        "threshold_subtotal": threshold_subtotal,
        "item_qty": _get_invoice_item_qty(inv),
        "suppress_shipping_income": False,
        "suppress_legacy_delivery_charges": False,
    }

    if is_pickup:
        return decision

    if not frappe.db.exists("DocType", "Jarz Promotion Rule"):
        return decision

    customer_group = None
    if customer_name:
        try:
            customer_group = frappe.db.get_value("Customer", customer_name, "customer_group")
        except Exception:
            customer_group = None

    normalized_channel = (channel or "woo").strip().lower()
    if normalized_channel == "woocommerce":
        normalized_channel = "woo"

    rule_names = frappe.get_all(
        "Jarz Promotion Rule",
        filters={"enabled": 1, "promotion_scope": "Delivery"},
        pluck="name",
        order_by="priority asc, creation asc",
    )
    now_dt = frappe.utils.now_datetime()

    for rule_name in rule_names:
        rule = frappe.get_doc("Jarz Promotion Rule", rule_name)

        if getattr(rule, "active_from", None) and rule.active_from > now_dt:
            continue
        if getattr(rule, "active_to", None) and rule.active_to < now_dt:
            continue

        company = getattr(inv, "company", None)
        if getattr(rule, "company", None) and rule.company != company:
            continue
        if getattr(rule, "territory", None) and rule.territory != territory_name:
            continue
        if getattr(rule, "customer_group", None) and rule.customer_group != customer_group:
            continue
        if getattr(rule, "pos_profile", None) and rule.pos_profile != pos_profile_name:
            continue

        allowed_channels = {
            str(_row_value(row, "channel", "") or "").strip().lower()
            for row in (getattr(rule, "channels", None) or [])
            if str(_row_value(row, "channel", "") or "").strip()
        }
        if allowed_channels and normalized_channel not in allowed_channels:
            continue

        basis = getattr(rule, "threshold_basis", None) or "Merchandise Subtotal"
        if basis == "Item Quantity":
            metric_value = decision["item_qty"]
            minimum_value = float(getattr(rule, "minimum_item_qty", 0) or 0)
            maximum_value = None
        else:
            metric_value = decision["threshold_subtotal"]
            minimum_value = float(getattr(rule, "minimum_threshold", 0) or 0)
            maximum_value = getattr(rule, "maximum_threshold", None)
            maximum_value = float(maximum_value or 0) if maximum_value not in (None, "") else None
            if maximum_value is not None and maximum_value <= 0:
                maximum_value = None

        if minimum_value and metric_value < minimum_value:
            continue
        if maximum_value is not None and metric_value > maximum_value:
            continue
        if (getattr(rule, "rule_type", "") or "") != "Free Delivery":
            continue

        decision["matched"] = True
        decision["rule_name"] = getattr(rule, "rule_name", None) or rule_name
        decision["rule_type"] = getattr(rule, "rule_type", None)
        decision["suppress_shipping_income"] = bool(getattr(rule, "apply_to_shipping_income", 0))
        decision["suppress_legacy_delivery_charges"] = bool(getattr(rule, "apply_to_legacy_delivery_charges", 0))
        return decision

    return decision


def _get_linked_payment_entries(invoice_name: str) -> list[str]:
    rows = frappe.get_all(
        "Payment Entry Reference",
        filters={
            "reference_doctype": "Sales Invoice",
            "reference_name": invoice_name,
        },
        pluck="parent",
    )
    return [str(row).strip() for row in rows if str(row).strip()]


def _payment_entries_are_simple_for_invoice(invoice_name: str, payment_entries: list[str]) -> bool:
    if not payment_entries:
        return True
    for payment_entry in payment_entries:
        refs = frappe.get_all(
            "Payment Entry Reference",
            filters={"parent": payment_entry},
            fields=["reference_doctype", "reference_name"],
        )
        if len(refs) != 1:
            return False
        ref = refs[0]
        if ref.get("reference_doctype") != "Sales Invoice" or ref.get("reference_name") != invoice_name:
            return False
    return True


def _invoice_has_delivery_note_link(invoice_name: str) -> bool:
    return bool(
        frappe.db.exists(
            "Delivery Note Item",
            {"against_sales_invoice": invoice_name},
        )
    )


def _list_current_month_free_delivery_repair_candidates(limit: int | None = None) -> list[dict[str, Any]]:
    limit_clause = ""
    params: list[Any] = []
    if limit and int(limit) > 0:
        limit_clause = " LIMIT %s"
        params.append(int(limit))

    return frappe.db.sql(
        """
        SELECT
            si.name,
            si.woo_order_id,
            si.customer,
            si.territory,
            si.pos_profile,
            si.posting_date,
            si.docstatus,
            IFNULL(si.amended_from, '') AS amended_from,
            IFNULL(si.is_return, 0) AS is_return
        FROM `tabSales Invoice` si
        WHERE COALESCE(si.woo_order_id, 0) > 0
          AND si.posting_date >= DATE_FORMAT(CURDATE(), '%%Y-%%m-01')
          AND si.posting_date < DATE_ADD(LAST_DAY(CURDATE()), INTERVAL 1 DAY)
          AND si.docstatus IN (0, 1)
          AND EXISTS (
              SELECT 1
              FROM `tabSales Taxes and Charges` stc
              WHERE stc.parent = si.name
                AND stc.parenttype = 'Sales Invoice'
                AND stc.description LIKE 'Shipping Income%%'
          )
        ORDER BY si.posting_date ASC, si.modified ASC
        """ + limit_clause,
        tuple(params),
        as_dict=True,
    )


def repair_current_month_free_delivery_imports(
    limit: int | None = None,
    *,
    dry_run: bool = True,
    require_woo_free_shipping: bool = True,
) -> dict[str, Any]:
    settings = frappe.get_single("WooCommerce Settings")
    ensure_custom_fields()
    client = WooClient(
        base_url=settings.base_url,
        consumer_key=settings.consumer_key,
        consumer_secret=settings.get_password("consumer_secret"),
    )

    candidates = _list_current_month_free_delivery_repair_candidates(limit=limit)
    summary: dict[str, Any] = {
        "current_month": frappe.utils.today()[:7],
        "requested": len(candidates),
        "evaluated": 0,
        "repaired": 0,
        "skipped": 0,
        "errors": 0,
        "dry_run": bool(dry_run),
        "require_woo_free_shipping": bool(require_woo_free_shipping),
        "results": [],
    }

    original_ignore_woo_outbound = getattr(frappe.flags, "ignore_woo_outbound", False)
    frappe.flags.ignore_woo_outbound = True

    try:
        for row in candidates:
            invoice_name = row.get("name")
            woo_order_id = row.get("woo_order_id")
            result: dict[str, Any] = {
                "invoice": invoice_name,
                "woo_order_id": woo_order_id,
                "status": "skipped",
            }
            summary["evaluated"] += 1
            summary["results"].append(result)

            try:
                inv = frappe.get_doc("Sales Invoice", invoice_name)
                if int(getattr(inv, "is_return", 0) or 0):
                    result["reason"] = "is_return"
                    summary["skipped"] += 1
                    continue
                if getattr(inv, "amended_from", None):
                    result["reason"] = "already_amended"
                    summary["skipped"] += 1
                    continue

                territory_name = getattr(inv, "territory", None) or row.get("territory")
                if not territory_name:
                    territory_name = frappe.db.get_value("Customer", inv.customer, "territory")

                promotion = _resolve_delivery_promotion(
                    inv,
                    territory_name=territory_name,
                    customer_name=inv.customer,
                    pos_profile_name=getattr(inv, "pos_profile", None) or row.get("pos_profile"),
                    channel="woo",
                )
                result["promotion"] = {
                    "matched": bool(promotion.get("matched")),
                    "rule_name": promotion.get("rule_name"),
                    "merchandise_subtotal": promotion.get("merchandise_subtotal"),
                }
                if not promotion.get("matched") or not promotion.get("suppress_shipping_income"):
                    result["reason"] = "promotion_not_matched"
                    summary["skipped"] += 1
                    continue

                order = client.get_order(woo_order_id)
                if not order:
                    result["reason"] = "woo_order_not_found"
                    summary["skipped"] += 1
                    continue
                woo_free_shipping = _woo_order_has_free_shipping(order)
                result["woo_shipping_total"] = order.get("shipping_total")
                result["woo_free_shipping"] = woo_free_shipping
                if require_woo_free_shipping and not woo_free_shipping:
                    result["reason"] = "woo_shipping_not_free"
                    summary["skipped"] += 1
                    continue

                payment_entries = _get_linked_payment_entries(inv.name)
                result["payment_entries"] = payment_entries
                if not _payment_entries_are_simple_for_invoice(inv.name, payment_entries):
                    result["reason"] = "complex_payment_entries"
                    summary["skipped"] += 1
                    continue
                if _invoice_has_delivery_note_link(inv.name):
                    result["reason"] = "delivery_note_linked"
                    summary["skipped"] += 1
                    continue

                if dry_run:
                    result["status"] = "dry_run"
                    result["reason"] = "eligible"
                    continue

                save_point = f"woo_free_delivery_repair_{str(woo_order_id).strip()}"
                frappe.db.savepoint(save_point)
                canceled_payment_entries: list[str] = []
                try:
                    for payment_entry_name in payment_entries:
                        payment_entry = frappe.get_doc("Payment Entry", payment_entry_name)
                        if payment_entry.docstatus == 1:
                            payment_entry.cancel()
                            canceled_payment_entries.append(payment_entry_name)

                    inv = frappe.get_doc("Sales Invoice", inv.name)
                    if inv.docstatus == 1:
                        inv.cancel()

                    replay = process_order_phase1(order, settings, allow_update=True)
                    if replay.get("status") not in {"created", "updated"}:
                        raise frappe.ValidationError(f"replay_failed: {replay}")

                    new_invoice_name = replay.get("invoice")
                    if not new_invoice_name:
                        raise frappe.ValidationError(f"replay_missing_invoice: {replay}")

                    new_invoice = frappe.get_doc("Sales Invoice", new_invoice_name)
                    shipping_rows_after = _get_delivery_charge_rows(new_invoice)
                    if shipping_rows_after:
                        raise frappe.ValidationError(
                            f"shipping_rows_still_present: {shipping_rows_after}"
                        )

                    frappe.db.release_savepoint(save_point)
                    frappe.db.commit()

                    result["status"] = "repaired"
                    result["reason"] = "replayed"
                    result["recreated_invoice"] = new_invoice_name
                    result["canceled_payment_entries"] = canceled_payment_entries
                    summary["repaired"] += 1
                except Exception:
                    frappe.db.rollback(save_point=save_point)
                    raise
            except Exception as exc:  # noqa: BLE001
                result["status"] = "error"
                result["reason"] = str(exc)
                summary["errors"] += 1
            else:
                if result["status"] == "skipped":
                    summary["skipped"] += 1
    finally:
        frappe.flags.ignore_woo_outbound = original_ignore_woo_outbound

    return summary


def _get_delivery_charge_rows(inv) -> list[dict[str, Any]]:
    rows = []
    for tax in inv.get("taxes", []) or []:
        description = str(_tax_row_value(tax, "description", "") or "")
        if description.startswith("Shipping Income"):
            try:
                amount = float(_tax_row_value(tax, "tax_amount", 0) or 0)
            except Exception:
                amount = 0.0
            rows.append(
                {
                    "description": description,
                    "tax_amount": amount,
                }
            )
    return rows


def _posted_delivery_charge_account(inv) -> str | None:
    """The account a SUBMITTED invoice's shipping row is already posted to.

    Rebuilding the row on a submitted invoice must keep that account. An
    invoice posted before 2026-09 credits Freight; resolving the account afresh
    would move it to Shipping Income, and ERPNext's on_update_after_submit
    would then repost that invoice's ledger at its original date — rewriting
    closed history, splitting it from any credit note already posted against
    Freight, and failing outright inside a closed accounting period.
    """
    if int(getattr(inv, "docstatus", 0) or 0) != 1:
        return None
    for tax in inv.get("taxes", []) or []:
        description = str(_tax_row_value(tax, "description", "") or "")
        if description.startswith("Shipping Income"):
            account = _tax_row_value(tax, "account_head", None)
            if account:
                return account
    return None


def _clear_delivery_charge_rows(inv) -> None:
    keep_rows = []
    for tax in inv.get("taxes", []) or []:
        description = str(_tax_row_value(tax, "description", "") or "")
        if not description.startswith("Shipping Income"):
            keep_rows.append(tax)
    inv.set("taxes", keep_rows)


def _resolve_delivery_charge_policy(
    territory_name: str | None,
    has_free_shipping_bundle: bool,
    cache: "MigrationCache | None" = None,
    *,
    inv=None,
    customer_name: str | None = None,
    pos_profile_name: str | None = None,
    channel: str = "woo",
    source_had_no_shipping: bool = False,
    promo_discount: float = 0.0,
) -> dict[str, Any]:
    if has_free_shipping_bundle:
        return {
            "amount": 0.0,
            "description": None,
            "reason": "free_shipping_bundle",
        }

    # A pickup order carries no delivery fee (that is what the jarz_pos-owned
    # ``custom_is_pickup`` Check means). Without this, a Woo amendment of a POS
    # pickup order re-added the territory's shipping income (Woo 17756 -2: +60).
    if _invoice_is_pickup(inv):
        return {
            "amount": 0.0,
            "description": None,
            "reason": "pickup",
        }

    # Woo amendment replacement only (the create path sets this when
    # ``amended_from`` is set and the source carried no delivery charge). The
    # source's zero shipping was an ERPNext decision — pickup, or a commercial
    # policy (B2B Supply, Sample - No Courier, Free Shipping Waiver, ...) that
    # suppresses shipping income — which the Woo payload cannot express, so the
    # replacement must not invent a territory charge.
    if source_had_no_shipping:
        return {
            "amount": 0.0,
            "description": None,
            "reason": "source_had_no_shipping",
        }

    promotion = None
    if inv is not None:
        try:
            promotion = _resolve_delivery_promotion(
                inv,
                territory_name=territory_name,
                customer_name=customer_name,
                pos_profile_name=pos_profile_name,
                channel=channel,
                promo_discount=promo_discount,
            )
        except Exception:
            promotion = None

    if promotion and promotion.get("matched") and promotion.get("suppress_shipping_income"):
        return {
            "amount": 0.0,
            "description": None,
            "reason": "delivery_promotion",
            "promotion": promotion,
            "promotion_rule_name": promotion.get("rule_name"),
        }

    delivery_amt = 0.0
    if territory_name:
        if cache:
            territory_data = cache.get_territory_data(territory_name)
            delivery_amt = float(territory_data.get("delivery_income", 0) or 0)
        elif frappe.db.exists("Territory", territory_name):
            delivery_amt = float(
                frappe.db.get_value("Territory", territory_name, "delivery_income") or 0
            )

    if delivery_amt > 0:
        return {
            "amount": delivery_amt,
            "description": f"Shipping Income ({territory_name})",
            "reason": "territory_delivery_income",
        }

    return {
        "amount": 0.0,
        "description": None,
        "reason": "territory_missing_or_zero",
    }


def _apply_delivery_charge_policy(
    inv,
    territory_name: str | None,
    has_free_shipping_bundle: bool,
    cache: "MigrationCache | None" = None,
    *,
    customer_name: str | None = None,
    pos_profile_name: str | None = None,
    channel: str = "woo",
    source_had_no_shipping: bool = False,
    promo_discount: float = 0.0,
) -> dict[str, Any]:
    before_rows = _get_delivery_charge_rows(inv)
    decision = _resolve_delivery_charge_policy(
        territory_name,
        has_free_shipping_bundle=has_free_shipping_bundle,
        cache=cache,
        inv=inv,
        customer_name=customer_name,
        pos_profile_name=pos_profile_name,
        channel=channel,
        source_had_no_shipping=source_had_no_shipping,
        promo_discount=promo_discount,
    )

    posted_account = _posted_delivery_charge_account(inv)
    _clear_delivery_charge_rows(inv)
    if decision["amount"] > 0:
        add_delivery_charges_to_taxes(
            inv,
            decision["amount"],
            delivery_description=decision["description"],
            account_head=posted_account,
        )

    try:
        inv.calculate_taxes_and_totals()
    except Exception:
        pass

    promotion = decision.get("promotion")
    if promotion and promotion.get("matched"):
        _apply_delivery_promotion_audit(inv, promotion)

    after_rows = _get_delivery_charge_rows(inv)
    decision["changed"] = before_rows != after_rows
    decision["before_rows"] = before_rows
    decision["after_rows"] = after_rows

    try:
        frappe.logger().info(
            {
                "event": "woo_delivery_policy_applied",
                "invoice": getattr(inv, "name", None),
                "territory": territory_name,
                "has_free_shipping_bundle": has_free_shipping_bundle,
                "reason": decision["reason"],
                "amount": decision["amount"],
                "promotion_rule_name": decision.get("promotion_rule_name"),
                "changed": decision["changed"],
            }
        )
    except Exception:
        pass

    return decision


def _enqueue_delivery_charge_repost(inv) -> None:
    if getattr(inv, "docstatus", 0) != 1:
        return

    repost_doc = frappe.get_doc(
        {
            "doctype": "Repost Accounting Ledger",
            "company": inv.company,
            "delete_cancelled_entries": 1,
            "vouchers": [
                {
                    "voucher_type": inv.doctype,
                    "voucher_no": inv.name,
                }
            ],
        }
    )
    repost_doc.insert(ignore_permissions=True)
    repost_doc.submit()


def _is_fully_returned_in_erpnext(inv) -> bool:
    """Whether the POS return workflow has already taken this whole order back.

    Plain reads of the two flags the POS app writes on the original invoice,
    so the two apps stay independent.
    """
    status = getattr(inv, "custom_return_status", None)
    state = getattr(inv, "custom_sales_invoice_state", None)
    if (isinstance(status, str) and status.strip() == "Fully Returned") or (
        isinstance(state, str) and state.strip().lower() == "returned"
    ):
        return True
    # Same test outbound used to decide it pushes ``cancelled``: credit notes
    # covering the whole invoice count even without the flags (a credit note
    # raised by hand in Desk). Inbound and outbound must agree, or that push
    # echoes back here as a cancellation to apply.
    if getattr(inv, "docstatus", None) != 1:
        return False
    try:
        from jarz_woocommerce_integration.services.outbound_sync import _is_fully_returned

        return bool(_is_fully_returned(inv))
    except Exception:  # noqa: BLE001 - unknown means "not returned": a human reviews it
        return False


def _handle_terminal_status_on_submitted_invoice(*, inv, woo_id: int, woo_status: str) -> dict:
    """Apply a Woo cancellation/refund to an already-submitted Sales Invoice.

    Calls the standard ``inv.cancel()``. jarz_pos owns the policy through its
    ``before_cancel`` hook: it permits a pre-dispatch cancel and throws for a
    dispatched one. We never inspect dispatch state here — duplicating that rule
    in this app is exactly how the two would drift apart.

    A refusal is not an error. It means a human has to decide whether the order
    needs the return workflow, so the Order Map is flagged for review and the
    result is reported as a *successful* skip. That distinction matters:
    ``cancellation_reconcile`` counts a result without a truthy ``success`` as a
    failure, which is why these orders showed up as errors before.
    """
    # A fully returned order is already closed out in ERPNext: the credit note,
    # the return delivery note and the money entries ARE its cancellation, and
    # our own outbound push is what turned the Woo order terminal. Without this
    # guard that echo came straight back here, stamped "WooCommerce Refunded"
    # over the return's own label and raised a needs-review flag on every
    # returned order (all 16 on production by 2026-11-17).
    if _is_fully_returned_in_erpnext(inv):
        return {
            "success": True,
            "status": "skipped",
            "reason": "already_fully_returned",
            "woo_order_id": woo_id,
            "invoice": getattr(inv, "name", None),
        }

    cancellation_type = "WooCommerce Refunded" if woo_status == "refunded" else "WooCommerce Cancelled"
    cancellation_reason = f"Order {woo_status} on WooCommerce (Order #{woo_id})"

    # Set these on the in-memory doc, NOT through frappe.db.set_value: cancel()
    # rewrites every column from the doc it is called on, so a direct DB write
    # here is silently clobbered a few lines later and the audit label is lost.
    # (That is exactly what happened — cancelled Woo orders carried an empty
    # custom_cancellation_type until this was found.)
    has_cancellation_fields = False
    try:
        _meta = frappe.get_meta("Sales Invoice")
        if _meta.get_field("custom_cancellation_type"):
            has_cancellation_fields = True
            inv.custom_cancellation_type = cancellation_type
            inv.custom_cancellation_reason = cancellation_reason
    except Exception:  # noqa: BLE001
        frappe.log_error(
            frappe.get_traceback(),
            f"Could not stamp cancellation metadata on {getattr(inv, 'name', '?')}",
        )

    try:
        inv.flags.ignore_permissions = True
        inv.flags.ignore_woo_outbound = True  # Woo already knows; don't echo back.
        inv.cancel()
    except Exception as cancel_err:
        # The dispatch guard (or any other validation) refused. The doc was never
        # written, so persist the labels directly — here db.set_value is correct
        # precisely because no cancel() will follow to overwrite it.
        if has_cancellation_fields:
            try:
                frappe.db.set_value(
                    "Sales Invoice", inv.name,
                    {
                        "custom_cancellation_type": cancellation_type,
                        "custom_cancellation_reason": cancellation_reason,
                    },
                    update_modified=False,
                )
            except Exception:  # noqa: BLE001
                frappe.log_error(frappe.get_traceback(), f"cancellation label write failed {inv.name}")
        # Surface it for a human instead of dropping the cancellation on the floor.
        _flag_order_map_for_manual_review(
            woo_id=woo_id,
            invoice_name=inv.name,
            reason=(
                f"WooCommerce reports {woo_status!r} but the submitted invoice could not be "
                f"cancelled: {cancel_err}. This order likely needs the return workflow."
            ),
        )
        create_sync_log_entry(
            "InboundSkip",
            "NeedsReview",
            f"needs_return_workflow: {inv.name} is {woo_status!r} on Woo but cannot be "
            f"cancelled in ERPNext ({cancel_err})",
            woo_order_id=woo_id,
        )
        return {
            "success": True,
            "status": "skipped",
            "reason": "needs_return_workflow",
            "woo_order_id": woo_id,
            "invoice": inv.name,
            "detail": str(cancel_err),
        }

    create_sync_log_entry(
        "InboundCancel",
        "Success",
        f"woo_terminal_cancel: {inv.name} cancelled because WooCommerce reports {woo_status!r}",
        woo_order_id=woo_id,
    )
    return {
        "success": True,
        "status": "cancelled",
        "reason": "woo_terminal_status",
        "woo_order_id": woo_id,
        "invoice": inv.name,
        "cancellation_type": cancellation_type,
    }


def _woo_noncoupon_discount_total(order: dict) -> float:
    """Discount WooCommerce applied to this order WITHOUT a coupon line.

    Two shapes reach us in practice, and both are how B2B pricing is expressed
    on the store — B2B customers are discounted directly, not with a coupon:

    * line-level / dynamic pricing — ``line_item["total"] < line_item["subtotal"]``
      and Woo reports the difference in ``discount_total`` with no coupon line;
    * a plugin writing a NEGATIVE ``fee_lines`` entry.

    Only call this when ``coupon_lines`` is empty. With a coupon present,
    ``discount_total`` already covers the coupon and jarz_pos owns the math.
    """
    total = 0.0
    try:
        total += float(order.get("discount_total") or 0)
    except (TypeError, ValueError):
        pass
    for fee in order.get("fee_lines") or []:
        try:
            amount = float((fee or {}).get("total") or 0)
        except (TypeError, ValueError):
            continue
        if amount < 0:
            total += -amount
    return round(total, 2)


def _woo_discount_for_delivery_threshold(order: dict | None) -> float:
    """Discount the invoice will carry from this Woo payload, for the free-delivery
    threshold. Mirrors the create/update wiring: coupon present -> Woo's
    ``discount_total``; otherwise the coupon-less B2B discount. Never raises.
    """
    try:
        if not isinstance(order, dict):
            return 0.0
        coupon_lines = order.get("coupon_lines") or []
        codes = [str(c.get("code")).strip() for c in coupon_lines if isinstance(c, dict) and c.get("code")]
        if codes:
            return max(float(order.get("discount_total") or 0), 0.0)
        return max(float(_woo_noncoupon_discount_total(order)), 0.0)
    except Exception:
        return 0.0


def _apply_noncoupon_woo_discount(inv, order: dict, *, woo_id: int) -> float:
    """Carry a coupon-less Woo discount onto the invoice.

    Without this the invoice is built from the ERP price list at full rate while
    the customer was charged less on the store — silent over-billing, with
    ``custom_promo_discount_mismatch`` reading 0 because nothing was ever passed
    for it to compare. Measured at 13,228 EGP across 18 production orders.

    Uses the same header-discount mechanism as the coupon path in jarz_pos
    (``apply_discount_on = "Grand Total"``), deliberately: the POS flow's
    ``set_missing_values()`` copies the POS Profile default and would silently
    flip a "Net Total" setting, leaving net_total/grand_total inconsistent.
    """
    discount = _woo_noncoupon_discount_total(order)
    if discount <= 0:
        return 0.0
    # No log line here on purpose: info() is below the servers' default log level
    # so it would never be seen, and an Error Log per discounted order would be
    # pure noise. The audit trail is on the invoice itself — custom_promo_woo_-
    # discount_total alongside discount_amount, both queryable.
    inv.custom_promo_woo_discount_total = discount
    inv.apply_discount_on = "Grand Total"
    inv.discount_amount = discount
    return discount


def _apply_address_change_to_submitted_invoice(
    inv,
    *,
    woo_id: int,
    billing_addr: str | None,
    shipping_addr: str | None,
    resolved_territory: str | None,
    previous_contact_hash: str = "",
) -> bool:
    """Re-point a submitted invoice at the Address that matches the current Woo order.

    ``ensure_customer_with_addresses`` has already resolved (and if necessary
    created) the Address records for the incoming payload, so by the time we get
    here the correct records exist — the invoice just still points at the old
    ones.

    Only the address *links* are touched. Territory is deliberately left alone:
    moving it would change delivery income on a submitted invoice, which is a GL
    reposting decision, not something an inbound webhook should make silently.
    When the territory does shift, the order is flagged for a human instead.

    Callers must have already excluded dispatched (OFD-locked) and terminal
    orders — re-addressing an order that is already on a rider's route is worse
    than leaving it alone.
    """
    desired_billing = billing_addr or shipping_addr
    desired_shipping = shipping_addr or billing_addr
    if not (desired_billing or desired_shipping):
        return False

    updates: dict[str, Any] = {}
    if desired_billing and str(inv.get("customer_address") or "") != str(desired_billing):
        updates["customer_address"] = desired_billing
    if desired_shipping and str(inv.get("shipping_address_name") or "") != str(desired_shipping):
        updates["shipping_address_name"] = desired_shipping
    if not updates:
        return False

    previous = {
        "customer_address": inv.get("customer_address"),
        "shipping_address_name": inv.get("shipping_address_name"),
    }
    try:
        for fieldname, value in updates.items():
            inv.db_set(fieldname, value, commit=False)
    except Exception:  # noqa: BLE001
        frappe.log_error(
            frappe.get_traceback(),
            f"Woo: failed re-pointing address on submitted invoice {inv.name}",
        )
        # The caller already stamped the NEW contact hash onto the Order Map
        # before reaching here, so leaving it would mark this order "in sync"
        # with the old address still on the invoice and no later poll would look
        # again. Roll it back to the previous value rather than blanking it:
        # old != new is what makes the next sweep retry, whereas a blank hash
        # reads as "we never knew what Woo had" and is deliberately a no-op.
        try:
            map_name = frappe.db.get_value("WooCommerce Order Map", {"woo_order_id": woo_id}, "name")
            if map_name:
                frappe.db.set_value(
                    "WooCommerce Order Map",
                    map_name,
                    "woo_contact_hash",
                    previous_contact_hash,
                    update_modified=False,
                )
        except Exception:  # noqa: BLE001
            pass
        return False

    create_sync_log_entry(
        "InboundAddressUpdate",
        "Success",
        (
            f"woo_address_changed: {inv.name} re-pointed "
            f"{previous} -> {updates} from Woo order {woo_id}"
        ),
        woo_order_id=woo_id,
    )

    invoice_territory = str(inv.get("territory") or "").strip()
    if resolved_territory and invoice_territory and resolved_territory != invoice_territory:
        _flag_order_map_for_manual_review(
            woo_id=woo_id,
            invoice_name=inv.name,
            reason=(
                f"Woo address changed and now resolves to territory "
                f"{resolved_territory!r}, but the submitted invoice is "
                f"{invoice_territory!r}. Delivery income was NOT recomputed — "
                f"review whether this order needs an amendment."
            ),
        )
    return True


def _flag_order_map_for_manual_review(*, woo_id: int, invoice_name: str, reason: str) -> None:
    """Set needs_manual_review on the WooCommerce Order Map row for this order."""
    try:
        map_name = frappe.db.get_value("WooCommerce Order Map", {"woo_order_id": woo_id}, "name")
        if map_name:
            frappe.db.set_value(
                "WooCommerce Order Map",
                map_name,
                {
                    "needs_manual_review": 1,
                    "manual_review_reason": reason,
                    "manual_review_logged_on": frappe.utils.now_datetime(),
                },
                update_modified=False,
            )
    except Exception:
        frappe.log_error(
            frappe.get_traceback(),
            f"_flag_order_map_for_manual_review failed for woo_id={woo_id}",
        )


def _inbound_order_notes_enabled(settings: Any) -> bool:
    """Whether Woo order notes should be materialised into ERPNext.

    Reads ``enable_inbound_order_notes`` from WooCommerce Settings when that field
    exists. It does not exist yet — this app cannot add it from here — so a
    missing field means None, which is treated as ON. A field that is present and
    explicitly 0 turns it off, which is the whole point of reading it.
    """
    value = getattr(settings, "enable_inbound_order_notes", None)
    if value is None:
        return True
    return bool(_safe_int(value, 0))


def _woo_note_is_ours(body: str) -> bool:
    """True when this Woo note is one WE posted, and must not be pulled back in.

    ``outbound_sync.sync_invoice_note`` signs everything it pushes, but in two
    shapes depending on whether the note had an author — see
    :data:`POS_OUTBOUND_NOTE_SIGNATURE_NO_AUTHOR`. Both are checked. Without
    this the two lanes would echo: our own POS note would come back as a Woo
    note, be materialised as a new Jarz Invoice Note, and — but for the outbound
    suppression on insert — be pushed out again.
    """
    text = str(body or "")
    return (
        POS_OUTBOUND_NOTE_SIGNATURE in text
        or POS_OUTBOUND_NOTE_SIGNATURE_NO_AUTHOR in text
        or POS_OUTBOUND_NOTE_PREFIX in text
        or WOO_ORDER_NOTE_MARKER in text
    )


def _invoice_note_doctype_available() -> bool:
    try:
        return bool(frappe.db.exists("DocType", _INVOICE_NOTE_DOCTYPE))
    except Exception:  # noqa: BLE001
        return False


def _clean_invoice_note_text(value: Any) -> str:
    """The normalisation ``JarzInvoiceNote.validate`` applies before saving."""
    raw = str(value or "").replace("\r\n", "\n").replace("\r", "\n")
    return "\n".join(line.rstrip() for line in raw.split("\n")).strip()


def _invoice_has_note_text(invoice_name: str, body: str, *, marker: str) -> bool:
    """True when the invoice already holds a note with exactly this text.

    Compared in Python, not with SQL ``=``: the column collation ignores case and
    a customer's edit may differ only in that. A legacy row's digest is dropped
    before comparing, so it still counts as the same note.
    """
    target = _clean_invoice_note_text(body)
    rows = frappe.get_all(
        _INVOICE_NOTE_DOCTYPE,
        filters={"sales_invoice": invoice_name, "note": ["like", f"%{marker}%"]},
        pluck="note",
        limit=500,
    )
    return any(
        _LEGACY_CUSTOMER_NOTE_DIGEST.sub(r"\1", _clean_invoice_note_text(row)) == target
        for row in rows
    )


def _materialize_invoice_note(
    invoice_name: str,
    body: str,
    *,
    marker: str,
    author: str | None = None,
    match_full_text: bool = False,
) -> bool:
    """Create one Jarz Invoice Note, idempotently. Returns True when inserted.

    Idempotency is keyed on ``marker`` — the Woo note id embedded in the stored
    text. There is no field on that DocType to hold a Woo id and this app must
    not add one to another app's DocType, so the key lives in the note body where
    it is also human-readable. A customer note has no id: with
    ``match_full_text`` the key is the whole body instead.
    """
    try:
        if match_full_text:
            if _invoice_has_note_text(invoice_name, body, marker=marker):
                return False
        elif frappe.db.exists(
            _INVOICE_NOTE_DOCTYPE,
            {"sales_invoice": invoice_name, "note": ["like", f"%{marker}%"]},
        ):
            return False
    except Exception:  # noqa: BLE001
        frappe.log_error(
            frappe.get_traceback(),
            f"Woo: invoice-note dedupe check failed for {invoice_name}",
        )
        return False  # never risk duplicating on a failed check

    values = {
        "doctype": _INVOICE_NOTE_DOCTYPE,
        "sales_invoice": invoice_name,
        "note": body,
    }
    try:
        meta = frappe.get_meta(_INVOICE_NOTE_DOCTYPE)
        if meta.get_field("added_by_full_name"):
            values["added_by_full_name"] = (author or "WooCommerce")[:140]
    except Exception:  # noqa: BLE001
        pass

    try:
        doc = frappe.get_doc(values)
        # Belt and braces against the echo loop: process_order_phase1 already
        # sets the global flag, but this doc-level flag is what
        # outbound_sync._is_outbound_suppressed checks first and it survives any
        # caller that forgot the global one.
        doc.flags.ignore_woo_outbound = True
        doc.insert(ignore_permissions=True)
        return True
    except Exception:  # noqa: BLE001
        # Degrade, but never silently: the DocType belongs to jarz_pos and may
        # have mandatory fields this app does not know about.
        _log_throttled_error(
            key="invoice_note_insert_failed",
            title="Woo: could not materialise a WooCommerce note",
            message=frappe.get_traceback(),
        )
        return False


def sync_woo_order_notes(
    order: dict,
    invoice_name: str,
    *,
    settings: Any,
    client: "WooClient | None" = None,
) -> dict[str, Any]:
    """Pull an order's WooCommerce notes and mirror them onto the Sales Invoice.

    Normally reached through :func:`sync_woo_order_notes_job`, which the inbound
    entry points queue after commit; callable directly for a manual repair.

    ``customer_note`` was only ever read on the CREATE path (straight into
    ``remarks``), so anything the customer or a shop manager added afterwards —
    "leave it with the doorman", "call before you arrive" — existed only on the
    website and never reached the people doing the delivery.

    Rules:

    * idempotent, keyed on the Woo note id, so re-polling an order never
      duplicates a note;
    * notes this integration pushed OUT are skipped (see :func:`_woo_note_is_ours`);
    * WooCommerce's own "system" notes (status-change logs) are skipped — ERPNext
      already knows the status and they would drown the real messages;
    * the ``customer_note`` is materialised too, once per distinct text — the
      create-time note and every later edit;
    * degrades quietly-but-logged when jarz_pos (and therefore the DocType) is not
      installed.
    """
    result: dict[str, Any] = {"status": "skipped", "created": 0, "examined": 0}
    woo_order_id = order.get("id")
    if not invoice_name or not woo_order_id:
        result["reason"] = "no_invoice"
        return result
    if not _inbound_order_notes_enabled(settings):
        result["reason"] = "disabled"
        return result
    if not _invoice_note_doctype_available():
        # jarz_pos not installed on this bench. Nothing is broken; say so once.
        _log_throttled_error(
            key="invoice_note_doctype_missing",
            title="Woo: Jarz Invoice Note DocType is absent — order notes not mirrored",
            message={
                "event": "woo_invoice_note_doctype_missing",
                "doctype": _INVOICE_NOTE_DOCTYPE,
            },
            ttl_seconds=86400,
        )
        result["reason"] = "doctype_missing"
        return result

    if client is None:
        try:
            client = WooClient(
                base_url=settings.base_url,
                consumer_key=settings.consumer_key,
                consumer_secret=settings.get_password("consumer_secret"),
            )
        except Exception:  # noqa: BLE001
            result["reason"] = "no_client"
            return result

    try:
        notes = client.get(f"orders/{woo_order_id}/notes") or []
    except WooTransientError:
        # Store hiccup — the next poll of this order tries again.
        result["reason"] = "transient"
        return result
    except WooAPIError as exc:
        _log_throttled_error(
            key=f"order_notes_fetch::{getattr(exc, 'status_code', 0)}",
            title="Woo: could not fetch order notes",
            message={
                "event": "woo_order_notes_fetch_failed",
                "woo_order_id": woo_order_id,
                "status_code": getattr(exc, "status_code", None),
                "message": str(exc)[:300],
            },
        )
        result["reason"] = "fetch_failed"
        return result

    created = 0
    for note in notes if isinstance(notes, list) else []:
        if not isinstance(note, dict):
            continue
        result["examined"] += 1
        body = str(note.get("note") or "").strip()
        if not body or _woo_note_is_ours(body):
            continue
        if str(note.get("author") or "").strip().lower() in WOO_SYSTEM_NOTE_AUTHORS:
            continue
        note_id = str(note.get("id") or "").strip()
        if not note_id:
            continue
        marker = f"{WOO_ORDER_NOTE_MARKER}{note_id}"
        # Bounded so a pathological note cannot blow past the field's width.
        stored = f"{body[:900]}\n\n{marker}"
        if _materialize_invoice_note(
            invoice_name, stored, marker=marker, author=str(note.get("author") or "").strip() or None
        ):
            created += 1

    created += _materialize_changed_customer_note(order, invoice_name)

    result["status"] = "synced"
    result["created"] = created
    return result


def sync_woo_order_notes_job(woo_order_id: Any, invoice_name: str, customer_note: str = "") -> dict[str, Any]:
    """Background entry point for :func:`sync_woo_order_notes`.

    Only the two fields the note sync actually needs are carried across the
    queue, so the job payload stays small and cannot go stale in an interesting
    way: the notes themselves are re-fetched from Woo when the job runs.
    """
    settings = frappe.get_single("WooCommerce Settings")
    return sync_woo_order_notes(
        {"id": woo_order_id, "customer_note": customer_note},
        invoice_name,
        settings=settings,
    )


def enqueue_woo_order_note_sync(order: dict, invoice_name: str, *, settings: Any) -> bool:
    """Queue the Woo note pull instead of doing it inline.

    Enqueued, not inline, for three reasons: it is an extra HTTP round trip that
    has no business being inside the order-creation transaction; a store hiccup
    must not be able to fail or roll back an invoice that is otherwise perfectly
    good; and ``enqueue_after_commit`` guarantees the job only runs once the
    invoice and the Order Map row are actually committed and visible to it.

    Returns True when a job was queued. Never raises — this is an enrichment.
    """
    woo_order_id = (order or {}).get("id")
    if not invoice_name or not woo_order_id:
        return False
    if not _inbound_order_notes_enabled(settings):
        return False

    try:
        frappe.enqueue(
            "jarz_woocommerce_integration.services.order_sync.sync_woo_order_notes_job",
            queue="short",
            timeout=120,
            enqueue_after_commit=True,
            woo_order_id=woo_order_id,
            invoice_name=invoice_name,
            customer_note=str((order or {}).get("customer_note") or ""),
        )
        return True
    except Exception:  # noqa: BLE001
        try:
            frappe.log_error(
                frappe.get_traceback(),
                f"Woo: could not queue the note sync for {invoice_name}",
            )
        except Exception:  # noqa: BLE001
            pass  # logging the logging failure is not worth taking a sync down
        return False


def _materialize_changed_customer_note(order: dict, invoice_name: str) -> int:
    """Mirror the order's current ``customer_note`` as a Jarz Invoice Note.

    The checkout note is copied into ``remarks`` on CREATE too, but the POS app
    never shows ``remarks`` — only note rows reach the people fulfilling the
    order. So every note becomes a row, the create-time one included, and an
    edit made on the website later becomes a further row with the new text.
    Keyed on the full text, so re-polling the same note is a no-op and only a
    genuinely different note adds a row. The invoice itself is never touched
    (no GL, no re-save).
    """
    customer_note = str(order.get("customer_note") or "").strip()
    if not customer_note:
        return 0

    stored = f"{customer_note[:900]}\n\n{WOO_CUSTOMER_NOTE_MARKER}"
    return (
        1
        if _materialize_invoice_note(
            invoice_name,
            stored,
            marker=WOO_CUSTOMER_NOTE_MARKER,
            author="WooCommerce",
            match_full_text=True,
        )
        else 0
    )


def _mirror_customer_note_on_unchanged_order(order: dict, invoice_name: str | None, *, settings: Any) -> int:
    """Catch a customer-note edit on an order the sync otherwise considers unchanged.

    ``customer_note`` is not part of the order hash, so a note added or edited
    on the website lands on the "unchanged" fast path, which never queues the
    note sync. This is a local check only (no Woo call): one dedupe lookup when
    the order carries a note, nothing at all when it does not. Never raises.
    """
    if not invoice_name or not str((order or {}).get("customer_note") or "").strip():
        return 0
    try:
        if not _inbound_order_notes_enabled(settings) or not _invoice_note_doctype_available():
            return 0
        return _materialize_changed_customer_note(order, invoice_name)
    except Exception:  # noqa: BLE001
        _log_throttled_error(
            key="customer_note_unchanged_path_failed",
            title="Woo: could not mirror an edited customer note",
            message=frappe.get_traceback(),
        )
        return 0


def _check_and_repair_submitted_invoice_drift(inv, woo_id, territory_name=None, pos_profile=None, default_warehouse=None):
    """Check if a submitted Sales Invoice has item warehouses that don't match the resolved
    POS Profile's warehouse. If drift is detected: log it loudly, and optionally repair
    (controlled by WooCommerce Settings.auto_repair_drift flag, default OFF)."""
    if not pos_profile or not default_warehouse:
        return

    try:
        item_rows = frappe.get_all(
            "Sales Invoice Item",
            filters={"parent": inv.name},
            fields=["name", "warehouse", "item_code"],
        )
        drifted = [r for r in item_rows if r.get("warehouse") != default_warehouse]
        if not drifted:
            return

        # Drift detected — log it
        drift_detail = [{"row": r["name"], "item": r["item_code"], "has_wh": r["warehouse"], "want_wh": default_warehouse} for r in drifted]
        create_sync_log_entry(
            "DriftDetected",
            "Warning",
            frappe.as_json({
                "invoice": inv.name,
                "pos_profile": pos_profile,
                "target_warehouse": default_warehouse,
                "drifted_rows": len(drifted),
                "detail": drift_detail,
            }),
            woo_order_id=woo_id,
        )
        frappe.log_error(
            title=f"Woo: warehouse drift on submitted invoice {inv.name}",
            message=frappe.as_json({
                "woo_order_id": woo_id,
                "invoice": inv.name,
                "territory": territory_name,
                "pos_profile": pos_profile,
                "target_warehouse": default_warehouse,
                "drifted_rows": drift_detail,
            })
        )

        # Auto-repair if enabled and safe (no Delivery Notes)
        try:
            settings = frappe.get_single("WooCommerce Settings")
            auto_repair = getattr(settings, "auto_repair_drift", None)
        except Exception:
            auto_repair = None

        if not auto_repair:
            return

        # Safety: abort if any Delivery Note references this invoice
        if frappe.db.exists("Delivery Note Item", {"against_sales_invoice": inv.name}):
            frappe.log_error(
                title=f"Woo: drift auto-repair blocked — Delivery Note exists for {inv.name}",
                message=f"woo_order={woo_id}"
            )
            return

        # Repair all drifted rows
        for r in drifted:
            frappe.db.set_value("Sales Invoice Item", r["name"], "warehouse", default_warehouse, update_modified=False)
        frappe.db.set_value("Sales Invoice", inv.name, "set_warehouse", default_warehouse, update_modified=False)
        frappe.db.commit()
        create_sync_log_entry(
            "DriftRepaired",
            "Success",
            frappe.as_json({
                "invoice": inv.name,
                "repaired_rows": len(drifted),
                "warehouse": default_warehouse,
            }),
            woo_order_id=woo_id,
        )
    except Exception as e:
        try:
            frappe.log_error(title=f"Woo: drift check failed for {inv.name}", message=str(e))
        except Exception:
            pass


def _neutralize_is_pos_before_document_write(inv) -> None:
    """Clear an in-memory ``is_pos`` before this module saves or submits a doc.

    ``is_pos`` is stamped by DIRECT DB WRITE after the document is persisted (see
    :func:`_ensure_invoice_is_pos_flag`) and must never travel through ERPNext's
    validation on this lane:

    * ``Sales Invoice.on_submit`` calls ``validate_pos_paid_amount()``, which
      throws "At least one mode of payment is required for POS invoice." for any
      ``is_pos`` invoice with no ``payments`` rows and a positive grand total.
      Woo invoices are submitted UNPAID by design — payment, when it exists, is a
      separate Payment Entry — so this would break every inbound order.
    * ``set_pos_fields()`` fires during validate whenever ``is_pos`` is set and
      rewrites ``selling_price_list`` (and tax category, cost center, ...) from
      the POS Profile / customer defaults, silently re-pointing pricing that this
      module resolved deliberately a few lines earlier.

    A document loaded from a row this app has already stamped carries is_pos = 1,
    which is exactly how that landmine would arrive. Clearing it costs nothing:
    the caller writes the flag straight back afterwards.

    DRAFTS ONLY. On a submitted document the in-memory value is compared with the
    stored one by ``validate_update_after_submit``, so clearing it there would
    turn a harmless flag into "Not allowed to change is_pos after submission" —
    trading one breakage for another.
    """
    try:
        if int(getattr(inv, "docstatus", 0) or 0) != 0:
            return
        if not int(getattr(inv, "is_pos", 0) or 0):
            return
        if inv.get("payments") or []:
            return  # a genuine POS invoice with payment rows — leave it alone
        inv.is_pos = 0
    except Exception:  # noqa: BLE001
        # A guard must never be the reason a save fails.
        pass


def _ensure_invoice_is_pos_flag(invoice_name: str, *, woo_order_id: Any = None) -> bool:
    """Force ``is_pos = 1`` on a persisted Woo invoice. Direct DB write only.

    Every Sales Invoice is meant to end up as a POS invoice — that is what the
    POS kanban, the branch reports and the shift reconciliation all assume. The
    543 invoices sitting at ``is_pos = 0`` are exactly the ones that ended up
    with no ``pos_profile``: empirically the two are 1:1, so guaranteeing a
    profile is both necessary and sufficient.

    ``update_modified=False`` and no reload: these documents are submitted and
    carry GL entries, and ``is_pos`` participates in no ledger. Re-saving or
    re-submitting them to flip a flag would be reckless.

    Returns True when the row ends up at ``is_pos = 1``.
    """
    if not invoice_name:
        return False
    try:
        row = frappe.db.get_value(
            "Sales Invoice", invoice_name, ["is_pos", "pos_profile"], as_dict=True
        )
    except Exception:  # noqa: BLE001
        return False
    if not row:
        return False
    if int(row.get("is_pos") or 0) == 1:
        return True

    pos_profile = str(row.get("pos_profile") or "").strip()
    if not pos_profile:
        # Deliberately loud: with no profile ERPNext has no branch for this
        # invoice, and setting is_pos anyway would only hide that.
        _log_throttled_error(
            key=f"is_pos_without_profile::{invoice_name}",
            title="Woo: cannot set is_pos — invoice has no POS Profile",
            message={
                "event": "woo_is_pos_skipped_no_profile",
                "invoice": invoice_name,
                "woo_order_id": woo_order_id,
            },
        )
        return False

    try:
        frappe.db.set_value("Sales Invoice", invoice_name, "is_pos", 1, update_modified=False)
    except Exception:  # noqa: BLE001
        frappe.log_error(
            frappe.get_traceback(),
            f"Woo: failed setting is_pos on {invoice_name}",
        )
        return False
    return True


def _apply_invoice_pos_profile(inv, pos_profile: str | None, *, submitted: bool) -> None:
    if not pos_profile:
        return

    if submitted:
        inv.db_set("pos_profile", pos_profile, commit=False)
        try:
            inv.db_set("custom_kanban_profile", pos_profile, commit=False)
        except Exception:
            pass
        try:
            inv.db_set("is_pos", 1, commit=False)
        except Exception:
            pass
        return

    inv.pos_profile = pos_profile
    try:
        inv.custom_kanban_profile = pos_profile
    except Exception:
        pass


def _get_invoice_accounting_flags(invoice_name: str) -> tuple[bool, bool]:
    has_payment_ledger = bool(
        frappe.db.exists("Payment Ledger Entry", {"voucher_no": invoice_name, "delinked": 0})
    )
    has_gl_entries = bool(
        frappe.db.exists("GL Entry", {"voucher_no": invoice_name, "is_cancelled": 0})
    )
    return has_payment_ledger, has_gl_entries


def _ensure_submitted_invoice_accounting(inv) -> None:
    has_payment_ledger, has_gl_entries = _get_invoice_accounting_flags(inv.name)
    if has_payment_ledger and has_gl_entries:
        return

    try:
        inv.flags.ignore_permissions = True
        inv.make_gl_entries()
    except Exception:
        frappe.log_error(
            f"GL repair failed for {inv.name} after submit (gl={int(has_gl_entries)}, ple={int(has_payment_ledger)})",
            "GL Entry Repair Error",
        )

    has_payment_ledger, has_gl_entries = _get_invoice_accounting_flags(inv.name)
    if has_payment_ledger and has_gl_entries:
        return

    frappe.throw(
        f"Sales Invoice {inv.name} submit completed without required accounting entries "
        f"(gl={int(has_gl_entries)}, ple={int(has_payment_ledger)})."
    )


def _submit_invoice_with_accounting_guards(inv, pos_profile: str | None = None) -> None:
    # is_pos must not be set while ERPNext validates the submit — see
    # _neutralize_is_pos_before_document_write. _apply_invoice_pos_profile writes
    # it straight back afterwards, by db_set, once the document is persisted.
    _neutralize_is_pos_before_document_write(inv)
    inv.submit()
    _ensure_submitted_invoice_accounting(inv)
    _apply_invoice_pos_profile(inv, pos_profile, submitted=True)


def _resolve_paid_to_account(payment_method: str | None, company: str, cache: "MigrationCache | None" = None) -> str | None:
    """Return the paid-to account for a mapped Woo payment method."""
    pm = (payment_method or "").strip()
    if not pm:
        return None
    # Fast path: use pre-loaded accounts from cache
    if cache and cache.company_accounts:
        return cache.company_accounts.get(pm)
    if pm == "Cash":
        return frappe.db.get_value("Company", company, "default_cash_account")
    if pm == "Instapay":
        return frappe.db.get_value("Company", company, "default_bank_account")
    if pm == "Mobile Wallet":
        account = frappe.db.get_value(
            "Mode of Payment Account",
            {"parent": "Mobile Wallet", "company": company},
            "default_account",
        )
        return account or frappe.db.get_value("Company", company, "default_bank_account")
    if pm in ("Kashier Card", "Kashier Wallet"):
        return frappe.db.get_value("Company", company, "custom_kashier_account")
    return None


def _create_payment_entry(invoice_name: str, payment_method: str | None, posting_date: str | None = None, cache: "MigrationCache | None" = None) -> str | None:
    """Create a Payment Entry for the invoice's current outstanding amount."""
    try:
        frappe.set_user("Administrator")
        inv = frappe.get_doc("Sales Invoice", invoice_name)
        company = inv.company

        # Use the current outstanding amount so reruns top up partial payments
        # instead of duplicating the original Woo total.
        pay_amount = float(inv.outstanding_amount or inv.grand_total or 0)
        if pay_amount <= 0:
            return None

        paid_to = _resolve_paid_to_account(payment_method, company, cache=cache)
        if not paid_to:
            frappe.log_error(
                f"No paid-to account resolved for payment_method={payment_method}, company={company}",
                "Payment Entry Creation Failed",
            )
            return None

        if cache and cache.company_accounts:
            paid_from = cache.company_accounts.get("default_receivable_account")
        else:
            paid_from = frappe.db.get_value("Company", company, "default_receivable_account")
        if not paid_from:
            frappe.log_error(
                f"No default_receivable_account for company={company}",
                "Payment Entry Creation Failed",
            )
            return None

        pe_date = posting_date or frappe.utils.today()
        pe = frappe.get_doc({
            "doctype": "Payment Entry",
            "payment_type": "Receive",
            "posting_date": pe_date,
            "company": company,
            "party_type": "Customer",
            "party": inv.customer,
            "paid_from": paid_from,
            "paid_to": paid_to,
            "paid_amount": pay_amount,
            "received_amount": pay_amount,
            "reference_no": f"WOO-{invoice_name}",
            "reference_date": pe_date,
            "references": [{
                "reference_doctype": "Sales Invoice",
                "reference_name": invoice_name,
                "allocated_amount": pay_amount,
            }]
        })
        pe.insert(ignore_permissions=True)
        pe.submit()

        return pe.name
    except Exception as e:
        frappe.log_error(
            f"Failed to create payment entry for {invoice_name} (method={payment_method}): {str(e)}",
            "Payment Entry Creation Error",
        )
        return None


def _maybe_create_payment_entry_for_invoice(
    inv,
    order: dict[str, Any],
    status_map: dict[str, Any],
    custom_payment_method: str | None,
    woo_payment_method: str | None,
    is_historical: bool = False,
    cache: "MigrationCache | None" = None,
    skip_payment_entry: bool = False,
) -> None:
    if not inv or inv.docstatus != 1 or skip_payment_entry:
        return

    woo_status = order.get("status")
    woo_id = order.get("id")
    should_be_paid = _should_treat_inbound_order_as_paid(
        woo_status,
        custom_payment_method,
        status_map=status_map,
        is_historical=is_historical,
    )
    if not should_be_paid:
        return

    if not custom_payment_method:
        frappe.log_error(
            f"Paid Woo invoice {inv.name} has no mapped payment method (woo_method={woo_payment_method})",
            "Payment Entry Mapping Missing",
        )
        try:
            frappe.get_doc("Sales Invoice", inv.name).add_comment(
                "Comment",
                f"⚠ No mapped payment method for WooCommerce order {woo_id} (woo_method={woo_payment_method})",
            )
        except Exception:
            pass
        return

    already_paid = frappe.db.exists(
        "Payment Entry Reference",
        {"reference_doctype": "Sales Invoice", "reference_name": inv.name},
    )
    if already_paid:
        return

    try:
        pe_posting_date = _resolve_posting_date(order, is_historical)
        payment_entry = _create_payment_entry(
            inv.name,
            custom_payment_method,
            posting_date=pe_posting_date,
            cache=cache,
        )
        if payment_entry:
            frappe.logger().info(
                {
                    "event": "payment_entry_created",
                    "invoice": inv.name,
                    "payment_entry": payment_entry,
                    "method": custom_payment_method,
                }
            )
    except Exception as pe_error:
        frappe.log_error(
            f"Failed to create payment for {inv.name}: {str(pe_error)}",
            "Payment Entry Creation Error",
        )
        try:
            frappe.get_doc("Sales Invoice", inv.name).add_comment(
                "Comment",
                f"⚠ Payment Entry creation failed for WooCommerce order {woo_id}: {pe_error}",
            )
        except Exception:
            pass


def _release_order_locks(lock, db_lock_key: str, db_lock_acquired: bool) -> None:
    """Drop both per-order locks. Safe to call twice — a double release is a no-op."""
    if lock:
        try:
            lock.release()
        except Exception:  # noqa: BLE001 - already expired, or held by nobody
            pass
    if db_lock_acquired:
        try:
            frappe.db.sql("SELECT RELEASE_LOCK(%s)", (db_lock_key,))
        except Exception:  # noqa: BLE001
            pass


def _order_unchanged_since_last_sync(
    order: dict,
    existing_map: dict | None,
    *,
    link_field: str,
    order_hash: str,
    contact_snapshot: dict,
    territory_snapshot: dict,
) -> bool:
    """True when the last sync already wrote exactly this order.

    Hash match + valid invoice link AND the linked Sales Invoice already in the
    target state. If the target state is cancellation (docstatus=2) but the
    linked SI is still active, this is False so the caller goes on to cancel it.
    """
    if not (existing_map and existing_map.get("hash") == order_hash and existing_map.get(link_field)):
        return False
    linked_docstatus = frappe.db.get_value("Sales Invoice", existing_map[link_field], "docstatus")
    if linked_docstatus is None or int(linked_docstatus) == 2:
        return False
    target_docstatus = _map_status(order.get("status")).get("docstatus", 0)
    contact_hash_matches = (
        str(existing_map.get("woo_contact_hash") or "")
        == str(contact_snapshot.get("woo_contact_hash") or "")
    )
    territory_hash_matches = (
        str(existing_map.get("woo_territory_hash") or "")
        == str(territory_snapshot.get("woo_territory_hash") or "")
    )
    return (
        int(linked_docstatus) == int(target_docstatus)
        and target_docstatus != 2
        and contact_hash_matches
        and territory_hash_matches
    )


def _apply_invoice_pin_snapshot_safely(order: dict, invoice_name: str | None, *, woo_id: Any = None) -> bool:
    """Freeze this order's delivery pin onto its invoice. Never raises."""
    if not invoice_name:
        return False
    try:
        return bool(_geo_passthrough.apply_invoice_pin_snapshot(order, invoice_name))
    except Exception as exc:  # noqa: BLE001 - geo is never worth an order
        try:
            frappe.logger("jarz_woocommerce.geo").warning({
                "event": "woo_delivery_pin_snapshot_call_failed",
                "woo_order_id": woo_id,
                "invoice": invoice_name,
                "error": str(exc),
            })
        except Exception:  # noqa: BLE001
            pass
        return False


def _refresh_linked_invoice_pins(order: dict, invoice_name: str | None, *, woo_id: Any = None) -> dict:
    """Unchanged-branch pin refresh (snapshot + Address on a real edit). Never raises."""
    if not invoice_name:
        return {"snapshot_written": False, "address_refreshed": False}
    try:
        return _geo_passthrough.refresh_invoice_pins(order, invoice_name)
    except Exception as exc:  # noqa: BLE001
        try:
            frappe.logger("jarz_woocommerce.geo").warning({
                "event": "woo_invoice_pin_refresh_call_failed",
                "woo_order_id": woo_id,
                "invoice": invoice_name,
                "error": str(exc),
            })
        except Exception:  # noqa: BLE001
            pass
        return {"snapshot_written": False, "address_refreshed": False}


def _polled_order_is_unchanged(order: dict, *, territory_state_cache: dict | None = None) -> bool:
    """Cheap pre-check for the order poll: would processing this order be a no-op?

    Runs the same test ``process_order_phase1`` applies first, against the
    payload the list call already returned, so an order nobody changed costs a
    couple of indexed reads instead of a ledger event, an RQ job, a second Woo
    GET and a worker fork. On 2026-10-04 something on the store touched all
    ~11,700 orders in eight minutes; each touch minted a new event, and working
    through them exhausted the server's CPU credits for half a day.

    Any doubt returns False, which is the old behaviour (create the event).
    """
    try:
        woo_id = order.get("id")
        if not woo_id:
            return False
        link_field = "erpnext_sales_invoice"
        cols = frappe.db.get_table_columns("WooCommerce Order Map") or []
        if link_field not in cols and "sales_invoice" in cols:
            link_field = "sales_invoice"
        fields = ["name", link_field, "hash", "status"] + [
            f for f in ("woo_contact_hash", "woo_territory_hash") if f in cols
        ]
        existing_map = frappe.db.get_value("WooCommerce Order Map", {"woo_order_id": woo_id}, fields, as_dict=True)
        if not existing_map:
            return False
        if is_retired_duplicate_row(existing_map):
            # A retired duplicate is never processed, so an event for it is
            # pure churn (process_order_phase1 would only skip it again).
            return True
        unchanged = _order_unchanged_since_last_sync(
            order,
            existing_map,
            link_field=link_field,
            order_hash=_compute_order_hash(order),
            contact_snapshot=_extract_order_contact_snapshot(order),
            territory_snapshot=_extract_order_territory_snapshot(order, territory_state_cache=territory_state_cache),
        )
        if not unchanged:
            return False
        # The order hash deliberately excludes meta (it must not churn on Woo's
        # volatile meta), so a customer pin edited on Woo after the invoice
        # exists is invisible to it. One indexed read compares the pin with the
        # invoice's frozen snapshot; a difference lets the event through so
        # process_order_phase1's unchanged branch can refresh it. Returns False
        # (= "no difference") whenever the snapshot fields are missing, so this
        # can never requeue the same order on every poll.
        if _geo_passthrough.invoice_pin_snapshot_differs(order, existing_map.get(link_field)):
            return False
        return True
    except Exception:  # noqa: BLE001
        return False


def _unlock_order(result: dict, lock, db_lock_key: str, db_lock_acquired: bool) -> dict:
    """Release the per-order locks, then hand back *result*.

    ``process_order_phase1`` takes a Redis lock and a MySQL named lock near the
    top, but its ``finally`` sits on a ``try`` that opens several hundred lines
    later — so every early ``return`` before that point walked out still holding
    both. Thirteen of them did: ``unchanged``, ``already_mapped`` (x3),
    ``cleanup_failed``, ``no_address``, the three customer-error results,
    ``unmapped_items``, ``no_lines``, ``pending_payment`` and ``processing``.

    The Redis lock self-heals after its 120s TTL. The MySQL lock does NOT: it is
    held for the life of that worker's DB session, so an order first seen by
    worker A could be refused ``db_locked`` in worker B until A's connection
    closed. Neither ``locked`` nor ``db_locked`` is in
    ``pull_single_order_phase1``'s ``skipped_success_reasons``, so those calls
    also reported ``success=False`` and were counted as failures by
    ``cancellation_reconcile``.

    Wrapping the returns rather than re-indenting the whole body keeps the diff
    reviewable. Any early return added inside that window must be wrapped too.
    """
    _release_order_locks(lock, db_lock_key, db_lock_acquired)
    return result


def process_order_phase1(order: dict, settings, allow_update: bool = True, is_historical: bool = False, cache: "MigrationCache | None" = None, skip_payment_entry: bool = False, amended_from: "str | None" = None) -> dict:
    """Process a single Woo order into a Sales Invoice.

    Thin wrapper whose only job is to keep ``frappe.flags.ignore_woo_outbound``
    scoped to this call. ``_process_order_phase1`` raises the flag before the
    customer work and only lowers it in a ``finally`` that sits ~1000 lines
    later, so all nine early ``return _unlock_order(...)`` paths in between
    (``no_address``, the three customer errors, ``unmapped_items``,
    ``no_lines``, ``pending_payment``, ``already_mapped``, ``processing``)
    walked out with outbound suppression still ON. In a background worker that
    is permanent for the life of the job: every later Customer / Address /
    Sales Invoice save silently skips its WooCommerce push, with no error and
    no log (``outbound_sync.py`` reads the flag at 805-808, 1297 and 4917).

    Restoring the *previous* value rather than ``False`` also stops an inbound
    order from tearing down an outer suppression context — the same
    save-and-restore ``_bulk_repair_free_shipping`` (2496/2620) and
    ``customer_sync._suppress_woo_outbound`` already use.

    Args:
        order: WooCommerce order dict
        settings: WooCommerce Settings singleton
        allow_update: Whether to update existing invoices
        is_historical: True for historical migration (paid invoices), False for live orders (unpaid)
        cache: Optional MigrationCache for fast lookups during historical migration
        skip_payment_entry: When True, skip Payment Entry creation even for paid completed orders.
            Use with _run_full_historical_migration(defer_payment_entries=True) to defer PE creation
            to a separate batch pass via _batch_create_payment_entries().
    """
    previous_ignore_woo_outbound = getattr(frappe.flags, "ignore_woo_outbound", False)
    try:
        return _process_order_phase1(
            order,
            settings,
            allow_update=allow_update,
            is_historical=is_historical,
            cache=cache,
            skip_payment_entry=skip_payment_entry,
            amended_from=amended_from,
        )
    finally:
        frappe.flags.ignore_woo_outbound = previous_ignore_woo_outbound


def _process_order_phase1(order: dict, settings, allow_update: bool = True, is_historical: bool = False, cache: "MigrationCache | None" = None, skip_payment_entry: bool = False, amended_from: "str | None" = None) -> dict:
    """Process a single Woo order into a Sales Invoice.
    
    Args:
        order: WooCommerce order dict
        settings: WooCommerce Settings singleton
        allow_update: Whether to update existing invoices
        is_historical: True for historical migration (paid invoices), False for live orders (unpaid)
        cache: Optional MigrationCache for fast lookups during historical migration
        skip_payment_entry: When True, skip Payment Entry creation even for paid completed orders.
            Use with _run_full_historical_migration(defer_payment_entries=True) to defer PE creation
            to a separate batch pass via _batch_create_payment_entries().
    """
    woo_id = order.get("id")

    # Fast-skip via cache: if this order is already mapped to an invoice, skip immediately
    if cache and not allow_update and woo_id and int(woo_id) in cache.order_map_set:
        return {"status": "skipped", "reason": "already_mapped", "woo_order_id": woo_id}

    # Prevent duplicate work when webhook and poller race on the same order.
    # The Woo amendment job already holds stronger per-order/invoice locks, so
    # the replacement creation path must not re-enter the normal inbound locks.
    # Skip locks during historical migration (single worker, no races).
    lock = None
    db_lock_key = f"woo-order-{woo_id}"
    db_lock_acquired = False
    if not amended_from and not (is_historical and cache):
        try:
            lock = get_redis_conn().lock(f"woo-order-lock-{woo_id}", timeout=120, blocking_timeout=1)
            if not lock.acquire(blocking=False):
                return {"status": "skipped", "reason": "locked", "woo_order_id": woo_id}
        except Exception:
            lock = None

        # DB-level advisory lock as a second guard (handles multi-worker races)
        try:
            res = frappe.db.sql("SELECT GET_LOCK(%s, 2)", (db_lock_key,))
            db_lock_acquired = bool(res and res[0] and res[0][0] == 1)
            if not db_lock_acquired:
                # The Redis lock IS held at this point — releasing it here is the
                # whole reason this return is wrapped. Bailing out without it left
                # the order locked for the full 120s TTL on top of losing the race.
                return _unlock_order(
                    {"status": "skipped", "reason": "db_locked", "woo_order_id": woo_id},
                    lock, db_lock_key, db_lock_acquired,
                )
        except Exception:
            db_lock_acquired = False

    # Determine mapping link field name based on actual DB schema
    if cache:
        LINK_FIELD = cache.link_field
    else:
        LINK_FIELD = "erpnext_sales_invoice"
        try:
            cols = frappe.db.get_table_columns("WooCommerce Order Map") or []
            if LINK_FIELD not in cols and "sales_invoice" in cols:
                LINK_FIELD = "sales_invoice"
        except Exception:
            pass

    # Get existing mapping (robust to column name differences)
    existing_map = None
    try:
        existing_map = frappe.db.get_value(
            "WooCommerce Order Map",
            {"woo_order_id": woo_id},
            ["name", LINK_FIELD, "hash", "status"],
            as_dict=True,
        )
    except Exception:
        # Final fallback: only fetch name
        try:
            nm = frappe.db.get_value("WooCommerce Order Map", {"woo_order_id": woo_id}, "name")
            if nm:
                existing_map = {"name": nm, LINK_FIELD: None, "hash": None, "status": None}
        except Exception:
            existing_map = None

    # A retired duplicate (an extra Woo order a racing outbound push created for
    # an invoice that already has its real order) must never reach the code
    # below: it links the REAL invoice, so a cancel/trash of the duplicate would
    # cancel or relabel that invoice, and any write to the row would erase the
    # marker. Return before the unchanged check, the SI lookup and every write.
    if existing_map and is_retired_duplicate_row(existing_map):
        create_sync_log_entry(
            "InboundSkip",
            "Skipped",
            (
                f"{RETIRED_DUPLICATE_REASON}: Woo order {woo_id} is a retired duplicate "
                f"(Order Map {existing_map.get('name')}); it is not a real order and "
                f"is never applied to {existing_map.get(LINK_FIELD) or 'the linked invoice'}."
            ),
            woo_order_id=woo_id,
        )
        return _unlock_order(
            {
                "status": "skipped",
                "reason": RETIRED_DUPLICATE_REASON,
                "success": True,
                "woo_order_id": woo_id,
                "order_map": existing_map.get("name"),
            },
            lock, db_lock_key, db_lock_acquired,
        )

    order_hash = _compute_order_hash(order)
    contact_snapshot = _extract_order_contact_snapshot(order)
    territory_snapshot = _extract_order_territory_snapshot(
        order,
        territory_state_cache=cache.territory_state_cache if cache else None,
    )
    for snapshot_field in ("woo_contact_hash", "woo_territory_hash"):
        if existing_map is not None and snapshot_field not in existing_map:
            try:
                existing_map[snapshot_field] = frappe.db.get_value(
                    "WooCommerce Order Map",
                    {"woo_order_id": woo_id},
                    snapshot_field,
                )
            except Exception:
                existing_map[snapshot_field] = None

    if _order_unchanged_since_last_sync(
        order,
        existing_map,
        link_field=LINK_FIELD,
        order_hash=order_hash,
        contact_snapshot=contact_snapshot,
        territory_snapshot=territory_snapshot,
    ):
        # A pin edited on Woo does not move the order hash (meta is excluded on
        # purpose), so this is where it lands. Refresh the invoice's frozen pin
        # snapshot and, when the pin genuinely moved, the Address. Geo-only DB
        # writes: no hooks, no outbound push. Never raises.
        _refresh_linked_invoice_pins(order, (existing_map or {}).get(LINK_FIELD), woo_id=woo_id)
        # Same story for the customer note: it is outside the hash too.
        if not is_historical:
            _mirror_customer_note_on_unchanged_order(
                order, (existing_map or {}).get(LINK_FIELD), settings=settings
            )
        return _unlock_order({"status": "skipped", "reason": "unchanged", "woo_order_id": woo_id}, lock, db_lock_key, db_lock_acquired)

    # Hard idempotency: if a live Sales Invoice already exists with this woo_order_id, use it.
    # Only consider submitted (docstatus=1) or draft (docstatus=0) invoices — never cancelled.
    # Previously this filter used ["!=", 2] which caused a new SI to be created after every
    # cancellation while the cancelled ghost persisted, generating duplicate SIs over time.
    linked_invoice_name = None
    duplicate_invoices = []
    try:
        si_list = frappe.get_all(
            "Sales Invoice",
            filters={"woo_order_id": woo_id, "docstatus": ["in", [0, 1]]},
            fields=["name", "creation"],
            order_by="creation desc",
            page_length=5,
        )
        if si_list:
            linked_invoice_name = si_list[0]["name"]
            if len(si_list) > 1:
                duplicate_invoices = [x["name"] for x in si_list[1:]]
    except Exception:
        pass

    # Reconcile mapping to found invoice if mapping is missing or points elsewhere.
    # Persist the recovered link so future re-runs and outbound guards see the
    # order as inbound even when the invoice existed before the map row.
    if linked_invoice_name:
        if not existing_map or not existing_map.get(LINK_FIELD):
            map_values = {
                "woo_order_id": woo_id,
                "woo_order_number": order.get("number"),
                LINK_FIELD: linked_invoice_name,
                "status": order.get("status"),
                "currency": order.get("currency"),
                "total": order.get("total"),
                "payment_method": order.get("payment_method"),
                "synced_on": frappe.utils.now_datetime(),
                "hash": order_hash,
            }
            map_values.update(
                _build_order_map_snapshot_values(
                    order,
                    contact_snapshot,
                    link_field=LINK_FIELD,
                    invoice_name=linked_invoice_name,
                    order_hash=order_hash,
                    territory_snapshot=territory_snapshot,
                )
            )
            try:
                if existing_map and existing_map.get("name"):
                    map_doc = frappe.get_doc("WooCommerce Order Map", existing_map["name"])
                    map_doc.update(map_values)
                    map_doc.save(ignore_permissions=True)
                else:
                    map_doc = frappe.get_doc({"doctype": "WooCommerce Order Map", **map_values})
                    map_doc.insert(ignore_permissions=True)
                existing_map = {
                    "name": map_doc.name,
                    LINK_FIELD: linked_invoice_name,
                    "hash": order_hash,
                    "status": order.get("status"),
                    "woo_contact_hash": contact_snapshot.get("woo_contact_hash"),
                    "woo_territory_hash": territory_snapshot.get("woo_territory_hash"),
                }
            except Exception:
                if not existing_map:
                    existing_map = {
                        "name": None,
                        LINK_FIELD: linked_invoice_name,
                        "hash": order_hash,
                        "status": order.get("status"),
                        "woo_contact_hash": contact_snapshot.get("woo_contact_hash"),
                        "woo_territory_hash": territory_snapshot.get("woo_territory_hash"),
                    }
                else:
                    existing_map[LINK_FIELD] = linked_invoice_name
                    existing_map["hash"] = order_hash
                    existing_map["status"] = order.get("status")
                    existing_map["woo_contact_hash"] = contact_snapshot.get("woo_contact_hash")
                    existing_map["woo_territory_hash"] = territory_snapshot.get("woo_territory_hash")

    # An order the POS created for a live invoice that does not (yet) record it
    # must never be imported as a second invoice. That is exactly the state a
    # create left in when its reply was lost: outbound returns "in doubt" and
    # its retry adopts the order by this same meta (outbound_sync
    # `_find_store_order_for_invoice`). Importing it first would book the sale
    # twice and leave the two invoices fighting over one Order Map row.
    if not linked_invoice_name and not (existing_map and existing_map.get(LINK_FIELD)):
        owner_invoice = _order_owner_invoice(order)
        if owner_invoice:
            create_sync_log_entry(
                "InboundSkip",
                "Skipped",
                (
                    f"{OWNED_BY_POS_INVOICE_REASON}: Woo order {woo_id} was created by the POS for "
                    f"{owner_invoice}, which does not record it yet; outbound adopts it, inbound "
                    f"does not import it as a new invoice."
                ),
                woo_order_id=woo_id,
            )
            return _unlock_order(
                {
                    "status": "skipped",
                    "reason": OWNED_BY_POS_INVOICE_REASON,
                    "success": True,
                    "woo_order_id": woo_id,
                    "owner_invoice": owner_invoice,
                },
                lock, db_lock_key, db_lock_acquired,
            )

    if existing_map and not allow_update:
        # If map has a linked invoice, genuinely skip (already processed)
        if existing_map.get(LINK_FIELD):
            return _unlock_order({"status": "skipped", "reason": "already_mapped", "woo_order_id": woo_id}, lock, db_lock_key, db_lock_acquired)
        # Orphan map entry (processing/error without invoice) — clean up and retry
        map_status = _normalize_woo_status(existing_map.get("status"))
        if map_status in ("processing", "error", ""):
            try:
                frappe.delete_doc("WooCommerce Order Map", existing_map["name"], force=1, ignore_permissions=True)
                frappe.db.commit()
                existing_map = None
            except Exception:
                return _unlock_order({"status": "skipped", "reason": "cleanup_failed", "woo_order_id": woo_id}, lock, db_lock_key, db_lock_acquired)
        else:
            return _unlock_order({"status": "skipped", "reason": "already_mapped", "woo_order_id": woo_id}, lock, db_lock_key, db_lock_acquired)

    # Suppress outbound sync hooks while processing inbound WooCommerce data.
    # Must be set BEFORE customer operations to prevent Customer.on_update from
    # pushing data back to WooCommerce during migration. The public
    # process_order_phase1 wrapper restores the previous value on every exit
    # path, including the early returns below that precede this body's try.
    frappe.flags.ignore_woo_outbound = True

    # Ensure customer and at least one address before proceeding
    try:
        customer, billing_addr, shipping_addr = ensure_customer_with_addresses(
            order, settings,
            customer_cache=cache.customer_cache if cache else None,
            address_cache=cache.address_cache if cache else None,
            territory_state_cache=cache.territory_state_cache if cache else None,
        )
    except ValueError as ve:
        reason = str(ve)
        if reason == "no_address":
            return _unlock_order({"status": "skipped", "reason": "no_address", "woo_order_id": woo_id}, lock, db_lock_key, db_lock_acquired)
        return _unlock_order(_build_customer_error_result(woo_id, reason, detail=ve), lock, db_lock_key, db_lock_acquired)
    except Exception as ce:  # noqa
        if _is_duplicate_key_error(ce):
            return _unlock_order(_build_customer_error_result(woo_id, "duplicate_key_race", detail=ce), lock, db_lock_key, db_lock_acquired)
        return _unlock_order(_build_customer_error_result(woo_id, "internal_error", detail=ce), lock, db_lock_key, db_lock_acquired)

    # Resolve Territory -> POS Profile -> warehouse.
    # Warehouse is ALWAYS derived from POS Profile.warehouse — never from settings.default_warehouse.
    territory_name = None
    pos_profile = None
    default_warehouse = None
    _territory_fallback_used = False
    _territory_error = ""
    try:
        territory_name = territory_snapshot.get("resolved_order_territory") or None
        if not territory_name:
            territory_name = frappe.db.get_value("Customer", customer, "territory")
        if cache and territory_name:
            td = cache.get_territory_data(territory_name)
            pos_profile = td.get("pos_profile")
            # warehouse must come from POS Profile directly, not from territory cache
            if pos_profile and not td.get("warehouse"):
                default_warehouse = frappe.db.get_value("POS Profile", pos_profile, "warehouse")
            else:
                default_warehouse = td.get("warehouse")
        elif territory_name:
            pos_profile = frappe.db.get_value("Territory", territory_name, "pos_profile")
            if pos_profile:
                default_warehouse = frappe.db.get_value("POS Profile", pos_profile, "warehouse")
    except Exception:
        pass

    # Audit-only (F-07): record HOW the territory was resolved. Nothing about the
    # precedence above changes — the Woo payload is the only input available here
    # — but an order whose own states map to no Territory is no longer invisible
    # just because the customer happened to carry one.
    _territory_error = _audit_order_territory_resolution(
        woo_id=woo_id,
        territory_snapshot=territory_snapshot,
        effective_territory=territory_name,
        customer=customer,
    )

    # Fallback: use Default POS Profile from settings when territory resolution produced nothing.
    # This is intentionally loud — fires a frappe.log_error and marks the map for self-heal.
    if not pos_profile:
        _territory_fallback_used = True
        try:
            fallback = getattr(settings, "default_pos_profile", None)
            if fallback and frappe.db.exists("POS Profile", fallback):
                pos_profile = fallback
                default_warehouse = frappe.db.get_value("POS Profile", pos_profile, "warehouse")
                frappe.log_error(
                    title="Woo: territory_unresolved — fallback pos_profile used",
                    message=frappe.as_json({
                        "woo_order_id": woo_id,
                        "customer": customer,
                        "territory_name": territory_name,
                        "billing_state": (order.get("billing") or {}).get("state"),
                        "shipping_state": (order.get("shipping") or {}).get("state"),
                        "fallback_pos_profile": pos_profile,
                        "fallback_warehouse": default_warehouse,
                    })
                )
        except Exception:
            pass

    # Nothing answered — not the Territory, not settings.default_pos_profile.
    # This is where the 533 invoices sitting at is_pos = 0 came from, and it is
    # deliberately NOT patched over with "any enabled profile for the company":
    # attaching an invoice to an arbitrary branch is a silent revenue-attribution
    # decision, and on this site `is_pos = 1` has never once meant "no profile".
    # So the invoice stays non-POS and this shouts instead: the Order Map already
    # carries needs_territory_recheck (via _territory_fallback_used), and the fix
    # is a one-line configuration change, not a guess made in code.
    if not pos_profile:
        try:
            frappe.log_error(
                title="Woo: no POS Profile could be resolved for this order",
                message=frappe.as_json({
                    "woo_order_id": woo_id,
                    "customer": customer,
                    "territory_name": territory_name,
                    "billing_state": (order.get("billing") or {}).get("state"),
                    "shipping_state": (order.get("shipping") or {}).get("state"),
                    "settings_default_pos_profile": getattr(settings, "default_pos_profile", None),
                    "detail": (
                        "The invoice will be created without a POS Profile, which means "
                        "is_pos = 0, no branch and no warehouse on its items. Map this "
                        "Territory to a POS Profile, or set "
                        "WooCommerce Settings.default_pos_profile."
                    ),
                }),
            )
        except Exception:  # noqa: BLE001
            pass

    # Final guard: if we still have no warehouse (POS Profile missing warehouse field),
    # derive it by name convention as last resort and log.
    if pos_profile and not default_warehouse:
        try:
            default_warehouse = frappe.db.get_value("POS Profile", pos_profile, "warehouse")
        except Exception:
            pass
        if not default_warehouse:
            frappe.log_error(
                title="Woo: POS Profile has no warehouse configured",
                message=f"woo_order={woo_id} pos_profile={pos_profile!r} — items may have NULL warehouse"
            )

    # Resolve ERPNext Price List
    price_list = None
    try:
        # Prefer POS Profile's price list; else company default selling price list
        if cache and territory_name:
            td = cache.get_territory_data(territory_name)
            price_list = td.get("price_list")
        elif pos_profile:
            price_list = frappe.db.get_value("POS Profile", pos_profile, "selling_price_list")
        if not price_list:
            default_company = getattr(settings, "default_company", None) or frappe.defaults.get_global_default("company")
            if default_company:
                price_list = frappe.db.get_value("Company", default_company, "default_selling_price_list")
    except Exception:
        price_list = None

    # An order that already has an ERPNext invoice is priced from THAT invoice's
    # list, not the branch default — otherwise a POS order sold on "B2B Selling"
    # rebuilds at "Standard Selling", the item-edit gate below reads the price gap
    # as a customer edit, and the amendment re-bills the shop at retail (Woo order
    # 17756, 2026-10-01: 308 -> 540 EGP). The same `price_list` then reaches the
    # replacement header (inv_data["selling_price_list"]), so its rows and header
    # never disagree. Drafts are not substituted (see the helper). Off for the
    # cached historical migration: MigrationCache only preloads prices for the
    # lists it resolved itself.
    if not cache:
        price_list = _resolve_invoice_bound_price_list(
            price_list,
            woo_id=woo_id,
            amended_from=amended_from,
            linked_invoice_name=(existing_map or {}).get(LINK_FIELD) or linked_invoice_name,
        )

    lines, missing, bundle_context = _build_invoice_items(
        order,
        price_list=price_list,
        cache=cache,
        is_historical=is_historical,
    )
    if missing:
        return _unlock_order(_build_unmapped_items_result(woo_id, missing, order), lock, db_lock_key, db_lock_acquired)
    if not lines:
        return _unlock_order({"status": "skipped", "reason": "no_lines", "woo_order_id": woo_id}, lock, db_lock_key, db_lock_acquired)

    # Check payment status for live orders
    woo_status = _normalize_woo_status(order.get("status"))
    if not is_historical:
        # For live orders, skip if pending payment
        if woo_status in {"pending", "on-hold"}:
            return _unlock_order({"status": "skipped", "reason": "pending_payment", "woo_order_id": woo_id, "woo_status": woo_status}, lock, db_lock_key, db_lock_acquired)
    
    # Map payment method
    woo_payment_method = order.get("payment_method")
    woo_payment_method_title = order.get("payment_method_title")
    custom_payment_method = _map_payment_method(woo_payment_method, woo_payment_method_title)
    
    status_map = _map_status(woo_status, is_historical=is_historical)

    # Create the processing map only after deterministic skip conditions pass.
    # This keeps no_address / no_lines / unmapped_items / pending_payment orders
    # from leaving behind orphan map rows with no linked invoice.
    if not existing_map:
        try:
            map_doc = frappe.get_doc({
                "doctype": "WooCommerce Order Map",
                "woo_order_id": woo_id,
                "woo_order_number": order.get("number"),
                "status": "processing",
                "synced_on": frappe.utils.now_datetime(),
            })
            map_doc.insert(ignore_permissions=True)
            existing_map = {
                "name": map_doc.name,
                LINK_FIELD: None,
                "hash": None,
                "status": "processing",
                "woo_contact_hash": None,
            }
        except Exception as map_err:
            # If a duplicate map already exists, avoid creating another invoice.
            try:
                existing_map = frappe.db.get_value(
                    "WooCommerce Order Map",
                    {"woo_order_id": woo_id},
                    ["name", LINK_FIELD, "hash", "status"],
                    as_dict=True,
                )
            except Exception:
                existing_map = None
            if existing_map and existing_map.get(LINK_FIELD):
                return _unlock_order({"status": "skipped", "reason": "already_mapped", "woo_order_id": woo_id}, lock, db_lock_key, db_lock_acquired)
            if existing_map and _is_processing_equivalent_woo_status(existing_map.get("status")):
                return _unlock_order({"status": "skipped", "reason": "processing", "woo_order_id": woo_id}, lock, db_lock_key, db_lock_acquired)
            raise map_err

    try:
        delivery_date_val, time_from_val, duration_val = _parse_delivery_parts(order)
        if not (delivery_date_val and time_from_val and (duration_val is not None)):
            delivery_date_val = None
            time_from_val = None
            duration_val = None

        attribution = _extract_attribution(order.get("meta_data"))

        candidate_name = None
        candidate_doc = None
        if allow_update:
            candidate_name = (existing_map or {}).get(LINK_FIELD) or linked_invoice_name
        if candidate_name:
            try:
                candidate_doc = frappe.get_doc("Sales Invoice", candidate_name)
                if candidate_doc.docstatus == 2 and status_map["docstatus"] != 2:
                    candidate_doc = None
                    if existing_map:
                        existing_map[LINK_FIELD] = None
                    linked_invoice_name = None
                else:
                    linked_invoice_name = candidate_doc.name
            except Exception:
                candidate_doc = None

        inv = None
        action = "created"

        if candidate_doc:
            inv = candidate_doc
            action = "updated"
            delivery_result = None
            # PROD-WOO-001: Once a Sales Invoice is submitted (docstatus=1), the inbound
            # sync must not mutate it in any way — no save, no db_set, no cancel.
            # ERPNext is the source of truth from submission onwards; all status/delivery
            # changes flow outbound to Woo via outbound_sync.py hooks.
            if inv.docstatus == 1:
                previous_contact_hash = str((existing_map or {}).get("woo_contact_hash") or "")
                target_contact_hash = str(contact_snapshot.get("woo_contact_hash") or "")
                # "Woo changed it" is only a claim we can make when we know what Woo
                # held before. A blank stored hash means this order predates contact
                # snapshotting, so we treat it as unknown and leave the invoice alone
                # rather than overwriting whatever ERPNext currently has.
                woo_contact_changed = bool(previous_contact_hash) and (
                    previous_contact_hash != target_contact_hash
                )
                if existing_map and existing_map.get("name"):
                    existing_contact_hash = previous_contact_hash
                    existing_territory_hash = str((existing_map or {}).get("woo_territory_hash") or "")
                    target_territory_hash = str(territory_snapshot.get("woo_territory_hash") or "")
                    if (
                        existing_contact_hash != target_contact_hash
                        or existing_territory_hash != target_territory_hash
                    ):
                        frappe.db.set_value(
                            "WooCommerce Order Map",
                            existing_map["name"],
                            _build_order_map_snapshot_values(
                                order,
                                contact_snapshot,
                                territory_snapshot=territory_snapshot,
                                link_field=LINK_FIELD,
                                invoice_name=inv.name,
                                order_hash=order_hash,
                            ),
                            update_modified=True,
                        )
                        existing_map["woo_contact_hash"] = target_contact_hash
                        existing_map["woo_territory_hash"] = target_territory_hash
                # Before skipping, check for warehouse drift and self-heal if possible.
                _check_and_repair_submitted_invoice_drift(
                    inv, woo_id, territory_name=territory_name, pos_profile=pos_profile,
                    default_warehouse=default_warehouse,
                )

                # --- Terminal Woo status on a submitted invoice ----------------------
                # A cancellation is not an "update" to freeze out. The frozen guard
                # below used to swallow it wholesale, so a customer cancelling on the
                # website after ERPNext had submitted the invoice left the revenue
                # standing on our books with nothing to reconcile it against.
                #
                # Policy stays in jarz_pos: we call the STANDARD `inv.cancel()` and its
                # `before_cancel` hook decides. Pre-dispatch it permits the cancel;
                # post-dispatch it refuses, and the order needs the return workflow —
                # which is a human decision, so we flag it for review rather than
                # silently dropping it. No cross-app import; domain isolation holds.
                if woo_status in TERMINAL_CANCELLATION_STATUSES:
                    return _handle_terminal_status_on_submitted_invoice(
                        inv=inv, woo_id=woo_id, woo_status=woo_status,
                    )

                # Flag-only self-heal, allowed on a frozen invoice for the same
                # reason the drift repair above is: it touches no business content
                # and no ledger. is_pos is a pure classification flag.
                #
                # Deliberately placed AFTER the terminal branch: that branch calls
                # inv.cancel(), which rewrites every column from the in-memory doc
                # and would silently undo a db_set made just before it — the same
                # trap that once lost the cancellation labels.
                _ensure_invoice_is_pos_flag(inv.name, woo_order_id=woo_id)

                # Per-invoice delivery-pin snapshot: same class of write as the
                # is_pos stamp (direct DB, no hooks, no ledger), and placed after
                # the terminal branch for the same inv.cancel() reason. Every
                # return below this point (OFD lock, frozen, amendment, review)
                # therefore still records the order's current pin and flags.
                _apply_invoice_pin_snapshot_safely(order, inv.name, woo_id=woo_id)

                # --- OFD permanent hard-lock -----------------------------------------
                # Once an invoice has ever reached "Out for Delivery", it may no longer
                # be amended by any automated path (POS or Woo).  The check uses the
                # permanent flag `custom_was_out_for_delivery` set by a hooks handler
                # whenever the state first transitions to that value.  Falling back to
                # the live state catches the rare race where the flag was not yet persisted.
                inv_state = str(inv.get("custom_sales_invoice_state") or "").strip()
                was_ofd = bool(int(inv.get("custom_was_out_for_delivery") or 0))
                if was_ofd or inv_state == "Out for Delivery":
                    # If the invoice is *currently* "Out for Delivery" in ERPNext but
                    # WooCommerce shows a different status, a delivery-management plugin
                    # has silently reverted the order.  Mark woo_outbound_status=error so
                    # the outbound reconcile (runs every hour) re-pushes "out-for-delivery"
                    # back to WooCommerce.
                    if inv_state == "Out for Delivery" and woo_status and woo_status != "out-for-delivery":
                        frappe.db.set_value(
                            "Sales Invoice",
                            inv.name,
                            "woo_outbound_status",
                            "error",
                            update_modified=False,
                        )
                        frappe.logger().info(
                            f"woo_ofd_revert_detected: {inv.name} is OFD in ERPNext but "
                            f"WooCommerce shows {woo_status!r}; marked outbound status=error "
                            f"to trigger re-push (woo_order_id={woo_id})"
                        )
                    create_sync_log_entry(
                        "InboundSkip",
                        "Skipped",
                        f"out_for_delivery_locked: {inv.name} is permanently locked "
                        f"(was_ofd={was_ofd}, state={inv_state!r}); woo_status={woo_status!r}",
                        woo_order_id=woo_id,
                    )
                    return {
                        "status": "skipped",
                        "reason": "out_for_delivery_locked",
                        "woo_order_id": woo_id,
                        "invoice": inv.name,
                    }

                # --- Address correction on a live, undispatched order -----------------
                # Reached only for invoices that are submitted but not terminal and
                # not yet out for delivery, so the rider has not left with the old
                # address. Runs before the item-edit gate below because every one of
                # that gate's branches returns, and an address fix is worth applying
                # whether or not the items also changed.
                #
                # Gated on woo_contact_changed, NOT on "the invoice disagrees with the
                # payload". Those are very different claims. The POS can correct an
                # address in place, which leaves the Woo payload untouched — so an
                # unconditional repoint would resolve the stale Woo text back into a
                # fresh Address and overwrite the correction on the very next poll,
                # fighting the outbound push that carries it to the store. Only a
                # genuine website-side edit moves this hash.
                if woo_contact_changed:
                    _apply_address_change_to_submitted_invoice(
                        inv,
                        woo_id=woo_id,
                        billing_addr=billing_addr,
                        shipping_addr=shipping_addr,
                        resolved_territory=territory_snapshot.get("resolved_order_territory") or None,
                        previous_contact_hash=previous_contact_hash,
                    )

                # --- Item-edit detection / amendment gate ----------------------------
                # Compute the hash of the incoming Woo payload and compare it with the
                # stored hash on the Order Map.  A mismatch means the order was edited
                # after it was already submitted in ERPNext — trigger the amendment flow
                # when the feature flag is ON; otherwise flag for manual review.
                new_hash = _compute_order_hash(order)
                stored_hash = (existing_map or {}).get("hash") or ""
                hash_changed = new_hash != stored_hash
                # Identity only — item, qty, bundle structure — never price. Woo
                # does not supply prices, so a rate gap is an ERPNext pricing
                # decision (POS discount, rate override, Sample/Employee line, a
                # moved price list) that an amendment must not overwrite. Such an
                # order with a hash change (our echo, a status/meta edit) lands in
                # the branch below: map hash refreshed, submitted_frozen, no rebuild.
                item_lines_changed = not _submitted_invoice_matches_target_lines(inv, lines)

                if hash_changed and not item_lines_changed:
                    if existing_map and existing_map.get("name"):
                        frappe.db.set_value(
                            "WooCommerce Order Map",
                            existing_map["name"],
                            _build_order_map_snapshot_values(
                                order,
                                contact_snapshot,
                                link_field=LINK_FIELD,
                                invoice_name=inv.name,
                                order_hash=new_hash,
                            ),
                            update_modified=True,
                        )
                    create_sync_log_entry(
                        "InboundSkip",
                        "Skipped",
                        f"submitted_frozen: {inv.name} is submitted; "
                        "volatile Woo metadata changed but invoice items still match",
                        woo_order_id=woo_id,
                    )
                    return {
                        "status": "skipped",
                        "reason": "submitted_frozen",
                        "woo_order_id": woo_id,
                        "invoice": inv.name,
                    }

                # --- Our own echo must never amend anything --------------------
                # WooCommerce fires `order.updated` a second after every outbound
                # PUT we make, and that echo is indistinguishable from a customer
                # edit by content alone. The Order Map hash refresh was meant to
                # absorb it, but it races: on Woo order 17278 (2026-09-09) the
                # webhook worker read the map ~0.6s before the outbound
                # transaction committed, saw the pre-push hash, and enqueued an
                # amendment that reverted the operator's jar-mix edit — the wrong
                # jars were shipped. The outbound path now sets an explicit
                # in-flight marker BEFORE its request, which does not depend on
                # transaction timing.
                #
                # Deliberately narrow: it only blocks the amendment branches
                # below. Everything above (address correction, OFD detection,
                # terminal cancellation) still runs, because those are safe and
                # idempotent even on an echo.
                outbound_echo = False
                if hash_changed:
                    try:
                        from jarz_woocommerce_integration.services.outbound_sync import (
                            outbound_push_recently_pushed,
                        )

                        outbound_echo = outbound_push_recently_pushed(woo_id)
                    except Exception:
                        # Import/cache trouble must not stop inbound work; we
                        # simply lose the extra protection for this pass.
                        outbound_echo = False

                if hash_changed and outbound_echo:
                    # No manual-review flag: this is our own write, not a customer
                    # edit, and flagging it would train staff to ignore the flag.
                    #
                    # The stored hash is deliberately left ALONE. Writing the echo's
                    # hash here would bless whatever the store currently holds; by
                    # leaving it stale, the next order poll re-evaluates against the
                    # real payload — which is also how a genuine customer edit that
                    # landed inside the suppression window is still caught.
                    create_sync_log_entry(
                        "InboundSkip",
                        "Skipped",
                        f"outbound_echo_suppressed: {inv.name} — order {woo_id} was pushed "
                        f"by this app inside the outbound suppression window; "
                        f"treating the hash change as the echo of our own write "
                        f"(item_lines_changed={item_lines_changed}, woo_status={woo_status!r})",
                        woo_order_id=woo_id,
                    )
                    return {
                        "status": "skipped",
                        "reason": "outbound_echo_suppressed",
                        "woo_order_id": woo_id,
                        "invoice": inv.name,
                    }

                amendment_statuses = {"processing", "preparing", "on-hold"}
                can_auto_amend = (
                    hash_changed
                    and item_lines_changed
                    and woo_status in amendment_statuses
                    and bool(int(getattr(settings, "enable_inbound_amendment", None) or 0))
                )

                # A genuine Woo edit rebuilds the WHOLE order at list price. If a
                # standalone line the edit leaves in place carries a POS pricing
                # decision (line discount, rate override, 100%-discount
                # Sample/Employee line) or a bundle copy is billed off its bundle
                # price, the rebuild would silently drop it — so that order goes
                # to a human instead of the amendment job. Bundles are compared
                # by total, not per child: a pure bundle mix edit keeps its total
                # and must keep auto-amending.
                repriced_lines: list[dict] = []
                if can_auto_amend:
                    repriced_lines = _amendment_would_reprice_unchanged_lines(inv, lines)
                    repriced_lines += _header_discount_rebuild_would_lose(inv, order)

                if hash_changed:
                    if can_auto_amend and repriced_lines:
                        repriced_summary = _describe_repriced_lines(repriced_lines)
                        _flag_order_map_for_manual_review(
                            woo_id=woo_id,
                            invoice_name=inv.name,
                            reason=(
                                "Item edit on an order with POS pricing the rebuild "
                                f"would lose: {repriced_summary}. Auto-amendment "
                                "blocked; apply the Woo edit in the POS."
                            ),
                        )
                        create_sync_log_entry(
                            "ItemEditDetected",
                            "NeedsReview",
                            f"hash mismatch on submitted invoice {inv.name}; "
                            f"item edit on an order with POS pricing the rebuild would "
                            f"lose: {repriced_summary}; flagged for manual review "
                            f"(woo_status={woo_status!r})",
                            woo_order_id=woo_id,
                        )
                        return {
                            "status": "skipped",
                            "reason": "needs_manual_review",
                            "woo_order_id": woo_id,
                            "invoice": inv.name,
                            "repriced_lines": repriced_lines,
                        }
                    if can_auto_amend:
                        # Enqueue the amendment job and return immediately.  The job
                        # itself will relink the Order Map and create the new invoice.
                        frappe.enqueue(
                            "jarz_woocommerce_integration.services.order_amendment.run_woo_amendment_job",
                            woo_order_id=woo_id,
                            order_payload=order,
                            settings_name=getattr(settings, "name", None) or "WooCommerce Settings",
                            queue="default",
                            timeout=300,
                            is_async=True,
                            now=False,
                        )
                        create_sync_log_entry(
                            "ItemEditDetected",
                            "Queued",
                            f"hash mismatch on submitted invoice {inv.name}; "
                            f"amendment job enqueued (woo_status={woo_status!r})",
                            woo_order_id=woo_id,
                        )
                        return {
                            "status": "queued",
                            "reason": "amendment_enqueued",
                            "woo_order_id": woo_id,
                            "invoice": inv.name,
                        }
                    else:
                        # Flag the Order Map for manual review.
                        _flag_order_map_for_manual_review(
                            woo_id=woo_id,
                            invoice_name=inv.name,
                            reason=(
                                f"Item edit detected (hash changed) but auto-amendment "
                                f"blocked: enable_inbound_amendment=off or "
                                f"woo_status={woo_status!r} not in {sorted(amendment_statuses)}"
                            ),
                        )
                        create_sync_log_entry(
                            "ItemEditDetected",
                            "NeedsReview",
                            f"hash mismatch on submitted invoice {inv.name}; "
                            f"flagged for manual review (woo_status={woo_status!r}, "
                            f"enable_inbound_amendment="
                            f"{getattr(settings, 'enable_inbound_amendment', 0)!r})",
                            woo_order_id=woo_id,
                        )
                        return {
                            "status": "skipped",
                            "reason": "needs_manual_review",
                            "woo_order_id": woo_id,
                            "invoice": inv.name,
                        }

                create_sync_log_entry(
                    "InboundSkip",
                    "Skipped",
                    f"submitted_frozen: {inv.name} is submitted; "
                    f"inbound Woo update blocked (woo_status={woo_status!r})",
                    woo_order_id=woo_id,
                )
                return {
                    "status": "skipped",
                    "reason": "submitted_frozen",
                    "woo_order_id": woo_id,
                    "invoice": inv.name,
                }
            try:
                current_woo_order_id = getattr(inv, "woo_order_id", None)
                current_woo_order_number = getattr(inv, "woo_order_number", None)
                needs_db_set = inv.docstatus in (1, 2)

                if str(current_woo_order_id or "") != str(woo_id):
                    if needs_db_set:
                        inv.db_set("woo_order_id", woo_id, commit=False)
                    else:
                        inv.woo_order_id = woo_id

                if order.get("number") and str(current_woo_order_number or "") != str(order.get("number")):
                    if needs_db_set:
                        inv.db_set("woo_order_number", order.get("number"), commit=False)
                    else:
                        inv.woo_order_number = order.get("number")
            except Exception:
                pass
            if inv.docstatus != 2:
                if inv.docstatus == 0:
                    if customer and str(inv.get("customer") or "") != str(customer):
                        inv.customer = customer
                        try:
                            inv.contact_person = None
                        except Exception:
                            pass
                    _apply_contact_snapshot_to_invoice_doc(inv, contact_snapshot)
                    inv.set("items", [])
                    for it in lines:
                        if default_warehouse:
                            it["warehouse"] = default_warehouse
                        inv.append("items", it)
                    if price_list:
                        inv.selling_price_list = price_list
                    if territory_name:
                        inv.territory = territory_name
                    # Prevent ERPNext pricing rules from overriding bundle rates
                    inv.ignore_pricing_rule = 1
                    resolved_posting_date = inv.get("posting_date") or _resolve_posting_date(order, is_historical)
                    if resolved_posting_date:
                        inv.posting_date = resolved_posting_date
                        # Preserve the draft invoice's existing posting_date when it is finally
                        # submitted later; otherwise ERPNext can advance posting_date to today
                        # during submit() and leave a stale due_date behind.
                        inv.set_posting_time = 1
                        current_due_date = inv.get("due_date")
                        try:
                            if (
                                not current_due_date
                                or frappe.utils.getdate(current_due_date) < frappe.utils.getdate(resolved_posting_date)
                            ):
                                inv.due_date = resolved_posting_date
                        except Exception:
                            inv.due_date = resolved_posting_date
                    # Promo codes (draft re-sync): refresh the coupon passthrough and reset
                    # custom_promo_applied so the jarz_pos before_validate hook re-applies the
                    # (possibly changed) coupons. We only pass raw Woo data — jarz_pos owns the math.
                    try:
                        coupon_lines = order.get("coupon_lines") or []
                        codes = [str(c.get("code")).strip() for c in coupon_lines if c.get("code")]
                        discount_total = order.get("discount_total")
                        inv.custom_promo_codes = json.dumps(codes) if codes else None
                        inv.custom_promo_woo_discount_total = float(discount_total or 0)
                        inv.custom_promo_applied = 0
                        if not codes:
                            # Same coupon-less B2B discount path as on create. Reset
                            # the header discount first so a discount removed on the
                            # store is actually cleared instead of sticking.
                            inv.apply_discount_on = "Grand Total"
                            inv.discount_amount = 0
                            _apply_noncoupon_woo_discount(inv, order, woo_id=woo_id)
                    except Exception as _promo_err:
                        frappe.log_error(
                            title=f"Woo: promo wiring failed (update) for order {woo_id}",
                            message=str(_promo_err),
                        )
                if billing_addr or shipping_addr:
                    inv.customer_address = billing_addr or shipping_addr
                    inv.shipping_address_name = shipping_addr or billing_addr
                # Set POS Profile from Territory if available
                try:
                    if pos_profile:
                        if inv.docstatus == 1:
                            _apply_invoice_pos_profile(inv, pos_profile, submitted=True)
                        else:
                            _apply_invoice_pos_profile(inv, pos_profile, submitted=False)
                except Exception:
                    pass
                if delivery_date_val:
                    inv.custom_delivery_date = delivery_date_val
                if time_from_val:
                    inv.custom_delivery_time_from = time_from_val
                if duration_val is not None:
                    inv.custom_delivery_duration = int(duration_val) * 60  # seconds
                if custom_payment_method:
                    # Guarded: this must never downgrade an on-account (Credit)
                    # invoice, or one already paid by a non-cash method, to Cash.
                    _apply_inbound_payment_method(inv, custom_payment_method, woo_id=woo_id)
                # Apply attribution fields (marketing source, UTM, referrer, device, session)
                if attribution:
                    try:
                        if inv.docstatus == 1:
                            for _attr_field, _attr_val in attribution.items():
                                try:
                                    inv.db_set(_attr_field, _attr_val, commit=False)
                                except Exception:
                                    pass
                        else:
                            for _attr_field, _attr_val in attribution.items():
                                try:
                                    setattr(inv, _attr_field, _attr_val)
                                except Exception:
                                    pass
                    except Exception:
                        pass
                try:
                    delivery_result = _apply_delivery_charge_policy(
                        inv,
                        territory_name=territory_name,
                        has_free_shipping_bundle=bundle_context.get("has_free_shipping_bundle", False),
                        cache=cache,
                        customer_name=customer,
                        pos_profile_name=pos_profile,
                        channel="woo",
                        promo_discount=_woo_discount_for_delivery_threshold(order),
                    )
                except Exception:
                    pass
                if inv.docstatus == 1 and delivery_result and delivery_result.get("changed"):
                    inv.flags.ignore_validate_update_after_submit = True
                # A draft loaded from a row this app already stamped carries
                # is_pos = 1, which would drag ERPNext's POS validation (and
                # set_pos_fields' price-list rewrite) into this save. The flag is
                # restored by direct DB write at the end of processing.
                _neutralize_is_pos_before_document_write(inv)
                inv.save(ignore_permissions=True, ignore_version=True)
                if inv.docstatus == 1 and delivery_result and delivery_result.get("changed"):
                    _enqueue_delivery_charge_repost(inv)

            try:
                if status_map.get("custom_state"):
                    inv.db_set("sales_invoice_state", status_map["custom_state"], commit=False)
            except Exception:
                pass

            # Update custom acceptance status and sales invoice state based on WooCommerce status
            try:
                # A submitted invoice that has never been dispatched in ERPNext must
                # not be written to "Delivered" / "Out for Delivery" from the store's
                # status. Dispatch is what creates the Delivery Note (the only thing
                # that moves stock), the courier position and the freight accrual;
                # writing the state alone produced orders that could neither be
                # cancelled (state) nor returned (no Delivery Note), with their whole
                # total still on Debtors. Flag it for a human instead. The historical
                # import keeps its behaviour: closed months carry no stock or courier.
                _dispatched_in_erp = False
                try:
                    _dispatched_in_erp = bool(int(inv.get("custom_was_out_for_delivery") or 0)) or (
                        str(inv.get("custom_sales_invoice_state") or "").strip() in ("Out for Delivery", "Delivered")
                    )
                except Exception:
                    _dispatched_in_erp = False
                _status_ahead_of_dispatch = (
                    woo_status in ("completed", "out-for-delivery")
                    and inv.docstatus == 1
                    and not is_historical
                    and not _dispatched_in_erp
                )
                if _status_ahead_of_dispatch:
                    inv.db_set("custom_acceptance_status", "Accepted", commit=False)
                    create_sync_log_entry(
                        "StatusAheadOfDispatch",
                        "NeedsReview",
                        f"woo_status_ahead_of_dispatch: order {woo_id} is {woo_status!r} on WooCommerce "
                        f"but {inv.name} was never dispatched in ERPNext; state left as "
                        f"{inv.get('custom_sales_invoice_state')!r}. Dispatch it from the board.",
                        woo_order_id=woo_id,
                    )
                elif woo_status == "completed":
                    inv.db_set("custom_acceptance_status", "Accepted", commit=False)
                    inv.db_set("custom_sales_invoice_state", "Delivered", commit=False)
                elif woo_status == "out-for-delivery":
                    inv.db_set("custom_acceptance_status", "Accepted", commit=False)
                    inv.db_set("custom_sales_invoice_state", "Out for Delivery", commit=False)
                elif woo_status in ("cancelled", "refunded", "failed"):
                    inv.db_set("custom_acceptance_status", "Accepted", commit=False)
                    inv.db_set("custom_sales_invoice_state", "Cancelled", commit=False)
                    # Populate cancellation classification fields (owned by jarz_pos; defensive check)
                    try:
                        _meta = frappe.get_meta("Sales Invoice")
                        if _meta.get_field("custom_cancellation_type"):
                            _cancel_type = "WooCommerce Refunded" if woo_status == "refunded" else "WooCommerce Cancelled"
                            _cancel_reason = f"Order {woo_status} on WooCommerce (Order #{woo_id})"
                            inv.db_set("custom_cancellation_type", _cancel_type, commit=False)
                            inv.db_set("custom_cancellation_reason", _cancel_reason, commit=False)
                    except Exception:
                        pass
            except Exception:
                pass

            try:
                if status_map["docstatus"] == 1 and inv.docstatus == 0:
                    _submit_invoice_with_accounting_guards(inv, pos_profile=pos_profile)
                elif status_map["docstatus"] == 2 and inv.docstatus in (0, 1):
                    if inv.docstatus == 0:
                        _submit_invoice_with_accounting_guards(inv, pos_profile=pos_profile)
                    inv.cancel()
            except Exception:
                raise
        else:
            if default_warehouse:
                for it in lines:
                    it["warehouse"] = default_warehouse
            resolved_posting_date = _resolve_posting_date(order, is_historical)
            inv_data = {
                "doctype": "Sales Invoice",
                "customer": customer,
                "currency": order.get("currency") or getattr(settings, "default_currency", None) or "USD",
                "posting_date": resolved_posting_date,
                # Must set set_posting_time=1 to prevent ERPNext's validate from
                # overriding a backdated posting_date back to today.
                "set_posting_time": 1 if is_historical else 0,
                "company": getattr(settings, "default_company", None) or frappe.defaults.get_global_default("company"),
                "woo_order_id": woo_id,
                "woo_order_number": order.get("number"),
                "customer_address": billing_addr or shipping_addr,
                "shipping_address_name": shipping_addr or billing_addr,
                "items": lines,
            }
            if territory_name:
                inv_data["territory"] = territory_name
            _apply_contact_snapshot_to_invoice_values(inv_data, contact_snapshot)
            # Prevent ERPNext pricing rules from overriding the rates set by
            # BundleProcessor (or any other rate logic) during insert/save.
            inv_data["ignore_pricing_rule"] = 1
            # Capture customer note as remarks
            customer_note = (order.get("customer_note") or "").strip()
            if customer_note:
                inv_data["remarks"] = customer_note
            # Capture WooCommerce transaction ID
            transaction_id = (order.get("transaction_id") or "").strip()
            if transaction_id:
                try:
                    inv_data["woo_transaction_id"] = transaction_id
                except Exception:
                    pass
            if delivery_date_val:
                inv_data["custom_delivery_date"] = delivery_date_val
            if time_from_val:
                inv_data["custom_delivery_time_from"] = time_from_val
            if duration_val is not None:
                inv_data["custom_delivery_duration"] = int(duration_val) * 60
            if price_list:
                inv_data["selling_price_list"] = price_list
            if custom_payment_method:
                inv_data["custom_payment_method"] = custom_payment_method
            if amended_from:
                # Same downgrade, one path over: the replacement is built from the
                # Woo payload, which never knew this was an on-account sale.
                _carry_credit_terms_from_source(inv_data, amended_from, woo_id=woo_id)
                # Nor did it know the order's purpose / commercial policy / pickup;
                # set here, before get_doc, so the delivery-charge policy below
                # sees the pickup flag and adds no shipping row.
                _carry_order_context_from_source(inv_data, amended_from, woo_id=woo_id)

            # Replacement only: if the source charged no delivery fee BECAUSE of a
            # commercial decision (a non-Standard order purpose / policy, or no
            # courier), neither does the replacement. A zero that came from the
            # basket or the address (free-shipping bundle, delivery promotion,
            # a free territory) is re-derived by the normal policy below, the way
            # jarz_pos's own amendment re-derives a source that charged its
            # territory default. Pickup is handled by the carried pickup flag.
            # Unknown (tax rows unreadable) keeps the normal policy. New orders
            # and the draft-update path never set this.
            delivery_policy_overrides: dict[str, Any] = {}
            if amended_from and _source_zero_shipping_was_a_policy_decision(amended_from):
                source_had_shipping = _source_invoice_had_shipping_row(
                    amended_from, company=inv_data.get("company")
                )
                if source_had_shipping is False:
                    delivery_policy_overrides["source_had_no_shipping"] = True

            if woo_status in ("completed", "out-for-delivery") and not is_historical:
                # A live order the store already moved on before ERPNext first saw it.
                # Creating it straight into Delivered / Out for Delivery would skip the
                # Delivery Note, the courier position and the freight accrual (see the
                # update path above). Accept it, leave it in the prep column, and flag it.
                inv_data["custom_acceptance_status"] = "Accepted"
                create_sync_log_entry(
                    "StatusAheadOfDispatch",
                    "NeedsReview",
                    f"woo_status_ahead_of_dispatch: order {woo_id} arrived already {woo_status!r}; "
                    "invoice created in the prep column — dispatch it from the board.",
                    woo_order_id=woo_id,
                )
            elif woo_status == "completed":
                inv_data["custom_acceptance_status"] = "Accepted"
                inv_data["custom_sales_invoice_state"] = "Delivered"
            elif woo_status == "out-for-delivery":
                inv_data["custom_acceptance_status"] = "Accepted"
                inv_data["custom_sales_invoice_state"] = "Out for Delivery"
            elif woo_status in ("cancelled", "refunded", "failed"):
                inv_data["custom_acceptance_status"] = "Accepted"
                inv_data["custom_sales_invoice_state"] = "Cancelled"
                # Populate cancellation classification fields (owned by jarz_pos; defensive check)
                try:
                    if frappe.get_meta("Sales Invoice").get_field("custom_cancellation_type"):
                        inv_data["custom_cancellation_type"] = "WooCommerce Refunded" if woo_status == "refunded" else "WooCommerce Cancelled"
                        inv_data["custom_cancellation_reason"] = f"Order {woo_status} on WooCommerce (Order #{woo_id})"
                except Exception:
                    pass

            # Merge all attribution fields (safe — only non-empty values returned)
            if attribution:
                inv_data.update(attribution)

            # Wire amendment chain if this creation is the replacement for a cancelled invoice
            if amended_from:
                inv_data["amended_from"] = amended_from

            inv = frappe.get_doc(inv_data)
            try:
                if pos_profile:
                    inv.pos_profile = pos_profile
                    try:
                        inv.custom_kanban_profile = pos_profile
                    except Exception:
                        pass
            except Exception:
                pass
            try:
                if not territory_name:
                    territory_name = frappe.db.get_value("Customer", customer, "territory")
                _apply_delivery_charge_policy(
                    inv,
                    territory_name=territory_name,
                    has_free_shipping_bundle=bundle_context.get("has_free_shipping_bundle", False),
                    cache=cache,
                    customer_name=customer,
                    pos_profile_name=pos_profile,
                    channel="woo",
                    promo_discount=_woo_discount_for_delivery_threshold(order),
                    **delivery_policy_overrides,
                )
            except Exception:
                pass
            # Suppress outbound push to Woo when this invoice is being created as the
            # replacement in a Woo-initiated amendment — Woo already has the latest state.
            if amended_from:
                inv.flags.skip_woo_outbound_after_amend = True
            # Promo codes: pass Woo coupon codes + the Woo discount total through to the
            # invoice so the jarz_pos before_validate hook can apply/reconcile them.
            # We only pass raw data here — we do NOT compute discounts (jarz_pos owns that).
            # custom_promo_applied defaults to 0 on a fresh insert, so no reset is needed.
            try:
                coupon_lines = order.get("coupon_lines") or []
                codes = [str(c.get("code")).strip() for c in coupon_lines if c.get("code")]
                if codes:
                    discount_total = order.get("discount_total")
                    inv.custom_promo_codes = json.dumps(codes)
                    inv.custom_promo_woo_discount_total = float(discount_total or 0)
                else:
                    # No coupon: jarz_pos's promo hook has nothing to recompute
                    # from, so a B2B / dynamic-pricing discount has to be carried
                    # across here or the invoice bills at full list price.
                    _apply_noncoupon_woo_discount(inv, order, woo_id=woo_id)
            except Exception as _promo_err:
                frappe.log_error(
                    title=f"Woo: promo wiring failed (create) for order {woo_id}",
                    message=str(_promo_err),
                )
            inv.insert(ignore_permissions=True)
            if status_map["docstatus"] == 1:
                _submit_invoice_with_accounting_guards(inv, pos_profile=pos_profile)
            elif status_map["docstatus"] == 2:
                if inv.docstatus == 0:
                    _submit_invoice_with_accounting_guards(inv, pos_profile=pos_profile)
                inv.cancel()

        _maybe_create_payment_entry_for_invoice(
            inv,
            order,
            status_map,
            custom_payment_method,
            woo_payment_method,
            is_historical=is_historical,
            cache=cache,
            skip_payment_entry=skip_payment_entry,
        )

        try:
            if status_map.get("custom_state"):
                inv.db_set("sales_invoice_state", status_map["custom_state"], commit=False)
        except Exception:
            pass

        if woo_status == "failed" and inv:
            _add_payment_failure_comment(inv.name, woo_id)

        # --- is_pos (F-17) ---------------------------------------------------
        # Stamped here, by direct DB write, once the document has reached its
        # final docstatus. Deliberately NOT set on the doc before insert/submit:
        # ERPNext throws "At least one mode of payment is required for POS
        # invoice." on submit for a payment-less POS invoice, and Woo invoices are
        # submitted unpaid by design. See _neutralize_is_pos_before_document_write.
        if inv and inv.docstatus in (1, 2):
            _ensure_invoice_is_pos_flag(inv.name, woo_order_id=woo_id)

        # --- Per-invoice delivery-pin snapshot ---------------------------------
        # Created and updated invoices alike, drafts included. Written after the
        # last document save/submit/cancel above so no in-memory doc overwrites
        # it. Direct DB write: no hooks, no outbound push. Never raises.
        if inv:
            _apply_invoice_pin_snapshot_safely(order, inv.name, woo_id=woo_id)

        # --- Woo vs ERPNext price reconciliation (F-20) ----------------------
        # Report-only. ERPNext prices always win (see _build_invoice_items); this
        # just stops the divergence from being silent. Skipped for the historical
        # migration: re-litigating 10k closed orders would produce noise, not work.
        if not is_historical and not cache:
            try:
                price_decision = _reconcile_woo_line_prices(order, lines, settings=settings)
                if not price_decision.get("matched"):
                    _flag_woo_price_mismatch(
                        woo_id=woo_id, invoice_name=inv.name, decision=price_decision
                    )
            except Exception:  # noqa: BLE001
                frappe.log_error(
                    frappe.get_traceback(),
                    f"Woo: price reconciliation failed for order {woo_id}",
                )

        # Woo order notes (F-21) are NOT pulled here. They are queued by the
        # inbound entry points (pull_recent_orders_phase1 / pull_single_order_phase1)
        # for every order that reached an invoice, so the frozen path — where a
        # live order spends its whole fulfilment life — is covered too, and this
        # function keeps doing exactly one job.

        # Best-effort: surface the jarz_pos-computed promo mismatch flag onto the order map.
        # The invoice carries the authoritative flag (set by the jarz_pos before_validate hook);
        # this is a convenience copy for filtering/reporting. We read it back from the in-memory
        # invoice doc — no recomputation here (jarz_pos owns the math).
        promo_map_values = {}
        try:
            _mismatch = getattr(inv, "custom_promo_discount_mismatch", None)
            if _mismatch is not None:
                promo_map_values["promo_mismatch"] = 1 if _mismatch else 0
                promo_map_values["promo_mismatch_note"] = getattr(inv, "custom_promo_mismatch_note", None)
        except Exception:
            promo_map_values = {}

        map_name = existing_map.get("name") if existing_map else None
        if map_name:
            map_doc = frappe.get_doc("WooCommerce Order Map", map_name)
            map_doc.update(
                _build_order_map_snapshot_values(
                    order,
                    contact_snapshot,
                    link_field=LINK_FIELD,
                    invoice_name=inv.name,
                    order_hash=order_hash,
                    needs_territory_recheck=1 if _territory_fallback_used else 0,
                    territory_snapshot=territory_snapshot,
                    territory_error=_territory_error,
                )
            )
            if promo_map_values:
                map_doc.update(promo_map_values)
            map_doc.save(ignore_permissions=True)
        else:
            frappe.get_doc({
                "doctype": "WooCommerce Order Map",
                "woo_order_id": woo_id,
                **_build_order_map_snapshot_values(
                    order,
                    contact_snapshot,
                    link_field=LINK_FIELD,
                    invoice_name=inv.name,
                    order_hash=order_hash,
                    needs_territory_recheck=1 if _territory_fallback_used else 0,
                    territory_snapshot=territory_snapshot,
                    territory_error=_territory_error,
                ),
                **promo_map_values,
            }).insert(ignore_permissions=True)

        # Keep cache fresh so reruns benefit from O(1) skip
        if cache and woo_id:
            cache.order_map_set.add(int(woo_id))

        # --- Customer first-touch attribution ---
        # Only write if the customer has no first-touch data yet (first order wins).
        if attribution and customer:
            try:
                existing_first = frappe.db.get_value("Customer", customer, "woo_first_source_type")
                if not existing_first:
                    first_touch_data = {
                        customer_field: attribution[inv_field]
                        for inv_field, customer_field in ATTRIBUTION_FIRST_TOUCH_FIELDS.items()
                        if inv_field in attribution
                    }
                    if first_touch_data:
                        frappe.db.set_value("Customer", customer, first_touch_data, update_modified=False)
            except Exception:
                pass  # Non-critical — do not block order sync

        return {"status": action, "invoice": inv.name, "woo_order_id": woo_id}
    except Exception as e:  # noqa: BLE001
        frappe.db.rollback()
        # Clean up orphan map entry left by the rollback (if committed separately)
        try:
            orphan_map = frappe.db.get_value("WooCommerce Order Map", {"woo_order_id": woo_id}, "name")
            if orphan_map:
                orphan_inv = frappe.db.get_value("WooCommerce Order Map", orphan_map, LINK_FIELD)
                if not orphan_inv:
                    frappe.delete_doc("WooCommerce Order Map", orphan_map, force=1, ignore_permissions=True)
                    frappe.db.commit()
        except Exception:
            pass
        return {"status": "error", "reason": str(e), "woo_order_id": woo_id}
    finally:
        # The outbound-suppression flag is restored by the process_order_phase1
        # wrapper, which covers the early returns above this try as well.
        # Same release the early returns use, via _unlock_order. Idempotent, so a
        # path that already released does no harm reaching here.
        _release_order_locks(lock, db_lock_key, db_lock_acquired)


def pull_recent_orders_phase1(
    limit: int = 20,
    dry_run: bool = False,
    force: bool = False,
    allow_update: bool = True,
    is_historical: bool = False,
    status: str | None = None,
    after: str | None = None,
    before: str | None = None,
    modified_after: str | None = None,
    modified_before: str | None = None,
    orderby: str | None = None,
    order: str | None = None,
    max_pages: int = 1,
    status_filter_set: set[str] | None = None,
) -> dict[str, Any]:
    """Pull recent orders from WooCommerce.
    
    Args:
        limit: Number of orders to fetch
        dry_run: If True, don't create invoices
        force: Force recreation (delete existing mappings)
        allow_update: Allow updating existing invoices
        is_historical: True for historical migration (completed/cancelled only, marked as paid)
                      False for live orders (all statuses, marked as unpaid)
        status: Optional WooCommerce status filter
        after: Optional WooCommerce lower timestamp bound (ISO 8601)
        before: Optional WooCommerce upper timestamp bound (ISO 8601)
        modified_after: Optional WooCommerce lower modified timestamp bound (ISO 8601)
        modified_before: Optional WooCommerce upper modified timestamp bound (ISO 8601)
        orderby: Optional WooCommerce sort field
        order: Optional WooCommerce sort direction
        max_pages: Maximum pages to scan from WooCommerce
    """
    settings = frappe.get_single("WooCommerce Settings")
    ensure_custom_fields()

    client = WooClient(
        base_url=settings.base_url,
        consumer_key=settings.consumer_key,
        consumer_secret=settings.get_password("consumer_secret"),
    )

    params: dict[str, Any] = {"per_page": max(1, min(int(limit), 100))}
    effective_status = status
    if is_historical and not effective_status:
        effective_status = "completed,cancelled,refunded"
    if effective_status:
        params["status"] = effective_status
    if after:
        params["after"] = after
    if before:
        params["before"] = before
    if modified_after:
        params["modified_after"] = modified_after
    if modified_before:
        params["modified_before"] = modified_before
    if orderby:
        params["orderby"] = orderby
    if order:
        params["order"] = order

    try:
        orders, pages_fetched, total_pages = _list_orders_window(
            client,
            params=params,
            max_pages=max_pages,
        )
    except WooTransientError as exc:
        detail = _transient_window_skip(
            exc, operation="pull_recent_orders_phase1", params=params, max_pages=max_pages
        )
        return {
            "orders_fetched": 0,
            "orders_fetched_raw": 0,
            "filtered_out": 0,
            "pages_fetched": 0,
            "total_pages": 0,
            "processed": 0,
            "created": 0,
            "skipped": 0,
            "errors": 1,
            "results_sample": [],
            "dry_run": dry_run,
            "force": force,
            "allow_update": allow_update,
            "is_historical": is_historical,
            "status": effective_status,
            "after": after,
            "before": before,
            "modified_after": modified_after,
            "modified_before": modified_before,
            "orderby": orderby,
            "order": order,
            "max_pages": max_pages,
            "skip_reasons": {},
            "fetched_order_ids_sample": [],
            # No orders were read, so leave the cursor untouched and retry next run.
            "latest_seen_modified_gmt": None,
            "latest_seen_order_id": None,
            "transient_skip": True,
            "transient_error": detail,
        }
    orders_fetched_raw = len(orders)
    if status_filter_set:
        orders = [
            o for o in orders
            if _normalize_woo_status(o.get("status")) in status_filter_set
        ]
    metrics: dict[str, Any] = {
        "orders_fetched": len(orders),
        "orders_fetched_raw": orders_fetched_raw,
        "filtered_out": orders_fetched_raw - len(orders),
        "pages_fetched": pages_fetched,
        "total_pages": total_pages,
        "processed": 0,
        "created": 0,
        "skipped": 0,
        "errors": 0,
        "results_sample": [],
        "dry_run": dry_run,
        "force": force,
        "allow_update": allow_update,
        "is_historical": is_historical,
        "status": effective_status,
        "after": after,
        "before": before,
        "modified_after": modified_after,
        "modified_before": modified_before,
        "orderby": orderby,
        "order": order,
        "max_pages": max_pages,
    }
    skip_reasons: dict[str, int] = {}
    latest_seen_modified: datetime | None = None
    latest_seen_order_id = 0

    for o in orders:
        modified_at, order_id = _extract_order_cursor(o)
        if modified_at is not None:
            if latest_seen_modified is None or modified_at > latest_seen_modified:
                latest_seen_modified = modified_at
                latest_seen_order_id = order_id
            elif modified_at == latest_seen_modified and order_id > latest_seen_order_id:
                latest_seen_order_id = order_id

        result = (
            process_order_phase1(o, settings, allow_update=allow_update, is_historical=is_historical)
            if not dry_run else {"status": "dry_run", "woo_order_id": o.get("id")}
        )
        # Mirror the order's Woo notes onto the invoice (F-21). Gated on the
        # result carrying an invoice, which is true for every outcome that
        # actually looked at one — created, updated, submitted_frozen,
        # out_for_delivery_locked, needs_manual_review — and false for the
        # "unchanged"/"already_mapped" fast path, so a quiet poll costs nothing.
        # Enqueued after commit, so a store hiccup can never affect the order.
        if not dry_run and not is_historical and result.get("invoice"):
            enqueue_woo_order_note_sync(o, result["invoice"], settings=settings)
        if not dry_run and result.get("status") != "error":
            frappe.db.commit()
        metrics["processed"] += 1
        if result["status"] in ("created", "updated"):
            metrics["created"] += 1
        elif result["status"] == "error":
            metrics["errors"] += 1
        elif result["status"] in ("skipped", "dry_run"):
            metrics["skipped"] += 1
            if result["status"] == "skipped":
                reason = str(result.get("reason") or "unknown")
                skip_reasons[reason] = skip_reasons.get(reason, 0) + 1
        if len(metrics["results_sample"]) < 10:
            metrics["results_sample"].append(result)

    metrics["skip_reasons"] = skip_reasons
    metrics["fetched_order_ids_sample"] = [o.get("id") for o in orders[:20] if o.get("id") is not None]
    metrics["latest_seen_modified_gmt"] = (
        _format_datetime_for_woo(latest_seen_modified) if latest_seen_modified is not None else None
    )
    metrics["latest_seen_order_id"] = latest_seen_order_id or None

    return metrics


def _enqueue_order_window_events(
    *,
    settings: Any,
    event_type: str,
    limit: int = 100,
    status: str | None = None,
    after: str | None = None,
    before: str | None = None,
    modified_after: str | None = None,
    modified_before: str | None = None,
    orderby: str | None = None,
    order: str | None = None,
    max_pages: int = 1,
    status_filter_set: set[str] | None = None,
) -> dict[str, Any]:
    from jarz_woocommerce_integration.services import sync_events

    ensure_custom_fields()
    client = WooClient(
        base_url=settings.base_url,
        consumer_key=settings.consumer_key,
        consumer_secret=settings.get_password("consumer_secret"),
    )

    params: dict[str, Any] = {"per_page": max(1, min(int(limit), 100))}
    if status:
        params["status"] = status
    if after:
        params["after"] = after
    if before:
        params["before"] = before
    if modified_after:
        params["modified_after"] = modified_after
    if modified_before:
        params["modified_before"] = modified_before
    if orderby:
        params["orderby"] = orderby
    if order:
        params["order"] = order

    try:
        orders, pages_fetched, total_pages = _list_orders_window(
            client,
            params=params,
            max_pages=max_pages,
        )
    except WooTransientError as exc:
        detail = _transient_window_skip(
            exc, operation=f"enqueue_order_window_events:{event_type}", params=params, max_pages=max_pages
        )
        return {
            "orders_fetched": 0,
            "orders_fetched_raw": 0,
            "filtered_out": 0,
            "pages_fetched": 0,
            "total_pages": 0,
            "queued": 0,
            "errors": 1,
            "results_sample": [],
            "status": status,
            "after": after,
            "before": before,
            "modified_after": modified_after,
            "modified_before": modified_before,
            "orderby": orderby,
            "order": order,
            "max_pages": max_pages,
            "fetched_order_ids_sample": [],
            # No orders were read, so leave the cursor untouched and retry next run.
            "latest_seen_modified_gmt": None,
            "latest_seen_order_id": None,
            "transient_skip": True,
            "transient_error": detail,
        }
    orders_fetched_raw = len(orders)
    if status_filter_set:
        orders = [
            item for item in orders
            if _normalize_woo_status(item.get("status")) in status_filter_set
        ]

    metrics: dict[str, Any] = {
        "orders_fetched": len(orders),
        "orders_fetched_raw": orders_fetched_raw,
        "filtered_out": orders_fetched_raw - len(orders),
        "pages_fetched": pages_fetched,
        "total_pages": total_pages,
        "queued": 0,
        "errors": 0,
        "results_sample": [],
        "status": status,
        "after": after,
        "before": before,
        "modified_after": modified_after,
        "modified_before": modified_before,
        "orderby": orderby,
        "order": order,
        "max_pages": max_pages,
    }
    metrics["unchanged"] = 0
    metrics["already_handled"] = 0
    metrics["deferred_to_sweeper"] = 0
    latest_seen_modified: datetime | None = None
    latest_seen_order_id = 0
    territory_state_cache: dict = {}

    for order_payload in orders:
        modified_at, order_id = _extract_order_cursor(order_payload)
        if modified_at is not None:
            if latest_seen_modified is None or modified_at > latest_seen_modified:
                latest_seen_modified = modified_at
                latest_seen_order_id = order_id
            elif modified_at == latest_seen_modified and order_id > latest_seen_order_id:
                latest_seen_order_id = order_id

        try:
            # A touched-but-identical order needs no event at all.
            if _polled_order_is_unchanged(order_payload, territory_state_cache=territory_state_cache):
                metrics["unchanged"] += 1
                continue
            event = sync_events.create_inbound_order_reference_event(
                order_id=order_payload.get("id"),
                event_type=event_type,
                status=order_payload.get("status"),
                modified_gmt=order_payload.get("date_modified_gmt") or order_payload.get("date_modified"),
            )
            # The overlap window re-reads orders every run; their event already
            # exists and, once finished, re-queuing it is pure worker overhead.
            if getattr(event, "status", None) in sync_events.TERMINAL_STATUSES:
                metrics["already_handled"] += 1
                continue
            if not sync_events.enqueue_sync_event(event.name, after_commit=False):
                metrics["deferred_to_sweeper"] += 1
                continue
            metrics["queued"] += 1
            if len(metrics["results_sample"]) < 10:
                metrics["results_sample"].append(
                    {
                        "woo_order_id": order_payload.get("id"),
                        "event_name": event.name,
                        "status": getattr(event, "status", None),
                        "event_type": event_type,
                    }
                )
        except Exception:
            metrics["errors"] += 1
            if len(metrics["results_sample"]) < 10:
                metrics["results_sample"].append(
                    {
                        "woo_order_id": order_payload.get("id"),
                        "status": "error",
                        "reason": frappe.get_traceback(),
                    }
                )

    metrics["fetched_order_ids_sample"] = [o.get("id") for o in orders[:20] if o.get("id") is not None]
    metrics["latest_seen_modified_gmt"] = (
        _format_datetime_for_woo(latest_seen_modified) if latest_seen_modified is not None else None
    )
    metrics["latest_seen_order_id"] = latest_seen_order_id or None
    frappe.db.commit()
    return metrics


def pull_single_order_phase1(order_id: int | str, dry_run: bool = False, force: bool = False, allow_update: bool = True) -> dict[str, Any]:
    settings = frappe.get_single("WooCommerce Settings")
    ensure_custom_fields()
    client = WooClient(
        base_url=settings.base_url,
        consumer_key=settings.consumer_key,
        consumer_secret=settings.get_password("consumer_secret"),
    )
    order = client.get_order(order_id)
    if not order:
        return {"success": False, "reason": "order_not_found", "order_id": order_id}

    # Prefer updating the existing invoice; only delete mapping if explicitly forced and no update allowed
    if force and not allow_update:
        existing = frappe.db.get_value(
            "WooCommerce Order Map", {"woo_order_id": order_id}, ["name", "status"], as_dict=True
        )
        # Deleting a retired duplicate's row would let this very pull import the
        # cancelled duplicate as a new invoice. Keep it; phase 1 skips it.
        if existing and existing.get("name") and not is_retired_duplicate_row(existing):
            frappe.delete_doc("WooCommerce Order Map", existing["name"], force=1, ignore_permissions=True)

    if dry_run:
        status_map = _map_status(order.get("status"))
        line_count = len(order.get("line_items", []) or [])
        return {
            "success": True,
            "dry_run": True,
            "order_id": order_id,
            "status_mapping": status_map,
            "line_items": line_count,
            "already_mapped": frappe.db.exists("WooCommerce Order Map", {"woo_order_id": order_id}) is not None,
        }

    result = process_order_phase1(order, settings, allow_update=allow_update)
    # Same note mirroring as the polling path — this is the route webhooks, sync
    # events, the cancellation reconcile and the manual API all come through.
    if result.get("invoice"):
        enqueue_woo_order_note_sync(order, result["invoice"], settings=settings)
    result["success"] = result.get("status") in ("created", "updated") or (
        result.get("status") == "skipped" and result.get("reason") in SKIPPED_SUCCESS_REASONS
    )
    return result


def refresh_order_contact_snapshot(order_id: int | str, *, dry_run: bool = False) -> dict[str, Any]:
    settings = frappe.get_single("WooCommerce Settings")
    ensure_custom_fields()
    client = WooClient(
        base_url=settings.base_url,
        consumer_key=settings.consumer_key,
        consumer_secret=settings.get_password("consumer_secret"),
    )
    order = client.get_order(order_id)
    if not order:
        return {"status": "skipped", "reason": "order_not_found", "woo_order_id": order_id}

    woo_id = order.get("id") or order_id
    snapshot = _extract_order_contact_snapshot(order)
    link_field = "erpnext_sales_invoice"
    try:
        cols = frappe.db.get_table_columns("WooCommerce Order Map") or []
        if link_field not in cols and "sales_invoice" in cols:
            link_field = "sales_invoice"
    except Exception:
        pass

    map_row = frappe.db.get_value(
        "WooCommerce Order Map",
        {"woo_order_id": woo_id},
        ["name", link_field, "status"],
        as_dict=True,
    )
    if not map_row:
        return {"status": "skipped", "reason": "not_mapped", "woo_order_id": woo_id}
    if is_retired_duplicate_row(map_row):
        # The duplicate's contact data must not be written onto the real invoice.
        return {
            "status": "skipped",
            "reason": RETIRED_DUPLICATE_REASON,
            "woo_order_id": woo_id,
            "order_map": map_row.get("name"),
        }

    invoice_name = map_row.get(link_field)
    if not invoice_name:
        return {
            "status": "skipped",
            "reason": "no_invoice_link",
            "woo_order_id": woo_id,
            "order_map": map_row.get("name"),
        }

    invoice_values = {"customer_name": snapshot.get("customer_name") or ""}
    for fieldname in ORDER_CONTACT_SNAPSHOT_FIELDS:
        invoice_values[fieldname] = snapshot.get(fieldname) or ""

    current_invoice = frappe.db.get_value(
        "Sales Invoice",
        invoice_name,
        list(invoice_values.keys()),
        as_dict=True,
    )
    invoice_updates = _collect_changed_values(current_invoice, invoice_values)

    map_values = _build_order_map_snapshot_values(
        order,
        snapshot,
        link_field=link_field,
        invoice_name=invoice_name,
    )
    map_values.pop("synced_on", None)
    current_map = frappe.db.get_value(
        "WooCommerce Order Map",
        map_row["name"],
        list(map_values.keys()),
        as_dict=True,
    )
    map_updates = _collect_changed_values(current_map, map_values)

    result = {
        "status": "updated" if invoice_updates or map_updates else "skipped",
        "reason": None if invoice_updates or map_updates else "unchanged",
        "woo_order_id": woo_id,
        "invoice": invoice_name,
        "order_map": map_row["name"],
        "dry_run": dry_run,
        "invoice_fields_updated": sorted(invoice_updates.keys()),
        "map_fields_updated": sorted(map_updates.keys()),
    }
    if dry_run or (not invoice_updates and not map_updates):
        return result

    if invoice_updates:
        frappe.db.set_value(
            "Sales Invoice",
            invoice_name,
            invoice_updates,
            update_modified=False,
        )
    if map_updates:
        map_updates["synced_on"] = frappe.utils.now_datetime()
        frappe.db.set_value(
            "WooCommerce Order Map",
            map_row["name"],
            map_updates,
            update_modified=True,
        )
    frappe.db.commit()
    return result


def backfill_order_contact_snapshots_by_ids(
    order_ids: list[int | str] | tuple[int | str, ...] | str,
    *,
    dry_run: bool = False,
) -> dict[str, Any]:
    if isinstance(order_ids, str):
        parsed_ids = [part.strip() for part in order_ids.split(",") if part.strip()]
    else:
        parsed_ids = [str(order_id).strip() for order_id in order_ids if str(order_id).strip()]

    results: list[dict[str, Any]] = []
    summary = {
        "requested": len(parsed_ids),
        "processed": 0,
        "updated": 0,
        "skipped": 0,
        "errors": 0,
        "results": results,
        "dry_run": dry_run,
    }

    for order_id in parsed_ids:
        try:
            result = refresh_order_contact_snapshot(order_id, dry_run=dry_run)
        except Exception:
            result = {
                "status": "error",
                "reason": frappe.get_traceback(),
                "woo_order_id": order_id,
                "dry_run": dry_run,
            }
        results.append(result)
        summary["processed"] += 1
        if result.get("status") == "updated":
            summary["updated"] += 1
        elif result.get("status") == "error":
            summary["errors"] += 1
        else:
            summary["skipped"] += 1

    return summary


def backfill_orders_by_ids_phase1(
    order_ids: list[int | str] | tuple[int | str, ...] | str,
    *,
    dry_run: bool = False,
    force: bool = False,
    allow_update: bool = True,
) -> dict[str, Any]:
    if isinstance(order_ids, str):
        parsed_ids = [part.strip() for part in order_ids.split(",") if part.strip()]
    else:
        parsed_ids = [str(order_id).strip() for order_id in order_ids if str(order_id).strip()]

    results: list[dict[str, Any]] = []
    summary = {
        "requested": len(parsed_ids),
        "processed": 0,
        "created": 0,
        "updated": 0,
        "skipped": 0,
        "errors": 0,
        "results": results,
        "dry_run": dry_run,
        "force": force,
        "allow_update": allow_update,
    }

    for order_id in parsed_ids:
        result = pull_single_order_phase1(
            order_id=order_id,
            dry_run=dry_run,
            force=force,
            allow_update=allow_update,
        )
        results.append(result)
        summary["processed"] += 1
        status = result.get("status")
        if status == "created":
            summary["created"] += 1
        elif status == "updated":
            summary["updated"] += 1
        elif status == "error":
            summary["errors"] += 1
        else:
            summary["skipped"] += 1

    return summary


def reconcile_recent_orders_phase1(
    lookback_minutes: int | None = None,
    *,
    dry_run: bool = False,
    statuses: str | None = None,
    max_pages: int | None = None,
    allow_update: bool = True,
) -> dict[str, Any]:
    settings = frappe.get_single("WooCommerce Settings")
    ensure_custom_fields()

    effective_lookback = max(
        1,
        int(
            lookback_minutes
            or _get_setting_int(
                settings,
                "order_reconcile_lookback_minutes",
                DEFAULT_RECONCILE_LOOKBACK_MINUTES,
            )
        ),
    )
    effective_max_pages = max(
        1,
        int(
            max_pages
            or _get_setting_int(
                settings,
                "order_reconcile_max_pages",
                DEFAULT_RECONCILE_MAX_PAGES,
            )
        ),
    )
    modified_after = _format_datetime_for_woo(
        datetime.now(timezone.utc) - timedelta(minutes=effective_lookback)
    )
    effective_api_status = RECONCILE_API_STATUS_FILTER if not statuses else statuses
    effective_filter_set = set(RECONCILE_TARGET_WOO_STATUSES) if not statuses else None
    result = pull_recent_orders_phase1(
        limit=100,
        dry_run=dry_run,
        force=False,
        allow_update=allow_update,
        is_historical=False,
        status=effective_api_status,
        modified_after=modified_after,
        orderby="modified",
        order="asc",
        max_pages=effective_max_pages,
        status_filter_set=effective_filter_set,
    )
    result["lookback_minutes"] = effective_lookback
    return result


def _run_order_cursor_sync(
    *,
    cursor_name: str,
    operation: str,
    event_name: str,
    error_event: str,
    status: str | None,
    status_filter_set: set[str] | None = None,
    overlap_field: str,
    default_overlap_minutes: int,
    pages_field: str,
    default_max_pages: int,
    bootstrap_lookback_minutes: int,
) -> dict[str, Any]:
    settings = frappe.get_single("WooCommerce Settings")
    ensure_custom_fields()

    from jarz_woocommerce_integration.services import sync_events

    overlap_minutes = _get_setting_int(settings, overlap_field, default_overlap_minutes)
    max_pages = _get_setting_int(settings, pages_field, default_max_pages)
    cursor_before_dt, cursor_before_order_id = _get_order_sync_cursor(settings, cursor_name)

    if cursor_before_dt is not None:
        modified_after_dt = cursor_before_dt - timedelta(minutes=overlap_minutes)
        cold_start = False
    else:
        modified_after_dt = datetime.now(timezone.utc) - timedelta(
            minutes=max(overlap_minutes, bootstrap_lookback_minutes)
        )
        cold_start = True

    started_on = frappe.utils.now_datetime()
    log_doc = create_sync_log_entry(
        operation,
        "Started",
        {
            "cursor_name": cursor_name,
            "status": status,
            "status_filter_set": sorted(status_filter_set) if status_filter_set else None,
            "overlap_minutes": overlap_minutes,
            "max_pages": max_pages,
            "cold_start": cold_start,
            "modified_after": _format_datetime_for_woo(modified_after_dt),
        },
        started_on=started_on,
    )

    try:
        use_events = sync_events.should_use_order_polling_events(settings)

        def read_window(window_start: datetime) -> dict[str, Any]:
            if use_events:
                return _enqueue_order_window_events(
                    settings=settings,
                    event_type="order_poll",
                    limit=100,
                    status=status,
                    modified_after=_format_datetime_for_woo(window_start),
                    orderby="modified",
                    order="asc",
                    max_pages=max_pages,
                    status_filter_set=status_filter_set,
                )
            return pull_recent_orders_phase1(
                limit=100,
                dry_run=False,
                force=False,
                allow_update=True,
                is_historical=False,
                status=status,
                modified_after=_format_datetime_for_woo(window_start),
                orderby="modified",
                order="asc",
                max_pages=max_pages,
                status_filter_set=status_filter_set,
            )

        result = read_window(modified_after_dt)
        if cursor_before_dt is not None and _window_saturated_without_progress(result, cursor_before_dt):
            # The overlap alone holds more orders than one run may read, so
            # re-reading it can never move the cursor: on 2026-10-04 a store-wide
            # touch put ~11,700 orders inside 15 minutes and the poll re-read the
            # same 600 every 2 minutes for 16 hours, blind to every newer order.
            # Read strictly after the cursor instead (Woo's modified_after is
            # exclusive), which always makes progress.
            frappe.logger().warning({
                "event": "woo_order_cursor_overlap_saturated",
                "cursor_name": cursor_name,
                "cursor_before": _format_datetime_for_woo(cursor_before_dt),
                "overlap_minutes": overlap_minutes,
                "max_pages": max_pages,
                "total_pages": result.get("total_pages"),
            })
            overlap_result = result
            result = read_window(cursor_before_dt)
            result["overlap_saturated"] = True
            result["overlap_pass"] = {
                key: overlap_result.get(key)
                for key in ("orders_fetched", "queued", "unchanged", "already_handled", "errors", "total_pages")
            }
        result.update(
            {
                "cursor_name": cursor_name,
                "cursor_before_modified_gmt": (
                    _format_datetime_for_woo(cursor_before_dt) if cursor_before_dt is not None else None
                ),
                "cursor_before_order_id": cursor_before_order_id or None,
                "cold_start": cold_start,
                "overlap_minutes": overlap_minutes,
            }
        )

        _update_order_sync_cursor_from_metrics(settings, cursor_name, result)
        frappe.db.commit()

        cursor_after_dt, cursor_after_order_id = _get_order_sync_cursor(settings, cursor_name)
        result["cursor_after_modified_gmt"] = (
            _format_datetime_for_woo(cursor_after_dt) if cursor_after_dt is not None else None
        )
        result["cursor_after_order_id"] = cursor_after_order_id or None

        log_status = "Partial" if result.get("errors") else "Success"
        finish_sync_log_entry(log_doc, log_status, result, started_on=started_on)
        frappe.logger().info({"event": event_name, "result": result})
        return result
    except Exception:  # noqa: BLE001
        finish_sync_log_entry(
            log_doc,
            "Failed",
            "Exception",
            traceback=frappe.get_traceback(),
            started_on=started_on,
        )
        frappe.logger().error({"event": error_event, "traceback": frappe.get_traceback()})
        raise


def sync_orders_cron_phase1():  # pragma: no cover - scheduler entry for live orders
    """Cron job for live order sync (every 2 minutes).
    
    Fetches recent orders, skips pending payment, creates unpaid submitted invoices.
    Guarded by WooCommerce Settings → Enable Inbound Order Sync.
    """
    if not frappe.db.get_single_value("WooCommerce Settings", "enable_inbound_orders"):
        return
    try:
        _run_order_cursor_sync(
            cursor_name="live",
            operation="CronLive",
            event_name="woo_order_sync_live",
            error_event="woo_order_sync_live_error",
            status=None,
            overlap_field="live_order_overlap_minutes",
            default_overlap_minutes=DEFAULT_LIVE_ORDER_OVERLAP_MINUTES,
            pages_field="live_order_max_pages",
            default_max_pages=DEFAULT_LIVE_ORDER_MAX_PAGES,
            bootstrap_lookback_minutes=DEFAULT_LIVE_BOOTSTRAP_LOOKBACK_MINUTES,
        )
    except Exception:  # noqa: BLE001
        return


def sync_cancelled_orders_cron():  # pragma: no cover - scheduler entry for cancelled/refunded orders
    """Catch cancelled/refunded Woo orders that fall outside the short live polling window."""
    if not frappe.db.get_single_value("WooCommerce Settings", "enable_inbound_orders"):
        return
    try:
        _run_order_cursor_sync(
            cursor_name="cancelled",
            operation="CronCancelled",
            event_name="woo_order_sync_cancelled",
            error_event="woo_order_sync_cancelled_error",
            status=RECONCILE_API_STATUS_FILTER,
            status_filter_set=set(CANCELLED_CURSOR_TARGET_WOO_STATUSES),
            overlap_field="cancelled_order_overlap_minutes",
            default_overlap_minutes=DEFAULT_CANCELLED_ORDER_OVERLAP_MINUTES,
            pages_field="cancelled_order_max_pages",
            default_max_pages=DEFAULT_CANCELLED_ORDER_MAX_PAGES,
            bootstrap_lookback_minutes=DEFAULT_CANCELLED_BOOTSTRAP_LOOKBACK_MINUTES,
        )
    except Exception:  # noqa: BLE001
        return


#: How far back the deleted-order sweep looks, and how many rows it probes per run.
#: Each row costs one Woo GET, so this is deliberately bounded.
DELETED_ORDER_RECONCILE_LOOKBACK_DAYS = 14
DELETED_ORDER_RECONCILE_MAX_ROWS = 200


def reconcile_deleted_orders_cron():  # pragma: no cover - scheduler entry for deleted orders
    """Catch Woo orders that were trashed or permanently deleted.

    Neither case is reachable through the cancelled-order poll:

    * a **permanent delete** removes the order outright, so it can never appear
      in a list response again;
    * a **trash** sets ``status="trash"``, and Woo's ``status=any`` filter
      explicitly excludes trashed posts.

    So the deletion was never observed at all and the ERPNext invoice stayed
    submitted and outstanding — phantom AR with nothing to reconcile it against,
    and unlike the cancel path not even a manual-review flag was raised. This
    sweep probes recent Order Map rows directly instead of listing.

    Disposition reuses :func:`_handle_terminal_status_on_submitted_invoice`, so
    the policy is identical to a Woo cancellation: jarz_pos's ``before_cancel``
    hook permits a pre-dispatch cancel and refuses a dispatched one, which gets
    flagged for a human rather than silently dropped.
    """
    if not frappe.db.get_single_value("WooCommerce Settings", "enable_inbound_orders"):
        return None

    started_on = frappe.utils.now_datetime()
    summary: dict[str, Any] = {
        "probed": 0, "trashed": 0, "deleted": 0,
        "cancelled": 0, "flagged": 0, "skipped_transient": 0, "errors": 0,
        "acted": [],
    }

    try:
        settings = frappe.get_single("WooCommerce Settings")
        client = WooClient(
            base_url=str(getattr(settings, "base_url", "") or "").rstrip("/"),
            consumer_key=str(getattr(settings, "consumer_key", "") or ""),
            consumer_secret=settings.get_password("consumer_secret"),
            api_version=getattr(settings, "api_version", "v3") or "v3",
        )

        cutoff = frappe.utils.add_days(started_on, -DELETED_ORDER_RECONCILE_LOOKBACK_DAYS)
        rows = frappe.get_all(
            "WooCommerce Order Map",
            filters={
                "synced_on": [">=", cutoff],
                "needs_manual_review": 0,
                "erpnext_sales_invoice": ["is", "set"],
            },
            fields=["name", "woo_order_id", "erpnext_sales_invoice", "status"],
            order_by="synced_on desc",
            limit_page_length=DELETED_ORDER_RECONCILE_MAX_ROWS,
        )

        for row in rows:
            # A retired duplicate is cancelled/trashed on the store on purpose,
            # and its row links the REAL invoice: acting on it would cancel or
            # relabel a delivered, paid invoice. Filtered here rather than in the
            # get_all filters because a `!=` filter drops rows whose status is
            # NULL on some Frappe query paths, and those are live orders.
            if is_retired_duplicate_status(row.get("status")):
                continue
            woo_id = int(row.get("woo_order_id") or 0)
            invoice_name = str(row.get("erpnext_sales_invoice") or "")
            if not woo_id or not invoice_name:
                continue

            summary["probed"] += 1
            try:
                order = client.get(f"orders/{woo_id}")
            except WooTransientError:
                # Store hiccup. NEVER treat an unreachable store as a deletion —
                # that would cancel live invoices during an outage.
                summary["skipped_transient"] += 1
                continue
            except WooAPIError as err:
                if getattr(err, "status_code", 0) != 404:
                    summary["skipped_transient"] += 1
                    continue
                disposition = "deleted"
            else:
                if str((order or {}).get("status") or "").strip().lower() != "trash":
                    continue
                disposition = "trashed"

            summary[disposition] += 1

            if not frappe.db.exists("Sales Invoice", invoice_name):
                continue
            inv = frappe.get_doc("Sales Invoice", invoice_name)
            if inv.docstatus == 2:
                continue  # already cancelled; nothing owed
            if _is_fully_returned_in_erpnext(inv):
                continue  # the return already reversed it; nothing owed

            if inv.docstatus == 0:
                # A draft never hit the GL, so there is no phantom AR to undo.
                # Flag it rather than deleting data on a human's behalf.
                _flag_order_map_for_manual_review(
                    woo_id=woo_id, invoice_name=invoice_name,
                    reason=f"WooCommerce order #{woo_id} was {disposition}; the draft invoice is still open.",
                )
                summary["flagged"] += 1
            else:
                before = inv.docstatus
                _handle_terminal_status_on_submitted_invoice(
                    inv=inv, woo_id=woo_id, woo_status=disposition,
                )
                after = frappe.db.get_value("Sales Invoice", invoice_name, "docstatus")
                if after == 2 and before == 1:
                    summary["cancelled"] += 1
                else:
                    summary["flagged"] += 1

            summary["acted"].append(
                {"woo_order_id": woo_id, "invoice": invoice_name, "disposition": disposition}
            )
            frappe.db.commit()

    except Exception:  # noqa: BLE001
        summary["errors"] += 1
        frappe.log_error(frappe.get_traceback(), "reconcile_deleted_orders_cron failed")

    status = "Error" if summary["errors"] else ("Partial" if summary["skipped_transient"] else "Success")
    create_sync_log_entry("CronDeleted", status, summary, started_on=started_on)
    return summary


def reconcile_recent_orders_cron():  # pragma: no cover - scheduler entry for missed orders
    """Hourly recovery sweep that backfills any Woo orders missed by webhook or live cron."""
    if not frappe.db.get_single_value("WooCommerce Settings", "enable_inbound_orders"):
        return

    settings = frappe.get_single("WooCommerce Settings")
    lookback_minutes = _get_setting_int(
        settings,
        "order_reconcile_lookback_minutes",
        DEFAULT_RECONCILE_LOOKBACK_MINUTES,
    )
    max_pages = _get_setting_int(
        settings,
        "order_reconcile_max_pages",
        DEFAULT_RECONCILE_MAX_PAGES,
    )

    started_on = frappe.utils.now_datetime()
    log_doc = create_sync_log_entry(
        "Reconcile",
        "Started",
        {
            "lookback_minutes": lookback_minutes,
            "max_pages": max_pages,
            "api_status_filter": RECONCILE_API_STATUS_FILTER,
            "target_statuses": list(RECONCILE_TARGET_WOO_STATUSES),
        },
        started_on=started_on,
    )

    try:
        from jarz_woocommerce_integration.services import sync_events

        if sync_events.should_use_reconcile_events(settings):
            result = _enqueue_order_window_events(
                settings=settings,
                event_type="order_reconcile",
                limit=100,
                status=RECONCILE_API_STATUS_FILTER,
                modified_after=_format_datetime_for_woo(
                    datetime.now(timezone.utc) - timedelta(minutes=lookback_minutes)
                ),
                orderby="modified",
                order="asc",
                max_pages=max_pages,
                status_filter_set=set(RECONCILE_TARGET_WOO_STATUSES),
            )
            result["lookback_minutes"] = lookback_minutes
        else:
            result = reconcile_recent_orders_phase1(
                lookback_minutes=lookback_minutes,
                dry_run=False,
                max_pages=max_pages,
                allow_update=True,
            )
        log_status = "Partial" if result.get("errors") else "Success"
        finish_sync_log_entry(log_doc, log_status, result, started_on=started_on)
        frappe.logger().info({"event": "woo_order_sync_reconcile", "result": result})
    except Exception:  # noqa: BLE001
        finish_sync_log_entry(
            log_doc,
            "Failed",
            "Exception",
            traceback=frappe.get_traceback(),
            started_on=started_on,
        )
        frappe.logger().error({"event": "woo_order_sync_reconcile_error", "traceback": frappe.get_traceback()})


def run_pos_profile_update_cli():  # pragma: no cover
        """Convenience entry point to update latest 10 orders with POS profile mapping.

        Usage (inside container):
            bench --site <site> execute jarz_woocommerce_integration.services.order_sync.run_pos_profile_update_cli
        """
        return pull_recent_orders_phase1(limit=10, dry_run=False, force=True, allow_update=True)


# ---------------------------------------------------------------------------
# Full Historical Migration (API-triggered, background-job safe)
# ---------------------------------------------------------------------------

MIGRATION_PROGRESS_KEY = "woo_historical_migration_progress"


def _run_full_historical_migration(
    date_from: str | None = None,
    date_to: str | None = None,
    batch_size: int = 100,
    statuses: str = "any",
    start_page: int = 1,
    page_sample_interval: int = 0,
    commit_every: int = 5,
    defer_payment_entries: bool = False,
    end_page: int = 0,
    worker_id: str = "",
) -> dict:
    """Paginated migration of ALL WooCommerce orders into ERPNext.

    Designed to run as a long-running background job. Progress is written to
    Redis so callers can poll ``migration_progress()``.

    Args:
        date_from: ISO date string (YYYY-MM-DD) – only orders created after this date.
        date_to:   ISO date string (YYYY-MM-DD) – only orders created before this date.
        batch_size: Orders per page (max 100 per WooCommerce API).
        statuses: Comma-separated Woo statuses, or "any" for all.
        start_page: Page number to start from (for resuming interrupted migrations).
        page_sample_interval: When > 0, only process every Nth page (skip API fetch
            for others). Use for sampled test runs — e.g. 5 means process pages
            1, 6, 11, 16... covering ~20% of orders across all time frames.
            Default 0 = process every page (full migration).
        commit_every: Commit the DB transaction every N processed pages (default 5).
            Reduces DB commit overhead significantly vs per-page commits.
            On crash, at most commit_every * batch_size orders must be re-processed.
        defer_payment_entries: When True, skip Payment Entry creation during order
            processing. Run _batch_create_payment_entries() as a separate pass after
            all pages are complete. Eliminates ~50% of doc-creation overhead for
            completed orders.
        end_page: Stop after processing this page number (0 = no limit, process all
            pages). Use with worker_id for parallel multi-worker runs where each
            worker covers a distinct page range.
        worker_id: Optional identifier for parallel runs. When set, progress is written
            to Redis key ``woo_historical_migration_progress:{worker_id}`` instead of
            the default key, allowing multiple workers to run simultaneously.
            Use get_parallel_migration_progress() to aggregate all worker stats.
    """
    import gc
    import time as _time

    sample_mode = int(page_sample_interval) > 0
    sample_interval = int(page_sample_interval) if sample_mode else 1
    commit_every = max(1, int(commit_every))
    end_page = int(end_page)

    settings = frappe.get_single("WooCommerce Settings")
    ensure_custom_fields()

    # Suppress Frappe non-essential hooks during bulk migration:
    # - in_migrate: skips notifications, document following, route conflict checks, server scripts
    # NOTE: in_import is intentionally NOT set — it suppresses set_missing_values() in ERPNext's
    # SellingController which causes SI fields (selling_price_list, price_list_currency,
    # plc_conversion_rate) to be empty, failing mandatory validation.
    _prev_in_migrate = getattr(frappe.flags, "in_migrate", False)
    frappe.flags.in_migrate = True

    # Choose Redis progress key: worker-scoped for parallel runs, default for serial
    progress_key = (
        f"{MIGRATION_PROGRESS_KEY}:{worker_id.strip()}"
        if worker_id and worker_id.strip()
        else MIGRATION_PROGRESS_KEY
    )

    client = WooClient(
        base_url=settings.base_url,
        consumer_key=settings.consumer_key,
        consumer_secret=settings.get_password("consumer_secret"),
    )

    # Pre-load all lookup tables into memory for fast dict-based resolution
    company = getattr(settings, "default_company", None) or frappe.defaults.get_global_default("company")
    cache = MigrationCache(company=company)
    cache.load()
    frappe.logger().info(
        f"MigrationCache loaded: {len(cache.sku_to_item)} items, "
        f"{len(cache.item_prices)} prices, {len(cache.bundle_map)} bundles, "
        f"{len(cache.territory_chain)} territories, {len(cache.order_map_set)} existing maps, "
        f"{len(cache.company_accounts)} accounts, {len(cache.item_groups)} item_groups"
    )

    # Build base params
    base_params: dict = {
        "per_page": min(int(batch_size), 100),
        "orderby": "date",
        "order": "asc",  # oldest first so we fill history chronologically
    }
    if statuses and statuses != "any":
        base_params["status"] = statuses
    if date_from:
        base_params["after"] = f"{date_from}T00:00:00"
    if date_to:
        base_params["before"] = f"{date_to}T23:59:59"

    # First request to learn total counts
    base_params["page"] = int(start_page)
    orders, total_count, total_pages = client.list_orders_with_meta(params=base_params)

    stats = {
        "total_woo_orders": total_count,
        "total_pages": total_pages,
        "orders_fetched": 0,
        "processed": 0,
        "created": 0,
        "skipped": 0,
        "errors": 0,
        "error_details": [],
        "pages_processed": 0,
        "pages_skipped": 0,
        "last_completed_page": 0,
        "start_page": int(start_page),
        "end_page": end_page or total_pages,
        "batch_size": int(batch_size),
        "sample_mode": sample_mode,
        "page_sample_interval": int(page_sample_interval),
        "defer_payment_entries": bool(defer_payment_entries),
        "worker_id": worker_id or "",
        "date_from": date_from,
        "date_to": date_to,
        "statuses": statuses,
        "started_at": frappe.utils.now_datetime().isoformat(),
        "finished_at": None,
        "running": True,
    }

    def _save_progress():
        try:
            from frappe.utils.background_jobs import get_redis_conn
            r = get_redis_conn()
            import json as _json
            r.set(progress_key, _json.dumps(stats, default=str), ex=86400)
        except Exception:
            pass

    def _process_page(page_orders: list[dict], page_num: int):
        stats["orders_fetched"] += len(page_orders)
        for o in page_orders:
            try:
                result = process_order_phase1(
                    o, settings,
                    allow_update=False,
                    is_historical=True,
                    cache=cache,
                    skip_payment_entry=bool(defer_payment_entries),
                )
                stats["processed"] += 1
                st = result.get("status", "")
                if st in ("created", "updated"):
                    stats["created"] += 1
                elif st == "error":
                    stats["errors"] += 1
                    if len(stats["error_details"]) < 50:
                        stats["error_details"].append({
                            "woo_order_id": result.get("woo_order_id"),
                            "reason": result.get("reason", ""),
                        })
                else:
                    stats["skipped"] += 1
            except Exception as exc:
                stats["processed"] += 1
                stats["errors"] += 1
                wid = o.get("id")
                frappe.log_error(f"Migration error order {wid}: {exc}", "Historical Migration")
                if len(stats["error_details"]) < 50:
                    stats["error_details"].append({"woo_order_id": wid, "reason": str(exc)[:200]})

        stats["pages_processed"] = page_num
        stats["last_completed_page"] = page_num

        # Lightweight GC every 20 pages
        if page_num % 20 == 0:
            try:
                gc.collect()
            except Exception:
                pass
        _save_progress()

    try:
        # Process first page (already fetched)
        _process_page(orders, int(start_page))

        # Effective last page: honour end_page cap if set
        effective_last_page = end_page if end_page > 0 else (total_pages or 1)

        # Remaining pages
        pages_since_commit = 1  # first page already processed
        for page in range(int(start_page) + 1, effective_last_page + 1):
            # Sample mode: skip pages that don't fall on the interval
            if sample_mode and (page - int(start_page)) % sample_interval != 0:
                stats["pages_skipped"] += 1
                continue

            base_params["page"] = page
            try:
                page_orders, _, _ = client.list_orders_with_meta(params=base_params)
            except Exception as fetch_err:
                frappe.log_error(f"Migration fetch error page {page}: {fetch_err}", "Historical Migration")
                stats["errors"] += 1
                continue
            if not page_orders:
                break
            _process_page(page_orders, page)
            pages_since_commit += 1

            # Commit every commit_every pages (not per-page) — reduces DB overhead
            if pages_since_commit >= commit_every:
                try:
                    frappe.db.commit()
                except Exception as commit_err:
                    frappe.log_error(
                        f"DB commit failed after page {page}: {commit_err}",
                        "Historical Migration Commit",
                    )
                pages_since_commit = 0

            # Brief pause every 10 pages to avoid overwhelming the WooCommerce API
            if page % 10 == 0:
                _time.sleep(1)
                sample_label = " [SAMPLE]" if sample_mode else ""
                worker_label = f" [worker={worker_id}]" if worker_id else ""
                frappe.logger().info(
                    f"Migration checkpoint{sample_label}{worker_label}: page {page}/{effective_last_page}, "
                    f"created={stats['created']}, skipped={stats['skipped']}, errors={stats['errors']}"
                )

        # Final commit for any remaining uncommitted pages
        try:
            frappe.db.commit()
        except Exception as commit_err:
            frappe.log_error(
                f"DB final commit failed: {commit_err}",
                "Historical Migration Commit",
            )

        stats["finished_at"] = frappe.utils.now_datetime().isoformat()
        stats["running"] = False
        _save_progress()

        frappe.logger().info({"event": "woo_full_historical_migration_complete", "stats": stats, "worker_id": worker_id})
        return stats

    finally:
        # Restore Frappe flags regardless of success or failure
        frappe.flags.in_migrate = _prev_in_migrate


def get_migration_progress() -> dict:
    """Read current migration progress from Redis (default / non-parallel key)."""
    try:
        from frappe.utils.background_jobs import get_redis_conn
        import json as _json
        r = get_redis_conn()
        raw = r.get(MIGRATION_PROGRESS_KEY)
        if raw:
            return _json.loads(raw)
    except Exception:
        pass
    return {"running": False, "message": "No migration in progress or data expired."}


def get_parallel_migration_progress() -> dict:
    """Aggregate progress across all active parallel workers.

    Scans Redis for all keys matching ``woo_historical_migration_progress:*``
    and the default key, then returns per-worker breakdown plus aggregated totals.
    Workers are considered running if any of them have ``running: True``.

    Returns a dict with:
        - ``workers``: list of per-worker progress dicts
        - ``total_created``, ``total_errors``, ``total_skipped``, ``total_fetched``
        - ``any_running``: bool — True if at least one worker is still active
        - ``all_finished``:  bool — True when all workers have ``running: False``
    """
    try:
        from frappe.utils.background_jobs import get_redis_conn
        import json as _json
        r = get_redis_conn()

        workers = []

        # Collect all worker-scoped keys
        for key in r.scan_iter(f"{MIGRATION_PROGRESS_KEY}:*"):
            raw = r.get(key)
            if raw:
                try:
                    workers.append(_json.loads(raw))
                except Exception:
                    pass

        # Also check the default key (non-parallel / single-worker run)
        raw_default = r.get(MIGRATION_PROGRESS_KEY)
        if raw_default:
            try:
                default_data = _json.loads(raw_default)
                # Only include if it's a real run (not stale empty)
                if default_data.get("started_at"):
                    workers.append(default_data)
            except Exception:
                pass

        if not workers:
            return {
                "workers": [],
                "total_created": 0,
                "total_errors": 0,
                "total_skipped": 0,
                "total_fetched": 0,
                "any_running": False,
                "all_finished": True,
                "message": "No active or recent migration workers found.",
            }

        aggregated = {
            "workers": workers,
            "total_created": sum(w.get("created", 0) for w in workers),
            "total_errors": sum(w.get("errors", 0) for w in workers),
            "total_skipped": sum(w.get("skipped", 0) for w in workers),
            "total_fetched": sum(w.get("orders_fetched", 0) for w in workers),
            "any_running": any(w.get("running", False) for w in workers),
            "all_finished": all(not w.get("running", True) for w in workers),
        }
        return aggregated

    except Exception as e:
        return {"error": str(e), "workers": [], "any_running": False, "all_finished": False}


BATCH_PE_PROGRESS_KEY = "woo_batch_pe_progress"


def _batch_create_payment_entries(
    statuses: str = "completed",
    commit_every: int = 50,
) -> dict:
    """Create Payment Entries in a single batch pass for all Woo-linked submitted
    Sales Invoices that still have an outstanding balance.

    Use after running _run_full_historical_migration(defer_payment_entries=True).
    This function is idempotent — invoices already at outstanding=0 are silently
    skipped, so it is safe to re-run if interrupted.

    Args:
        statuses: Comma-separated WooCommerce order statuses to include (default "completed").
            Only completed orders normally have Payment Entries. Other statuses are
            included as a safeguard for partial reruns.
        commit_every: Commit the DB transaction every N Payment Entries (default 50).

    Returns:
        dict with keys: created, skipped, errors, error_details, running=False.
    """
    commit_every = max(1, int(commit_every))
    status_list = [s.strip() for s in (statuses or "completed").split(",") if s.strip()]

    settings = frappe.get_single("WooCommerce Settings")
    company = getattr(settings, "default_company", None) or frappe.defaults.get_global_default("company")

    # Light cache for account lookups only — no item/territory loading needed
    cache = MigrationCache(company=company)
    cache._load_company_accounts()

    stats = {
        "created": 0,
        "skipped": 0,
        "errors": 0,
        "error_details": [],
        "statuses": statuses,
        "running": True,
        "started_at": frappe.utils.now_datetime().isoformat(),
        "finished_at": None,
    }

    def _save_pe_progress():
        try:
            from frappe.utils.background_jobs import get_redis_conn
            import json as _json
            r = get_redis_conn()
            r.set(BATCH_PE_PROGRESS_KEY, _json.dumps(stats, default=str), ex=86400)
        except Exception:
            pass

    _save_pe_progress()

    # Fetch all Woo-linked submitted invoices with outstanding > 0 for the target statuses
    # Join via WooCommerce Order Map to filter by WooCommerce status
    try:
        placeholders = ", ".join(["%s"] * len(status_list))
        rows = frappe.db.sql(
            f"""
            SELECT si.name, si.customer, si.outstanding_amount, si.grand_total,
                   si.custom_payment_method, si.posting_date, si.company,
                   wm.status as woo_status
            FROM `tabSales Invoice` si
            JOIN `tabWooCommerce Order Map` wm ON wm.erpnext_sales_invoice = si.name
            WHERE si.docstatus = 1
              AND IFNULL(si.outstanding_amount, 0) > 0
              AND si.woo_order_id IS NOT NULL
              AND wm.status IN ({placeholders})
              AND IFNULL(wm.status, '') != %s
            ORDER BY si.posting_date ASC, si.name ASC
            """,
            # Retired duplicates link the real invoice; their status must never
            # drive a payment on it (and would double-list the invoice).
            tuple(status_list) + (RETIRED_DUPLICATE_MAP_STATUS,),
            as_dict=True,
        )
    except Exception as fetch_err:
        frappe.log_error(str(fetch_err), "Batch PE: Invoice Fetch Error")
        stats["running"] = False
        stats["finished_at"] = frappe.utils.now_datetime().isoformat()
        stats["error_details"].append({"reason": f"Invoice fetch failed: {fetch_err}"})
        _save_pe_progress()
        return stats

    total = len(rows)
    frappe.logger().info(f"Batch PE: found {total} invoices with outstanding > 0")
    commits_since = 0

    for i, row in enumerate(rows):
        invoice_name = row["name"]
        payment_method = row.get("custom_payment_method") or ""
        posting_date = row.get("posting_date")

        if not payment_method:
            stats["skipped"] += 1
            continue

        try:
            pe_name = _create_payment_entry(
                invoice_name,
                payment_method,
                posting_date=str(posting_date) if posting_date else None,
                cache=cache,
            )
            if pe_name:
                stats["created"] += 1
            else:
                stats["skipped"] += 1
        except Exception as pe_err:
            stats["errors"] += 1
            frappe.log_error(
                f"Batch PE error for {invoice_name}: {pe_err}",
                "Batch Payment Entry Error",
            )
            if len(stats["error_details"]) < 50:
                stats["error_details"].append({"invoice": invoice_name, "reason": str(pe_err)[:200]})

        commits_since += 1
        if commits_since >= commit_every:
            try:
                frappe.db.commit()
            except Exception as commit_err:
                frappe.log_error(str(commit_err), "Batch PE Commit Error")
            commits_since = 0

        # Save progress every 100 invoices
        if (i + 1) % 100 == 0:
            _save_pe_progress()
            frappe.logger().info(
                f"Batch PE progress: {i + 1}/{total}, created={stats['created']}, "
                f"skipped={stats['skipped']}, errors={stats['errors']}"
            )

    # Final commit
    try:
        frappe.db.commit()
    except Exception as commit_err:
        frappe.log_error(str(commit_err), "Batch PE Final Commit Error")

    stats["running"] = False
    stats["finished_at"] = frappe.utils.now_datetime().isoformat()
    _save_pe_progress()
    frappe.logger().info({"event": "woo_batch_pe_complete", "stats": stats})
    return stats


def get_batch_pe_progress() -> dict:
    """Read current batch Payment Entry creation progress from Redis."""
    try:
        from frappe.utils.background_jobs import get_redis_conn
        import json as _json
        r = get_redis_conn()
        raw = r.get(BATCH_PE_PROGRESS_KEY)
        if raw:
            return _json.loads(raw)
    except Exception:
        pass
    return {"running": False, "message": "No batch PE in progress or data expired."}

