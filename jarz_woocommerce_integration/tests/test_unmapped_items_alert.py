"""A refused bundle order must say why, and must reach a human.

Woo order 24129 (2026-12-18, InstaPay, 1,020 EGP): the customer chose four
flavours x 2 for "Jarz Grand Eight" (8 Large jars). Tiramisu Large was out of
stock, so WooSB wrote only three child lines (6 jars) while ``_woosb_ids`` on the
parent still listed all four. ``BundleProcessor`` refused it ("expected 8
selection(s) from 'Large', received 6"), ``_build_invoice_items`` swallowed that
into a bare ``bundle_error``, and the order sat as four NeedsReview Sync Events
with no Order Map, no invoice and no alert.
"""
from __future__ import annotations

import unittest

from jarz_woocommerce_integration.services import bundle_processing, order_sync
from jarz_woocommerce_integration.tests._monkeypatch import MonkeyPatch
from jarz_woocommerce_integration.tests.test_order_sync_delivery import DummyBundleCache

PARENT_ID = 123  # DummyBundleCache only knows product 123 as a bundle

WOOSB_IDS = (
    '13776/fblb/2/{"attribute_pa_size":"large"},'
    '13779/zosw/2/{"attribute_pa_size":"large"},'
    '13805/mb9n/2/{"attribute_pa_size":"large"},'
    '13812/t4aa/2/{"attribute_pa_size":"large"}'
)

RESOLVE = {
    "13776": "Strawberry Large",
    "13779": "Blueberry Large",
    "13805": "Tiramisu Large",
    "13812": "Mango Large",
}


def _parent(woosb_ids: str | None = WOOSB_IDS) -> dict:
    meta = [{"key": "_woosb_ids", "value": woosb_ids}] if woosb_ids else []
    return {
        "id": 74762,
        "name": "Jarz Grand Eight",
        "product_id": PARENT_ID,
        "variation_id": 0,
        "quantity": 1,
        "sku": "",
        "meta_data": meta,
    }


def _child(line_id: int, product_id: int, variation_id: int, qty: int = 2) -> dict:
    return {
        "id": line_id,
        "name": f"child-{variation_id}",
        "product_id": product_id,
        "variation_id": variation_id,
        "quantity": qty,
        "sku": "",
        "meta_data": [
            {"key": "pa_size", "value": "large"},
            {"key": "_woosb_parent_id", "value": str(PARENT_ID)},
        ],
    }


def _order_24129_lines() -> list[dict]:
    # Tiramisu (13805) is absent: out of stock, dropped by WooSB.
    return [
        _parent(),
        _child(74763, 371, 13776),
        _child(74764, 369, 13779),
        _child(74765, 2284, 13812),
    ]


class _Cache(DummyBundleCache):
    # After a refused parent, its child lines fall through to the plain-item path.
    def get_price(self, item_code, price_list):
        return 0


def _cache() -> DummyBundleCache:
    return _Cache(
        bundle_code="cdiltd48kp",
        free_shipping=False,
        resolve_map=RESOLVE,
        item_groups={code: "Large" for code in RESOLVE.values()},
    )


class TestBundleSelectionGap(unittest.TestCase):
    def test_names_the_pick_woo_left_off_the_order(self):
        lines = _order_24129_lines()
        gap = order_sync._bundle_selection_gap(lines, PARENT_ID, lines[0], 1, cache=_cache())
        self.assertEqual(gap, [{"woo_id": "13805", "qty": 2, "item_code": "Tiramisu Large"}])

    def test_no_gap_when_every_pick_has_a_line(self):
        lines = _order_24129_lines() + [_child(74766, 11140, 13805)]
        self.assertEqual(order_sync._bundle_selection_gap(lines, PARENT_ID, lines[0], 1, cache=_cache()), [])

    def test_no_child_lines_at_all_means_no_gap(self):
        lines = [_parent()]
        self.assertEqual(order_sync._bundle_selection_gap(lines, PARENT_ID, lines[0], 1, cache=_cache()), [])

    def test_no_selection_string_means_no_gap(self):
        lines = [_parent(None)] + _order_24129_lines()[1:]
        self.assertEqual(order_sync._bundle_selection_gap(lines, PARENT_ID, lines[0], 1, cache=_cache()), [])

    def test_two_instances_of_one_bundle_are_not_guessed(self):
        lines = _order_24129_lines() + [_parent()]
        self.assertEqual(order_sync._bundle_selection_gap(lines, PARENT_ID, lines[0], 1, cache=_cache()), [])

    def test_never_raises(self):
        self.assertEqual(order_sync._bundle_selection_gap(None, PARENT_ID, {"meta_data": 5}, 1), [])


class TestBundleErrorKeepsItsReason(unittest.TestCase):
    def setUp(self):
        self.monkeypatch = MonkeyPatch()
        self.addCleanup(self.monkeypatch.undo)

    def test_order_24129_refusal_carries_the_message_and_the_missing_flavour(self):
        class RefusingProcessor:
            def __init__(self, bundle_code, qty, selected_items=None):
                self.bundle_code = bundle_code

            def load_bundle(self):
                raise Exception(
                    "Bundle cdiltd48kp: expected 8 selection(s) from <b>'Large'</b>, received 6"
                )

        self.monkeypatch.setattr(bundle_processing, "BundleProcessor", RefusingProcessor)
        items, missing, _ctx = order_sync._build_invoice_items(
            {"line_items": _order_24129_lines()}, cache=_cache()
        )

        self.assertEqual(len(missing), 1)
        entry = missing[0]
        self.assertEqual(entry["reason"], "bundle_error")
        self.assertEqual(entry["product_id"], PARENT_ID)
        self.assertEqual(
            entry["error"], "Bundle cdiltd48kp: expected 8 selection(s) from 'Large', received 6"
        )
        self.assertEqual(
            entry["missing_from_order"],
            [{"woo_id": "13805", "qty": 2, "item_code": "Tiramisu Large"}],
        )


class TestUnmappedItemsResult(unittest.TestCase):
    def setUp(self):
        self.monkeypatch = MonkeyPatch()
        self.addCleanup(self.monkeypatch.undo)
        self.logged: list[dict] = []
        self.monkeypatch.setattr(
            order_sync, "_log_throttled_error", lambda **kw: self.logged.append(kw)
        )

    def _missing(self) -> list[dict]:
        return [
            {
                "name": "Jarz Grand Eight",
                "sku": "",
                "product_id": 12479,
                "reason": "bundle_error",
                "error": "Bundle cdiltd48kp: expected 8 selection(s) from 'Large', received 6",
                "missing_from_order": [{"woo_id": "13805", "qty": 2, "item_code": "Tiramisu Large"}],
            }
        ]

    def test_reason_is_unchanged_for_review_routing(self):
        result = order_sync._build_unmapped_items_result(24129, self._missing(), {"status": "processing"})
        self.assertEqual(result["status"], "skipped")
        self.assertEqual(result["reason"], "unmapped_items")
        self.assertEqual(result["details"], self._missing())
        self.assertEqual(result["woo_order_id"], 24129)

    def test_detail_reads_like_a_sentence(self):
        result = order_sync._build_unmapped_items_result(24129, self._missing())
        self.assertIn("expected 8 selection(s) from 'Large', received 6", result["detail"])
        self.assertIn("Tiramisu Large x2", result["detail"])
        self.assertIn("out of stock", result["detail"])

    def test_one_throttled_error_log_per_order(self):
        order_sync._build_unmapped_items_result(
            24129, self._missing(), {"status": "processing", "total": "1020.00", "payment_method_title": "InstaPay"}
        )
        self.assertEqual(len(self.logged), 1)
        log = self.logged[0]
        self.assertEqual(log["key"], "unmapped_items:24129")
        self.assertIn("24129", log["title"])
        self.assertLessEqual(len(log["title"]), 140)
        self.assertEqual(log["message"]["payment_method"], "InstaPay")
        self.assertIn("Tiramisu Large", log["message"]["detail"])

    def test_plain_unmapped_line_still_described(self):
        result = order_sync._build_unmapped_items_result(
            1, [{"name": "Mystery Cake", "sku": "X1", "product_id": 5}]
        )
        self.assertEqual(result["detail"], "Mystery Cake: no matching ERPNext item")


if __name__ == "__main__":
    unittest.main()
