"""Free-delivery threshold is checked net of coupon discounts (matches the Woo
store's free_shipping ``ignore_discounts = no``)."""
import unittest

from jarz_woocommerce_integration.services import order_sync
from jarz_woocommerce_integration.tests._monkeypatch import MonkeyPatch
from jarz_woocommerce_integration.tests.test_order_sync_delivery import (
    DummyInvoice,
    _fake_frappe_for_delivery_rule,
    _mock_delivery_rule,
)


def _invoice(*lines):
    return DummyInvoice(
        items=[{"item_code": f"ITEM-{i}", "qty": q, "price_list_rate": r} for i, (q, r) in enumerate(lines)]
    )


class TestDeliveryPromoNetOfCoupons(unittest.TestCase):
    def setUp(self):
        self.monkeypatch = MonkeyPatch()

    def tearDown(self):
        self.monkeypatch.undo()

    def _resolve(self, inv, rule=None, **kwargs):
        self.monkeypatch.setattr(order_sync, "frappe", _fake_frappe_for_delivery_rule(rule or _mock_delivery_rule()))
        return order_sync._resolve_delivery_promotion(inv, territory_name="EG6OCT", channel="woo", **kwargs)

    def test_free_jar_pushing_cart_over_threshold_does_not_match(self):
        inv = _invoice((1, 960), (1, 160))  # 1,120 gross
        decision = self._resolve(inv, promo_discount=160)
        assert decision["matched"] is False
        assert decision["merchandise_subtotal"] == 1120.0
        assert decision["promo_discount"] == 160.0
        assert decision["threshold_subtotal"] == 960.0

    def test_cart_still_over_threshold_after_coupon_matches(self):
        inv = _invoice((1, 1200))
        decision = self._resolve(inv, promo_discount=160)
        assert decision["matched"] is True
        assert decision["threshold_subtotal"] == 1040.0

    def test_no_coupon_matches(self):
        decision = self._resolve(_invoice((1, 1000)))
        assert decision["matched"] is True
        assert decision["threshold_subtotal"] == 1000.0
        assert decision["promo_discount"] == 0.0

    def test_discount_larger_than_subtotal_floors_at_zero(self):
        decision = self._resolve(_invoice((1, 100)), promo_discount=500)
        assert decision["threshold_subtotal"] == 0.0
        assert decision["matched"] is False

    def test_item_quantity_rule_unaffected(self):
        rule = _mock_delivery_rule()
        rule.threshold_basis = "Item Quantity"
        rule.minimum_item_qty = 2
        rule.minimum_threshold = None
        inv = _invoice((2, 100))
        assert self._resolve(inv, rule=rule, promo_discount=150)["matched"] is True

    def test_audit_marker_shows_net_only_with_discount(self):
        inv = _invoice((1, 1200))
        decision = self._resolve(inv, promo_discount=160)
        order_sync._apply_delivery_promotion_audit(inv, decision)
        assert "merchandise_subtotal=1200.00 net_of_codes=1040.00" in inv.remarks

        plain = _invoice((1, 1000))
        order_sync._apply_delivery_promotion_audit(plain, self._resolve(plain))
        assert plain.remarks.endswith("merchandise_subtotal=1000.00")

    def test_policy_threads_promo_discount(self):
        self.monkeypatch.setattr(order_sync, "frappe", _fake_frappe_for_delivery_rule(_mock_delivery_rule()))
        inv = _invoice((1, 960), (1, 160))
        decision = order_sync._resolve_delivery_charge_policy(
            None, False, inv=inv, channel="woo", promo_discount=160
        )
        assert decision["reason"] != "delivery_promotion"

    def test_discount_helper_coupon_vs_noncoupon(self):
        f = order_sync._woo_discount_for_delivery_threshold
        assert f({"coupon_lines": [{"code": "WB"}], "discount_total": "160.00"}) == 160.0
        assert f({"coupon_lines": [], "discount_total": "50", "fee_lines": [{"total": "-10"}]}) == 60.0
        assert f({"coupon_lines": [{"code": "X"}], "discount_total": "bad"}) == 0.0
        assert f(None) == 0.0
