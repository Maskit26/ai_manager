import pytest

from ai_seller_core.jobs.delivery import (
    DeliveryPermanentError,
    _max_delivery_destination,
)


@pytest.mark.parametrize(
    ("external_chat_id", "customer_id", "expected"),
    [
        ("max:dialog:201", "max:101", "max:dialog:101"),
        ("max:dialog:201", "max:201", "max:dialog:201"),
        ("max:chat:301", "max:101", "max:chat:301"),
        ("max:channel:401", "max:101", "max:channel:401"),
        ("other:dialog:201", "max:101", "other:dialog:201"),
    ],
)
def test_max_delivery_destination_uses_user_id_for_personal_dialog(
    external_chat_id: str,
    customer_id: str,
    expected: str,
) -> None:
    assert _max_delivery_destination(external_chat_id, customer_id) == expected


def test_max_delivery_destination_rejects_personal_dialog_without_max_user_id() -> None:
    with pytest.raises(DeliveryPermanentError, match="customer user ID"):
        _max_delivery_destination("max:dialog:201", "other:101")
