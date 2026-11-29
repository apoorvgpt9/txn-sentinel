import re

from sentinel import ids


def test_identifiers_are_obviously_fake():
    assert ids.customer_id(123) == "CUST-000123"
    assert ids.account_id(42) == "ACC-0000042"
    # Masked test-BIN card: never a full PAN.
    assert re.fullmatch(r"4000-00XX-XXXX-\d{4}", ids.masked_card(1234))
    assert ids.masked_card(51234) == "4000-00XX-XXXX-1234"
    # Non-allocatable phone prefix.
    assert ids.fake_phone(7).startswith("+91-00000-")
    assert ids.payee_vpa(9).endswith("@fakeupi")
