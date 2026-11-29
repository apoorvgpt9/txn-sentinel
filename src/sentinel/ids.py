"""Synthetic identifiers. Every id is obviously fake (SPEC C5): no real names, PANs, phones or Aadhaar."""


def customer_id(n: int) -> str:
    return f"CUST-{n:06d}"


def account_id(n: int) -> str:
    return f"ACC-{n:07d}"


def masked_card(n: int) -> str:
    """Card numbers use the reserved test BIN 4000-00 and are masked; the last 4 digits encode n."""
    return f"4000-00XX-XXXX-{n % 10000:04d}"


def fake_phone(n: int) -> str:
    """'+91-00000-' is not an allocatable Indian mobile range, so these can never be real numbers."""
    return f"+91-00000-{n % 100000:05d}"


def fake_name(n: int) -> str:
    return f"Customer {n:06d}"


def payee_vpa(n: int) -> str:
    return f"payee-{n:06d}@fakeupi"
