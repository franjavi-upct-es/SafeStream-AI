# shared/python/tests/test_redaction.py
import time

import pytest

from safestream_common.redaction import PatternRedactor, luhn_valid


@pytest.mark.parametrize(
    ("text", "expected", "kinds"),
    [
        ("write to ana.lopez+x@upct.es now", "write to [email] now", {"email": 1}),
        ("card 4111 1111 1111 1111.", "card [card].", {"card": 1}),
        ("pay ES91 2100 0418 4502 0005 1332 ok", "pay [iban] ok", {"iban": 1}),
        ("he lives at 192.168.1.20!", "he lives at [ip]!", {"ip": 1}),
        ("call +34 612 345 678", "call [phone]", {"phone": 1}),
        ("call 612345678 or 968-32-54-00", "call [phone] or [phone]", {"phone": 2}),
        ("call (555) 123-4567", "call [phone]", {"phone": 1}),
        ("a@b.co and 0034612345678", "[email] and [phone]", {"email": 1, "phone": 1}),
    ],
)  # fmt: skip
def test_masks_personal_data(text: str, expected: str, kinds: dict) -> None:
    clean, found = PatternRedactor().redact(text)
    assert clean == expected
    assert dict(found) == kinds


@pytest.mark.parametrize(
    "text",
    [
        "you scored 1234567890123456 points",  # fails the card checksum
        "version 1.2.3.4.5 is out",
        "in 2026 there were 1500000 users",
        "order 123456789 shipped",
        "999.999.999.999",
        "meet @ana at 10:30 on 2026-12-26",
        "ab12 cd34 ef56 gh78",
        "",
    ],
)
def test_leaves_ordinary_text_alone(text: str) -> None:
    assert PatternRedactor().redact(text) == (text, {})


def test_luhn() -> None:
    assert luhn_valid("4111111111111111")
    assert not luhn_valid("4111111111111112")


@pytest.mark.parametrize("seed", ["a", "1", "1 ", "a@", "a.", "ES12 ", "+1"])
def test_hostile_input_stays_linear(seed: str) -> None:
    started = time.perf_counter()
    PatternRedactor().redact(seed * 20_000)
    assert time.perf_counter() - started < 2
