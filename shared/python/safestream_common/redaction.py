# shared/python/safestream_common/redaction.py
"""PII redaction hook for text that is stored or shown (ADR-0022).

Anything implementing `Redactor` can be plugged in; `PatternRedactor` is the
default. It masks personal data that has a recognisable shape: e-mail
addresses, payment cards, IBANs, phone numbers and IP addresses. It does not
find names or postal addresses, which need a language model.

Placeholders keep the kind (`[phone]`), so an auditor still sees that a post
publishes somebody's number, which is what a doxxing decision needs.
"""

import re
from collections import Counter
from collections.abc import Callable, Mapping
from ipaddress import ip_address
from typing import Protocol


class Redactor(Protocol):
    def redact(self, text: str) -> tuple[str, Mapping[str, int]]:
        """The text with personal data masked, and how many of each kind."""
        ...


def _digits(value: str) -> str:
    return re.sub(r"\D", "", value)


def luhn_valid(number: str) -> bool:
    """Checksum every payment card number satisfies."""
    total = 0
    for i, char in enumerate(reversed(number)):
        digit = int(char)
        if i % 2 == 1:
            digit = digit * 2 - 9 if digit > 4 else digit * 2
        total += digit
    return total % 10 == 0


def _is_card(value: str) -> bool:
    digits = _digits(value)
    return 13 <= len(digits) <= 19 and luhn_valid(digits)


def _iban_length(value: str) -> int:
    """How much of `value` is an IBAN; the pattern may swallow a next word."""
    end = len(value)
    while end > 0:
        compact = re.sub(r"\s", "", value[:end]).upper()
        if 15 <= len(compact) <= 34:
            rearranged = compact[4:] + compact[:4]
            if int("".join(str(int(c, 36)) for c in rearranged)) % 97 == 1:
                return end
        end = value.rfind(" ", 0, end)
    return 0


def _is_ip(value: str) -> bool:
    try:
        ip_address(value)
    except ValueError:
        return False
    return True


def _is_phone(value: str) -> bool:
    digits = _digits(value)
    if value.startswith(("+", "00")):
        return 9 <= len(digits) <= 15
    # Without a country code, ask for 9 or 10 digits, and for separators or a
    # Spanish prefix, so that plain counts and ids stay readable.
    separated = bool(re.search(r"\d[ .()-]+\d", value))
    spanish = len(digits) == 9 and digits[0] in "6789"
    return len(digits) in (9, 10) and (separated or spanish)


# Order matters: longer, stricter shapes first, so a card is not half-read as
# a phone number. The check returns how many leading characters to mask; a bool
# means all or nothing.
_PATTERNS: tuple[tuple[str, re.Pattern[str], Callable[[str], int]], ...] = (
    (
        "email",
        re.compile(
            r"[A-Za-z0-9._%+-]{1,64}@[A-Za-z0-9-]{1,63}"
            r"(?:\.[A-Za-z0-9-]{1,63}){0,4}\.[A-Za-z]{2,24}"
        ),
        lambda _: True,
    ),
    (
        "iban",
        re.compile(r"\b[A-Za-z]{2}\d{2}(?: ?[A-Za-z0-9]{4}){2,7}(?: ?[A-Za-z0-9]{1,3})?\b"),
        _iban_length,
    ),
    ("card", re.compile(r"(?<!\d)\d(?:[ -]?\d){12,18}(?!\d)"), _is_card),
    (
        "ip",
        re.compile(r"(?<![\d.])\d{1,3}(?:\.\d{1,3}){3}(?![\d.]*\d)"),
        _is_ip,
    ),
    (
        "phone",
        re.compile(r"(?<![\w.,-])(?:\+|00)?\(?\d(?:[ .()-]{0,2}\d){8,14}(?![\w-])"),
        _is_phone,
    ),
)  # fmt: skip


class PatternRedactor:
    def redact(self, text: str) -> tuple[str, Mapping[str, int]]:
        found: Counter[str] = Counter()
        for kind, pattern, accept in _PATTERNS:

            def mask(
                match: re.Match[str],
                kind: str = kind,
                accept: Callable[[str], int] = accept,
            ) -> str:
                value = match.group()
                accepted = accept(value)
                if not accepted:
                    return value
                found[kind] += 1
                rest = "" if accepted is True else value[accepted:]
                return f"[{kind}]{rest}"

            text = pattern.sub(mask, text)
        return text, found
