"""Client for the Bank of Russia daily exchange rates API."""

import xml.etree.ElementTree as ET
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal

import requests

CBR_DAILY_URL = "https://www.cbr.ru/scripts/XML_daily.asp"
REQUEST_TIMEOUT_SECONDS = 30


@dataclass(frozen=True)
class Rate:
    """One currency rate as published by the Bank of Russia."""

    rate_date: date
    char_code: str
    num_code: str
    name: str
    nominal: int
    value: Decimal  # price in RUB for `nominal` units of the currency
    unit_rate: Decimal  # price in RUB for one unit


def _text(item: ET.Element, tag: str) -> str:
    value = item.findtext(tag)
    if value is None:
        raise ValueError(f"Missing <{tag}> in the CBR response")
    return value


def _to_decimal(text: str) -> Decimal:
    # The API uses a decimal comma and sometimes scientific notation (4,19E-05)
    return Decimal(text.replace(",", "."))


def fetch_rates(requested_date: date) -> list[Rate]:
    """Download and parse the rates for the given date."""
    response = requests.get(
        CBR_DAILY_URL,
        params={"date_req": requested_date.strftime("%d/%m/%Y")},
        timeout=REQUEST_TIMEOUT_SECONDS,
    )
    response.raise_for_status()

    # Parsing raw bytes lets the XML parser honour the declared windows-1251 encoding
    root = ET.fromstring(response.content)
    # The effective date can differ from the requested one (e.g. weekends)
    rate_date = datetime.strptime(root.attrib["Date"], "%d.%m.%Y").date()

    return [
        Rate(
            rate_date=rate_date,
            char_code=_text(item, "CharCode"),
            num_code=_text(item, "NumCode"),
            name=_text(item, "Name"),
            nominal=int(_text(item, "Nominal")),
            value=_to_decimal(_text(item, "Value")),
            unit_rate=_to_decimal(_text(item, "VunitRate")),
        )
        for item in root.findall("Valute")
    ]


if __name__ == "__main__":
    rates = fetch_rates(date.today())
    print(f"Rates date: {rates[0].rate_date}, currencies: {len(rates)}")
    for rate in rates:
        if rate.char_code in {"USD", "EUR", "JPY"}:
            print(
                f"{rate.char_code}: {rate.value} RUB per {rate.nominal} "
                f"(unit rate: {rate.unit_rate})"
            )