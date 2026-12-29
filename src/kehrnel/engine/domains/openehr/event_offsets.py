"""Derived EVENT.offset: validate without adding non-serialized RM attributes."""

from datetime import timedelta
from decimal import Decimal
import re
from dateutil.parser import isoparse
from dateutil.relativedelta import relativedelta


def _instant(raw):
    if not isinstance(raw, str) or not re.search(r"T\d{2}:?\d{2}:?\d{2}", raw):
        raise ValueError("An event offset requires a timestamp with seconds")
    parsed = isoparse(raw)
    fraction = re.search(r"[.,](\d+)", raw)
    return parsed.replace(microsecond=0), Decimal(
        "0." + fraction[1]
    ) if fraction else Decimal(0)


def offset_value(origin, event_time):
    before, a = _instant(origin)
    after, b = _instant(event_time)
    if (before.tzinfo is None) != (after.tzinfo is None):
        raise ValueError("Event and history timezone precision differs")
    delta = after - before
    seconds = Decimal(delta.days * 86400 + delta.seconds) + b - a
    return ("-" if seconds < 0 else "") + "PT" + format(abs(seconds), "f") + "S"


def add_offset(origin, duration):
    """Calendar years/months retain calendar meaning; fractional seconds stay exact."""
    match = re.fullmatch(
        r"(-)?P(?:(\d+)Y)?(?:(\d+)M)?(?:(\d+(?:[.,]\d+)?)W)?(?:(\d+(?:[.,]\d+)?)D)?(?:T(?:(\d+(?:[.,]\d+)?)H)?(?:(\d+(?:[.,]\d+)?)M)?(?:(\d+(?:[.,]\d+)?)S)?)?",
        duration,
    )
    if not match or not any(match.groups()[1:]):
        raise ValueError("Invalid event offset duration")
    instant, fraction = _instant(origin)
    sign = -1 if match[1] else 1
    years, months = int(match[2] or 0), int(match[3] or 0)
    instant += relativedelta(years=sign * years, months=sign * months)
    values = [Decimal((v or "0").replace(",", ".")) for v in match.groups()[3:]]
    seconds = fraction + sign * sum(
        v * f for v, f in zip(values, (604800, 86400, 3600, 60, 1))
    )
    whole = int(seconds // 1)
    fraction = seconds - whole
    if fraction < 0:
        whole -= 1
        fraction += 1
    instant += timedelta(seconds=whole)
    raw = instant.isoformat(timespec="seconds")
    digits = format(fraction, "f").partition(".")[2].rstrip("0")
    if digits:
        zone = re.search(r"([+-]\d{2}:\d{2})$", raw)
        at = zone.start() if zone else len(raw)
        raw = raw[:at] + "." + digits + raw[at:]
    return raw.replace("+00:00", "Z") if origin.endswith("Z") else raw


def minimum_offset(node, ns):
    """Use only a declared included lower bound; never guess an exclusive minimum."""
    candidates = []
    for constraint in node.constraints:
        for attr in constraint.findall("o:attributes", ns):
            if attr.findtext("o:rm_attribute_name", namespaces=ns) != "offset":
                continue
            for item in attr.findall(".//o:item", ns):
                lower = item.findtext(
                    "o:range/o:lower", namespaces=ns
                ) or item.findtext("o:lower", namespaces=ns)
                included = item.findtext(
                    "o:range/o:lower_included", namespaces=ns
                ) or item.findtext("o:lower_included", "true", ns)
                if lower and included == "true":
                    candidates.append(lower)
    if len(set(candidates)) > 1:
        raise ValueError("Template has ambiguous event offset defaults")
    return candidates[0] if candidates else None
