import re
from datetime import UTC, datetime
from typing import Any

from .trust import Participant

UTC_PATTERN = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z")


def valid_utc(value: Any) -> datetime | None:
    if not isinstance(value, str) or not UTC_PATTERN.fullmatch(value):
        return None
    try:
        parsed = datetime.fromisoformat(value[:-1] + "+00:00")
    except ValueError:
        return None
    return parsed if parsed.tzinfo == UTC else None


def policy_allows(offer: dict[str, Any], participant: Participant, now: datetime) -> bool:
    permissions = offer.get("permission")
    if (
        set(offer) - {"@id", "@type", "target", "permission"}
        or offer.get("@type") != "Offer"
        or not isinstance(permissions, list)
        or len(permissions) != 1
    ):
        return False
    permission = permissions[0]
    if not isinstance(permission, dict) or permission.get("action") != "use":
        return False
    constraints = permission.get("constraint", [])
    if not isinstance(constraints, list):
        return False
    for constraint in constraints:
        if not isinstance(constraint, dict) or "target" in constraint:
            return False
        left = constraint.get("leftOperand")
        operator = constraint.get("operator")
        right = constraint.get("rightOperand")
        if left == "purpose" and operator == "eq" and right == "research":
            if "research" not in participant.approved_purposes:
                return False
        elif left == "dateTime" and operator == "lteq":
            cutoff = valid_utc(right)
            if cutoff is None or now > cutoff:
                return False
        else:
            return False
    return True
