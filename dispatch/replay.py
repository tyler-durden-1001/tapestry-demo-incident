"""Reproduce a synthetic webhook retry incident without external side effects."""

import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path

try:
    from .store import initialize
    from .webhooks import accept_delivery
except ImportError:
    from store import initialize
    from webhooks import accept_delivery


def replay() -> dict[str, int]:
    events = [
        {"tenant_id": tenant, "event_id": f"evt-{i:03d}",
         "order_id": f"{tenant}-order-{i:03d}"}
        for tenant in ("north", "south")
        for i in range(1, 21)
    ]
    deliveries = events + events[::-1] + events
    with tempfile.TemporaryDirectory(prefix="dispatch-replay-") as tmp:
        db = Path(tmp) / "dispatch.sqlite3"
        initialize(db)
        for delivery in deliveries:
            accept_delivery(db, delivery)
        with closing(sqlite3.connect(db)) as connection:
            observed = connection.execute(
                "SELECT COUNT(*) FROM dispatch_requests"
            ).fetchone()[0]
    return {"Webhook deliveries": len(deliveries),
            "Expected dispatches": len(events),
            "Observed dispatches": observed,
            "Excess dispatches": max(0, observed - len(events)),
            "Missing dispatches": max(0, len(events) - observed)}


if __name__ == "__main__":
    print("WAREHOUSE DISPATCH / SYNTHETIC INCIDENT REPLAY")
    print("=" * 48)
    for label, count in replay().items():
        print(f"{label:<25}{count:>8,}")
