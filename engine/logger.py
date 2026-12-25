import json
from datetime import datetime, timezone

def log_event(node_id: str, term: int, role: str, event: str, **details) -> None:
    record = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "node_id": node_id,
        "term": term,
        "role": role,
        "event": event,
        **details,
    }
    print(json.dumps(record), flush=True)
