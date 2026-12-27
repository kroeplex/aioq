"""Messages as they'd arrive from a broker, for tests that need odd ones."""

import json
from datetime import datetime
from datetime import timedelta
from datetime import timezone


def make_body(
    task: str = 'greet',
    *,
    arguments: dict[str, object] | None = None,
    sent_ago: timedelta = timedelta(0),
    delay: timedelta = timedelta(0),
    **fields: object,
) -> bytes:
    sent_at = datetime.now(timezone.utc) - sent_ago
    envelope = {
        'aioq': 1,
        'id': 'message-1',
        'task': task,
        'sent_at': sent_at.isoformat(),
        'due_at': (sent_at + delay).isoformat(),
        'arguments': arguments or {},
        **fields,
    }
    return json.dumps(envelope).encode()
