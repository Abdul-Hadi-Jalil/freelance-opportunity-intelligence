"""Record the exact outgoing Slack payload before the network request."""
import json
import os
from pathlib import Path
import fcntl

def record_slack_payload(payload: bytes, jobs=()) -> None:
    profiles = []
    for job in jobs:
        for key in ("profile", "second_profile", "profile_name"):
            name = str(job.get(key) or "").strip()
            if name and name not in profiles:
                profiles.append(name)
    entry = {"profiles": profiles, "message": json.loads(payload.decode("utf-8"))}
    path = Path(os.environ.get("SLACK_AUDIT_LOG") or Path(__file__).with_name("slack_messages.log"))
    with path.open("a", encoding="utf-8") as stream:
        fcntl.flock(stream.fileno(), fcntl.LOCK_EX)
        try:
            stream.write(json.dumps(entry, ensure_ascii=False) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        finally:
            fcntl.flock(stream.fileno(), fcntl.LOCK_UN)
