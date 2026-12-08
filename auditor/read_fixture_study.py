"""Compare the active and candidate elections on the saved Gold boards."""
from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import types
from zoneinfo import ZoneInfo

import ijson

from published_gold_export import encrypt_report
from gold_storage import client
from multimarket_model import stamp
from v7_archive import valid_snapshot
from v7_decision import GG, GOAL, UNDER25_FT, elect_two_track_slots

BASE = "565192cf897dde76e0ba6fb4f3a777aafdc22b3e"
ROME = ZoneInfo("Europe/Rome")


def baseline():
    subprocess.run(["git", "fetch", "--quiet", "--depth=1", "origin", BASE], check=True)
    source = subprocess.check_output(["git", "show", f"{BASE}:src/v7_decision.py"])
    module = types.ModuleType("released_v7")
    exec(compile(source, "released_v7.py", "exec"), module.__dict__)
    return module.elect_two_track_slots


def choose(elect, v7, market, path):
    favorite = (market.get("favorite") or {}).get("odd")
    return elect(v7["markets"], v7.get("rates"), favorite, {**path, "market": market})


def record_counts(counts, label, selection):
    events = [pick["event"] for pick in selection.values() if pick.get("event")]
    counts[label + "_slots"] += len(events)
    counts[label + "_empty"] += not events
    counts[label + "_under25"] += UNDER25_FT in events
    counts[label + "_over15pt"] += GOAL["over15_ht"] in events
    counts[label + "_ggpt"] += GG in events


def signature(selection):
    return [(pick.get("event"), pick.get("origin")) for pick in selection.values()]


def main():
    old_elect = baseline()
    now = datetime.now(timezone.utc)
    storage, bucket = client(fast_restore=True), os.environ["R2_BUCKET"]
    dates, seen = {}, set()
    for day_index in range(1, 4):
        response = storage.get_object(Bucket=bucket, Key=f"arab_quote_day{day_index}.json")
        with closing(response["Body"]) as body:
            for match in ijson.items(body, "matches.item", use_float=True):
                fixture = match.get("fixture") or {}
                kickoff = stamp(fixture.get("kickoff"))
                if (not kickoff or kickoff <= now or fixture.get("status_short") not in ("NS", "TBD")
                        or fixture.get("result")):
                    continue
                pair = str(fixture.get("fixture_id")), kickoff
                if pair in seen:
                    continue
                seen.add(pair)
                day = kickoff.astimezone(ROME).date().isoformat()
                counts = dates.setdefault(day, Counter())
                counts["prematch"] += 1
                v7 = (((match.get("multimarket") or {}).get("matrix") or {}).get("v7") or {})
                path = v7.get("decision_paths") or {}
                market = path.get("market") or {}
                if not (path.get("field") and market and valid_snapshot(v7, fixture, v7.get("captured_at"))):
                    counts["unavailable"] += 1
                    continue
                counts["verified"] += 1
                market = {**market, "kickoff": kickoff.isoformat()}
                before = choose(old_elect, v7, market, path)
                after = choose(elect_two_track_slots, v7, market, path)
                refreshed = choose(elect_two_track_slots, v7, {**market, "captured_at": now.isoformat()}, path)
                record_counts(counts, "old", before)
                record_counts(counts, "candidate_same_time", after)
                record_counts(counts, "candidate_current_time", refreshed)
                if market.get("verdict") == "RIALZO_CHIUSURA":
                    counts["closure"] += 1
                if signature(before) != signature(after):
                    counts["changed"] += 1
                    counts["changes_outside_closure"] += market.get("verdict") != "RIALZO_CHIUSURA"
    report = {"read_only": True, "provider_calls": 0, "observed_at": now.isoformat(),
              "dates": {day: dict(counts) for day, counts in sorted(dates.items())}}
    if not any(counts["verified"] for counts in dates.values()):
        raise SystemExit("No verifiable prematch snapshots")
    encrypt_report(report, Path(__file__).with_name("fixture-study-receiver.pem"),
                   Path("encrypted-review/private-fixture.enc.json"))
    print("CLOSURE_PREFLIGHT " + json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
