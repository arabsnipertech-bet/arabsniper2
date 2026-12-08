"""Verify the three identified Gold snapshots before their 18:45 kickoffs."""
from contextlib import closing
from datetime import datetime, timezone
import os
from pathlib import Path
from tempfile import TemporaryDirectory

import ijson

from gold_storage import client, previous_manifest, restore_subset
from audit_storage import open_verified_json
from multimarket_model import stamp
from published_gold_export import encrypt_report
from v7_archive import valid_snapshot


DAY = "2026-12-08"
KICKOFF = stamp("2026-12-08T17:45:00+00:00")
FIXTURES = {"1551903": ("VVV", ("RKC", "Waalwijk"))}
MARKET_FIELDS = (
    "label", "odd", "statistics", "calibrated", "fair", "ev", "ev_low", "vs_market_pp",
    "quote", "features", "confirmation", "supported", "quote_state",
    "price_upgrade_control_market", "price_replaced_by", "opposite_conflict_flag",
    "policy_exclusions", "edge_exclusions", "decision_bases", "two_track_convergent",
)
PICK_FIELDS = (
    "market_id", "label", "odd", "tier", "horizon", "probability", "no_bet_reason",
    "decision_origin", "choice_explanation", "selection_timing",
)


def fixture_id(match):
    fixture = match.get("fixture") or {}
    fid = str(fixture.get("fixture_id"))
    names = FIXTURES.get(fid)
    if (names and stamp(fixture.get("kickoff")) == KICKOFF
            and names[0].casefold() in str(fixture.get("home", "")).casefold()
            and any(name.casefold() in str(fixture.get("away", "")).casefold() for name in names[1])):
        return fid
    return None


def inspect(match, published_at=None):
    fixture = match["fixture"]
    v7 = (((match.get("multimarket") or {}).get("matrix") or {}).get("v7") or {})
    capture = v7.get("captured_at")
    valid = valid_snapshot(v7, fixture, published_at or capture)
    result = {
        "fixture": {key: fixture.get(key) for key in ("fixture_id", "home", "away", "league", "kickoff")},
        "verified": valid,
        "captured_at": capture,
        "published_at": published_at,
    }
    if valid:
        result.update(
            sha256=v7.get("sha256"),
            paths=v7.get("decision_paths"),
            statistics=v7.get("statistics"),
            rates=v7.get("rates"),
            markets={event: {key: row.get(key) for key in MARKET_FIELDS}
                     for event, row in (v7.get("markets") or {}).items() if row.get("odd") is not None},
            triad={role: {key: pick.get(key) for key in PICK_FIELDS}
                   for role, pick in (v7.get("triad") or {}).items() if pick},
        )
    return result


def select_entries(root, storage, bucket):
    board = root / "day.json"
    response = storage.get_object(Bucket=bucket, Key="arab_quote_day1.json")
    with closing(response["Body"]) as src, board.open("wb") as target:
        for block in iter(lambda: src.read(2**20), b""):
            target.write(block)
    entries = {fid: {} for fid in FIXTURES}
    candidates = []
    for label, section in (("current", "matches"), ("frozen", "current_day_archive.matches")):
        with board.open("rb") as stream:
            for match in ijson.items(stream, section + ".item", use_float=True):
                meta = match.get("fixture") or {}
                if str(meta.get("fixture_id")) in FIXTURES or (
                        "vvv" in str(meta.get("home", "")).casefold() and
                        any(s in str(meta.get("away", "")).casefold() for s in ("rkc", "waalwijk"))):
                    candidates.append({key: meta.get(key) for key in
                                       ("fixture_id", "home", "away", "kickoff", "league", "status_short")})
                fid = fixture_id(match)
                if fid:
                    entries[fid][label] = inspect(match)
    missing = {fid for fid, records in entries.items() if not any(r["verified"] for r in records.values())}
    if missing:
        index = previous_manifest(storage, bucket)
        path = f"auditordata/prematch_{DAY}.json"
        if path in index:
            restore_subset(storage, bucket, root, index, [path], fast_restore=True)
            with open_verified_json(root / path) as stream:
                for _, match in ijson.kvitems(stream, "analysis_updates", use_float=True):
                    fid = fixture_id(match)
                    if fid not in missing or not match.get("publication_snapshot") or match.get("retrospective"):
                        continue
                    candidate = inspect(match, match.get("captured_at"))
                    prior = entries[fid].get("journal")
                    if candidate["verified"] and (not prior or
                            stamp(candidate["published_at"]) > stamp(prior["published_at"])):
                        entries[fid]["journal"] = candidate
    return entries, response["LastModified"].isoformat(), candidates


def main():
    if datetime.now(timezone.utc) <= KICKOFF:
        raise SystemExit("The requested fixtures are still prematch")
    storage, bucket = client(fast_restore=True), os.environ["R2_BUCKET"]
    with TemporaryDirectory() as work:
        entries, modified, candidates = select_entries(Path(work), storage, bucket)
    report = {"entries": entries, "published_board_modified": modified,
              "provider_calls": 0, "checkpoint_writes": 0, "candidates": candidates}
    destination = Path("encrypted-review/private-fixture.enc.json")
    encrypt_report(report, Path(__file__).with_name("fixture-study-receiver.pem"), destination)
    encrypted = destination.read_text()
    for offset in range(0, len(encrypted), 900):
        print("SEALED_VVV", offset // 900, encrypted[offset:offset+900])
    print("Verified prematch fixtures", sum(any(r["verified"] for r in items.values()) for items in entries.values()),
          "of", len(FIXTURES))


if __name__ == "__main__":
    main()
