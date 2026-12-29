#!/usr/bin/env python3
"""Select the Slack user ID(s) on the current rota shift for a given rotation.

Reads the current week's row from the rota Google Sheet and prints the Slack user ID(s)
of whoever is on the requested rotation, space-separated, on one line. Most rotations
resolve to one person, ``flaky-canton`` spans two columns (three on tabs up to 2026H2) and
prints one ID per filled slot.

If the sheet cannot be read for any reason (missing/invalid credentials, network error,
tab/row not found, unresolved name), it falls back to a deterministic pick from the
roster's ``fallback_pool`` and prints one ID, so CI failure notifications never break.

Intended to run under the nix shell (which provides ``cryptography``), e.g.:
    .ci/nix-exec python3 scripts/ci/select_rota.py --rotation ci

Credentials: a Google service-account JSON key in the env var ``GCLOUD_SHEETS_SA_KEY``
(the SA must be a Viewer on the sheet). The spreadsheet id defaults to the roster sheet
and can be overridden with ``ROTA_SHEET_ID``.

roster_people.json (sibling file) format:
    slack_id_by_name: {"Full Name": "U…", …}  every person who can appear in a column.
    fallback_pool:    ["Full Name", …]          who is pinged when the sheet is unreadable.
Name matching against the sheet is accent- and case-insensitive (trimmed). Keys may be a full name
(tabs up to 2026H2) or an email local part such as "first.last" (tabs from 2027H1).

Tab/week assumption: the tab is ``YYYYH1``/``YYYYH2`` derived from the current week's
Monday, and that week's row is expected to live in the tab matching its Monday. A week
straddling the June/December half-year boundary must therefore be filed under the half of
its Monday; otherwise the row is not found and the fallback pool is used.
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import datetime as dt
import hashlib
import io
import json
import os
import sys
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

SCOPE = "https://www.googleapis.com/auth/spreadsheets.readonly"
DEFAULT_SHEET_ID = "1PEmLKqoB2DpokVhao5PNxznMI5ufZZbXgUju7Npn0BU"
SHEETS_EPOCH = dt.date(1899, 12, 30)  # Google Sheets serial-date epoch
ROSTER_PATH = Path(__file__).resolve().parent / "roster_people.json"
# stderr prefix for a rota name missing from the roster. alert_slack.py and the
# slack_notify_failure_with_volunteer action copy these lines into the Slack alert.
ROSTER_MISS_PREFIX = "roster-miss: "

# rotation cli name -> the sheet column header(s) it maps to (tabs from 2027H1 on).
ROTATION_HEADERS: dict[str, list[str]] = {
    "ci": ["CI"],
    "flaky-canton": ["Flaky Canton"],
    "release-owner": ["Release owner"],
    "release-chopper": ["Release chopper"],
    "l3": ["L3"],
    "l4": ["L4"],
    "sdk": ["SDK"],
    "flaky-sdk": ["Flaky SDK"],
}

# rotation cli name -> number of sheet columns (people) it should resolve to. Most
# rotations are one person, flaky-canton has two slots (a slot may be empty). A sheet that
# yields a different count (typo'd/duplicated/missing header) is treated as a lookup failure
# so it degrades to the fallback pool rather than silently pinging the wrong set.
# update_rota_topics and remind_upcoming_rota read their counts from here too.
ROTATION_COLUMNS: dict[str, int] = {"flaky-canton": 2}
DEFAULT_ROTATION_COLUMNS = 1

# Tabs up to 2026H2 have a different layout: one shared "Release & Blackduck" column for both
# release rotations, three Flaky Canton slots and two Flaky SDK slots.
LAST_LEGACY_TAB = "2026H2"
LEGACY_ROTATION_HEADERS: dict[str, list[str]] = {
    "release-owner": ["Release & Blackduck"],
    "release-chopper": ["Release & Blackduck"],
}
LEGACY_ROTATION_COLUMNS: dict[str, int] = {"flaky-canton": 3, "flaky-sdk": 2}


def is_legacy_tab(monday: dt.date) -> bool:
    # Relies on "YYYYHn" tab names sorting chronologically. Callers that pass
    # ROTATION_HEADERS directly (the CI rota) rely on that header being the same in both layouts.
    return half_year_tab(monday) <= LAST_LEGACY_TAB


def rotation_headers(rotation: str, monday: dt.date) -> list[str]:
    """Sheet header(s) of ``rotation`` on the tab holding ``monday``."""
    if is_legacy_tab(monday):
        return LEGACY_ROTATION_HEADERS.get(rotation, ROTATION_HEADERS[rotation])
    return ROTATION_HEADERS[rotation]


def expected_columns(rotation: str, monday: dt.date) -> int:
    """Number of sheet columns ``rotation`` should resolve to on the tab holding ``monday``."""
    table = LEGACY_ROTATION_COLUMNS if is_legacy_tab(monday) else ROTATION_COLUMNS
    return table.get(rotation, DEFAULT_ROTATION_COLUMNS)


# CircleCI job name -> rotation to ping when that job fails on main (the red-main ping).
# Exact matches win, then TEST_JOB_PREFIXES, then everything else pings the CI rota. Keep in
# sync with the jobs that invoke slack_notify_failure_with_volunteer.
JOB_ROTATION: dict[str, str] = {
    "blackduck": "release-chopper",
}

# Test jobs ping the Flaky Canton rota, since fixing a broken test is theirs, while the CI
# rota keeps build and infrastructure failures. Matched as prefixes of the CircleCI workflow
# job name (CIRCLE_JOB), so a version bump (test_37 to test_38) is covered without an edit.
# "test_3" is deliberately not "test_", which would also catch the infra jobs
# test_docker_images and test_ping_*. A new test job family needs a new prefix here.
# The GHA red-main action calls this too, with the failed infra job name, and the prefixes
# also cover the GHA test job names (the flaky pipeline pings Flaky Canton for those anyway).
# The GHA per-commit crash_recovery_test_37* jobs are tests, so they ping Flaky Canton like
# the CircleCI nightly job of the same name.
TEST_JOB_PREFIXES: tuple[str, ...] = (
    "test_3",
    "test_dev",
    "test_scala",
    "nightly_",
    "external_parties_test_",
    "model_based_test_",
    "ledger_api_compatibility_test",
    "test_data_continuity",
    "protocol_continuity_test_",
    "postgres_conformance_test_",
    "toxiproxy_test_",
    "crash_recovery_test",
    "stability_",
    "topology_chaos_test",
    "unstable_test",
    "sequential_test",
    "variations_test",
    "smoke_test",
)
TEST_JOB_ROTATION = "flaky-canton"
DEFAULT_JOB_ROTATION = "ci"

# Slack Web API plumbing shared by the rota tools that write to Slack (topic updates,
# upcoming-shift reminders). The bot token lives in SLACK_TOKEN_ENV.
SLACK_OPEN_DM_URL = "https://slack.com/api/conversations.open"
SLACK_POST_MESSAGE_URL = "https://slack.com/api/chat.postMessage"
SLACK_TOKEN_ENV = "SLACK_BOT_QA_NOTIFICATIONS"


def rotation_for_job(job: str) -> str:
    """Map a CircleCI job name to the rotation that should be pinged when it fails."""
    if job in JOB_ROTATION:
        return JOB_ROTATION[job]
    if job.startswith(TEST_JOB_PREFIXES):
        return TEST_JOB_ROTATION
    return DEFAULT_JOB_ROTATION


def rotations_for_jobs(jobs: str) -> list[str]:
    """Map a comma-separated failed-job list (as the GHA red-main alert passes) to its rotations.

    Each job is resolved on its own, the result is deduplicated and keeps first-seen order,
    so simultaneous infra and test failures reach every owning rota.
    """
    rotations: list[str] = []
    for job in jobs.split(","):
        rotation = rotation_for_job(job.strip())
        if rotation not in rotations:
            rotations.append(rotation)
    return rotations


def log(msg: str) -> None:
    print(msg, file=sys.stderr)


def normalize(name: str) -> str:
    """Accent-fold, lowercase and trim a name for tolerant matching."""
    decomposed = unicodedata.normalize("NFKD", name)
    no_accents = "".join(c for c in decomposed if not unicodedata.combining(c))
    return no_accents.casefold().strip()


def current_monday(today: dt.date) -> dt.date:
    return today - dt.timedelta(days=today.weekday())


def half_year_tab(monday: dt.date) -> str:
    return f"{monday.year}H{1 if monday.month <= 6 else 2}"


def format_week_date(monday: dt.date) -> str:
    """Human-friendly week label, e.g. 'August 31' (no leading zero on the day)."""
    return f"{monday.strftime('%B')} {monday.day}"


def _b64url(data: bytes) -> bytes:
    return base64.urlsafe_b64encode(data).rstrip(b"=")


def _compact_json(obj: Any) -> bytes:
    return json.dumps(obj, separators=(",", ":")).encode()


def get_access_token(sa: dict[str, Any]) -> str:
    """Exchange a service-account key for an OAuth access token via a hand-built JWT.

    Done manually (sign a JWT, POST it to the token endpoint) to avoid the heavy
    google-auth dependency, which is not in the nix shell (only cryptography is).
    """
    # cryptography is provided by the nix shell, imported lazily so the rest of the
    # module (parsing/fallback) loads even where it is absent.
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import padding

    token_uri = sa.get("token_uri", "https://oauth2.googleapis.com/token")
    now = int(dt.datetime.now(dt.timezone.utc).timestamp())
    header = {"alg": "RS256", "typ": "JWT"}
    claims = {
        "iss": sa["client_email"],
        "scope": SCOPE,
        "aud": token_uri,
        "iat": now,
        "exp": now + 3600,
    }
    signing_input = _b64url(_compact_json(header)) + b"." + _b64url(_compact_json(claims))
    key = serialization.load_pem_private_key(sa["private_key"].encode(), password=None)
    signature = key.sign(signing_input, padding.PKCS1v15(), hashes.SHA256())
    assertion = (signing_input + b"." + _b64url(signature)).decode()

    body = urllib.parse.urlencode(
        {"grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer", "assertion": assertion}
    ).encode()
    req = urllib.request.Request(token_uri, data=body, method="POST")
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.load(resp)["access_token"]


def fetch_tab_values(token: str, sheet_id: str, tab: str) -> list[list[Any]]:
    rng = urllib.parse.quote(f"'{tab}'!A1:AZ300", safe="")
    sid = urllib.parse.quote(sheet_id, safe="")
    url = (
        f"https://sheets.googleapis.com/v4/spreadsheets/{sid}/values/{rng}"
        "?valueRenderOption=UNFORMATTED_VALUE&dateTimeRenderOption=SERIAL_NUMBER"
    )
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}"})
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return json.load(resp).get("values", [])
    except urllib.error.HTTPError as err:  # surface the API reason for CI debugging
        body = err.read().decode("utf-8", "replace")[:500]
        raise RuntimeError(f"Sheets API HTTP {err.code}: {body}") from err


def fetch_week_values(monday: dt.date, sheet_id: str) -> list[list[Any]]:
    """Fetch the sheet rows for the half-year tab holding ``monday`` (from GCLOUD_SHEETS_SA_KEY)."""
    sa_key = os.environ.get("GCLOUD_SHEETS_SA_KEY")
    if not sa_key:
        raise RuntimeError("GCLOUD_SHEETS_SA_KEY is not set")
    token = get_access_token(json.loads(sa_key))
    return fetch_tab_values(token, sheet_id, half_year_tab(monday))


def find_header_columns(
    values: list[list[Any]], headers: list[str], expected: int | None = None
) -> tuple[int, list[int]]:
    """Locate the header row and the column indices matching the requested header(s).

    When ``expected`` is given, the number of matching columns must equal it, otherwise
    a LookupError is raised (a misconfigured sheet then degrades to the fallback pool).
    """
    wanted = {h.strip() for h in headers}
    for idx, row in enumerate(values):
        cols = [i for i, cell in enumerate(row) if isinstance(cell, str) and cell.strip() in wanted]
        if cols:
            if expected is not None and len(cols) != expected:
                raise LookupError(
                    f"header(s) {headers}: expected {expected} column(s), found {len(cols)} at row {idx}"
                )
            return idx, cols
    raise LookupError(f"header(s) {headers} not found in sheet")


class MissingWeekError(LookupError):
    """The sheet has no row for the requested week (as opposed to a header/column problem)."""


def names_for_week(
    values: list[list[Any]], header_row: int, cols: list[int], monday: dt.date
) -> list[str]:
    for row in values[header_row + 1 :]:
        if not row:
            continue
        cell = row[0]
        if not isinstance(cell, (int, float)):
            continue
        if isinstance(cell, bool):  # bool is an int subclass, not a date
            continue
        # col A is a serial date (integer days since SHEETS_EPOCH) thanks to
        # dateTimeRenderOption=SERIAL_NUMBER on the fetch.
        if SHEETS_EPOCH + dt.timedelta(days=int(cell)) == monday:
            return [str(row[i]).strip() for i in cols if i < len(row) and str(row[i]).strip()]
    raise MissingWeekError(f"no row for week starting {monday.isoformat()}")


def resolve_slack_ids(names: list[str], slack_id_by_name: dict[str, str]) -> list[str]:
    index = {normalize(k): v for k, v in slack_id_by_name.items()}
    slack_ids = []
    for name in names:
        sid = index.get(normalize(name))
        if sid:
            slack_ids.append(sid)
        else:
            log(
                f"{ROSTER_MISS_PREFIX}{name} is on the rota but missing from "
                "scripts/ci/roster_people.json, so they were not pinged"
            )
    return slack_ids


def fallback_pick(roster: dict[str, Any]) -> str:
    known = {normalize(k) for k in roster["slack_id_by_name"]}
    pool = [n for n in roster["fallback_pool"] if normalize(n) in known]
    slack_ids = resolve_slack_ids(pool, roster["slack_id_by_name"])
    if not slack_ids:
        raise RuntimeError("fallback_pool resolved to no Slack IDs")
    workflow_id = os.environ.get("CIRCLE_WORKFLOW_ID") or os.environ.get("GITHUB_RUN_ID") or ""
    if not workflow_id:
        log("warning: no CIRCLE_WORKFLOW_ID/GITHUB_RUN_ID set; fallback pick will not vary per run")
    seed = int(hashlib.sha256(workflow_id.encode()).hexdigest(), 16)
    return slack_ids[seed % len(slack_ids)]


def slack_post(url: str, token: str, fields: dict[str, str]) -> dict[str, Any]:
    """POST form-encoded fields to a Slack Web API method, returning the parsed ok response."""
    req = urllib.request.Request(
        url,
        data=urllib.parse.urlencode(fields).encode(),
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/x-www-form-urlencoded",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            payload = json.load(resp)
    except urllib.error.HTTPError as err:
        body = err.read().decode(errors="replace")
        raise RuntimeError(f"{url} failed: HTTP {err.code} {body}") from err
    if not payload.get("ok"):
        raise RuntimeError(f"{url} failed: {payload.get('error')}")
    return payload


def send_dm(token: str, user_id: str, text: str) -> None:
    """Send a private Slack DM to a user: open the 1:1 conversation, then post to it.

    chat.postMessage needs a conversation id, not a user id, so conversations.open is
    called first. The bot token needs both im:write (for conversations.open) and
    chat:write (for chat.postMessage)."""
    opened = slack_post(SLACK_OPEN_DM_URL, token, {"users": user_id})
    channel = opened["channel"]["id"]
    slack_post(SLACK_POST_MESSAGE_URL, token, {"channel": channel, "text": text})


def resolve_rotation_ids(
    values: list[list[Any]],
    rotations: list[str],
    monday: dt.date,
    slack_id_by_name: dict[str, str],
) -> tuple[list[str], dict[str, Exception | None]]:
    """Resolve each rotation on its own, so one bad rotation never discards another's result.

    Returns the deduplicated Slack IDs (first-seen order) of the rotations that resolved, and
    the unresolved rotations mapped to their error, or None when the shift was just empty.
    """
    slack_ids: list[str] = []
    unresolved: dict[str, Exception | None] = {}
    for rot in rotations:
        try:
            header_row, cols = find_header_columns(
                values, rotation_headers(rot, monday), expected_columns(rot, monday)
            )
            names = names_for_week(values, header_row, cols, monday)
            found = resolve_slack_ids(names, slack_id_by_name)
        except Exception as exc:
            # failure-surfaced: returned in unresolved, main() sends the tooling-failure DM
            unresolved[rot] = exc
            continue
        if not found:
            unresolved[rot] = None
            continue
        for uid in found:
            if uid not in slack_ids:
                slack_ids.append(uid)
    return slack_ids, unresolved


def notify_tooling_failure(
    message: str,
    roster: dict[str, Any],
    token: str | None,
    rotation: str | None = None,
    monday: dt.date | None = None,
    values: list[list[Any]] | None = None,
) -> None:
    """Best-effort: DM whoever is on the CI rota about some CI/tooling failure.

    A broken tool is a CI/tooling problem, which is the CI rota's job to look into, not
    whichever shift it happened to break under. Reuses ``values``/``monday`` (sheet
    rows already fetched elsewhere, if any) to resolve the CI rota without a second
    network round-trip, otherwise fetches them fresh. Falls back to the roster's
    ``fallback_pool`` when the CI rota can't be resolved either, or when ``rotation``
    (the rotation the *original* failure happened under, if any) already IS "ci", to
    avoid paging a broken thing about itself. Never raises: a failure here must not
    affect the caller's own handling of the original failure.
    """
    if not token:
        log("warning: no Slack token in the environment, cannot report the tooling failure")
        return
    try:
        targets: list[str] = []
        if rotation != "ci":
            try:
                week = monday or current_monday(dt.datetime.now(dt.timezone.utc).date())
                sheet_values = values
                if sheet_values is None:
                    sheet_id = os.environ.get("ROTA_SHEET_ID", DEFAULT_SHEET_ID)
                    sheet_values = fetch_week_values(week, sheet_id)
                header_row, cols = find_header_columns(
                    sheet_values,
                    ROTATION_HEADERS["ci"],
                    expected_columns("ci", week),
                )
                names = names_for_week(sheet_values, header_row, cols, week)
                targets = resolve_slack_ids(names, roster["slack_id_by_name"])
            except Exception as ci_exc:
                log(
                    f"warning: could not resolve the CI rota for a tooling-failure notice ({ci_exc!r})"
                )
        if not targets:
            targets = resolve_slack_ids(roster["fallback_pool"], roster["slack_id_by_name"])
        for uid in targets:
            try:
                send_dm(token, uid, message)
            except Exception as dm_exc:
                log(f"warning: failed to DM {uid} about the tooling failure ({dm_exc!r})")
    except Exception as notify_exc:
        log(f"warning: could not report the tooling failure ({notify_exc!r})")


def main() -> int:
    parser = argparse.ArgumentParser(description="Print Slack ID(s) for the current rota shift.")
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--rotation", choices=sorted(ROTATION_HEADERS))
    target.add_argument(
        "--job",
        help="CircleCI job name, or a comma-separated list of GHA job names, mapped to rotations",
    )
    parser.add_argument("--date", help="ISO date to evaluate (default: today); for testing")
    parser.add_argument(
        "--values-file", help="local JSON of sheet rows instead of fetching; for testing"
    )
    args = parser.parse_args()
    rotations = [args.rotation] if args.rotation else rotations_for_jobs(args.job)
    rotation = ",".join(rotations)

    try:
        roster = json.loads(ROSTER_PATH.read_text(encoding="utf-8"))
    except Exception as exc:
        # The roster is the sole source of every Slack id (CI rota, fallback pool,
        # everyone), so if it is unreadable there is truly nobody left to notify: exit
        # non-zero so this at least surfaces as a failed step, instead of a silent,
        # unnoticed "nobody will be pinged".
        log(
            f"ERROR: roster {ROSTER_PATH} unreadable ({exc!r}); NO responder emitted, nobody will be pinged"
        )
        return 1
    today = (
        dt.date.fromisoformat(args.date) if args.date else dt.datetime.now(dt.timezone.utc).date()
    )
    monday = current_monday(today)

    values: list[list[Any]] | None = None
    slack_ids: list[str] = []
    try:
        if args.values_file:
            values = json.loads(Path(args.values_file).read_text())
        else:
            sa_key = os.environ.get("GCLOUD_SHEETS_SA_KEY")
            if not sa_key:
                raise RuntimeError("GCLOUD_SHEETS_SA_KEY is not set")
            sa = json.loads(sa_key)
            token = get_access_token(sa)
            sheet_id = os.environ.get("ROTA_SHEET_ID", DEFAULT_SHEET_ID)
            values = fetch_tab_values(token, sheet_id, half_year_tab(monday))

        slack_ids, unresolved = resolve_rotation_ids(
            values, rotations, monday, roster["slack_id_by_name"]
        )
        if not unresolved:
            print(" ".join(slack_ids))
            return 0
        log(
            f"warning: no resolvable name for rotation(s) {', '.join(unresolved)}, "
            "adding the fallback pick to the ones that resolved"
        )
        errors = {rot: exc for rot, exc in unresolved.items() if exc is not None}
        if errors:
            notify_tooling_failure(
                f":warning: select_rota.py failed to resolve the `{','.join(errors)}` rotation "
                f"for the week of {monday.isoformat()}: {list(errors.values())!r}. It added the "
                "fallback pick to the ping, can someone check the rota sheet / select_rota.py?",
                roster,
                os.environ.get(SLACK_TOKEN_ENV),
                ",".join(errors),
                monday,
                values,
            )
    except (
        Exception
    ) as exc:  # any failure must degrade to the fallback (never break CI notifications)
        log(f"warning: rota lookup failed ({exc!r}), using fallback pool")
        notify_tooling_failure(
            f":warning: select_rota.py failed to resolve the `{rotation}` rotation for "
            f"the week of {monday.isoformat()}: {exc!r}. It fell back to the fallback "
            "pool for the actual ping, can someone check the rota sheet / select_rota.py?",
            roster,
            os.environ.get(SLACK_TOKEN_ENV),
            rotation,
            monday,
            values,
        )

    # Last resort: a deterministic pick from the roster pool. This must never raise,
    # an unhandled error here would crash with a traceback instead of a clean message.
    try:
        fallback = fallback_pick(roster)
        print(" ".join([*slack_ids, *([fallback] if fallback not in slack_ids else [])]))
    except Exception as exc:
        # Nobody was pinged at all: exit 1 so this does not look like a clean run.
        log(f"warning: fallback pick failed ({exc!r}), no responder emitted")
        if not slack_ids:
            return 1
        print(" ".join(slack_ids))
    return 0


def self_test() -> None:
    """In-memory checks of the pure helpers. No network, clock, or roster file."""
    # normalize: accent-fold + casefold + trim
    assert normalize("João Sá Sousa") == normalize("  joao sa sousa  ")
    assert normalize("Sören") == "soren"

    # current_monday: any weekday maps to that week's Monday
    assert current_monday(dt.date(2025, 7, 6)) == dt.date(2025, 6, 30)  # Sunday -> prior Monday
    assert current_monday(dt.date(2025, 6, 30)) == dt.date(2025, 6, 30)  # Monday -> itself

    # half_year_tab incl. the June/December boundary (week filed under its Monday's half)
    assert half_year_tab(dt.date(2025, 6, 30)) == "2025H1"
    assert half_year_tab(dt.date(2025, 7, 7)) == "2025H2"
    assert half_year_tab(dt.date(2025, 12, 29)) == "2025H2"

    # rotation_for_job: mapped jobs route to their rota, everything else to CI
    assert rotation_for_job("blackduck") == "release-chopper"
    assert rotation_for_job("nightly_integration_test_37") == "flaky-canton"
    assert rotation_for_job("test_37") == "flaky-canton"
    assert rotation_for_job("test_38") == "flaky-canton"  # a version bump needs no edit
    assert rotation_for_job("postgres_conformance_test_19") == "flaky-canton"
    assert rotation_for_job("compile") == "ci"
    # resolve_rotation_ids: a bad rotation must not discard the ones that resolved
    rota_map = {"Ada": "UCI", "Bjarne": "UB", "Carla": "UC", "Dee": "UD"}
    rota_week = dt.date(2025, 6, 30)
    rota_serial = (rota_week - SHEETS_EPOCH).days
    flaky_hdr = ["Week", "CI", "Flaky Canton", "Flaky Canton", "Flaky Canton"]
    ok_sheet = [flaky_hdr, [rota_serial, "Ada", "Bjarne", "Carla", "Dee"]]
    ids, bad = resolve_rotation_ids(ok_sheet, ["ci", "flaky-canton"], rota_week, rota_map)
    assert ids == ["UCI", "UB", "UC", "UD"] and not bad
    # a rota name missing from the roster must surface as a marker line the alert copies,
    # even when the rest of the shift resolves (no fallback fires to hint at the gap)
    partial_sheet = [flaky_hdr, [rota_serial, "Ada", "Bjarne", "Newcomer", "Dee"]]
    err = io.StringIO()
    with contextlib.redirect_stderr(err):
        ids, bad = resolve_rotation_ids(partial_sheet, ["flaky-canton"], rota_week, rota_map)
    assert ids == ["UB", "UD"] and not bad
    misses = [ln for ln in err.getvalue().splitlines() if ln.startswith(ROSTER_MISS_PREFIX)]
    assert misses == [
        f"{ROSTER_MISS_PREFIX}Newcomer is on the rota but missing from "
        "scripts/ci/roster_people.json, so they were not pinged"
    ], misses
    blank_sheet = [flaky_hdr, [rota_serial, "Ada", "", "", ""]]  # flaky shift unresolvable
    ids, bad = resolve_rotation_ids(blank_sheet, ["ci", "flaky-canton"], rota_week, rota_map)
    assert ids == ["UCI"] and bad == {"flaky-canton": None}
    no_flaky = [["Week", "CI"], [rota_serial, "Ada"]]  # missing header keeps the CI person
    ids, bad = resolve_rotation_ids(no_flaky, ["ci", "flaky-canton"], rota_week, rota_map)
    assert ids == ["UCI"] and isinstance(bad["flaky-canton"], LookupError)
    ids, bad = resolve_rotation_ids(no_flaky, ["flaky-canton"], rota_week, rota_map)
    assert ids == [] and list(bad) == ["flaky-canton"]  # all unresolved, caller falls back

    # a comma-separated GHA failure list resolves each job, order-independent owners
    assert rotations_for_jobs("build_docs, crash_recovery_test_37") == ["ci", "flaky-canton"]
    assert rotations_for_jobs("crash_recovery_test_37, build_docs") == ["flaky-canton", "ci"]
    assert rotations_for_jobs("compile, build_docs") == ["ci"]
    assert rotations_for_jobs("blackduck") == ["release-chopper"]
    assert rotation_for_job("test_docker_images") == "ci"  # infra job despite the test_ name
    assert rotation_for_job("test_ping_arm") == "ci"
    assert rotation_for_job("crash_recovery_test_37") == "flaky-canton"
    assert rotation_for_job("crash_recovery_test_37_requires_external_kms") == "flaky-canton"
    assert rotation_for_job("stability_test") == "flaky-canton"
    assert rotation_for_job("ledger_api_compatibility_tests_38") == "flaky-canton"
    assert rotation_for_job("test_data_continuity_dumps") == "flaky-canton"
    assert rotation_for_job("unit_test") == "ci"
    assert rotation_for_job("") == "ci"
    for mapped in [
        *JOB_ROTATION.values(),
        TEST_JOB_ROTATION,
    ]:  # every mapping targets a real rotation
        assert mapped in ROTATION_HEADERS, mapped

    # tab layouts: 2026H2 and earlier keep the old headers and counts, 2027H1 on the new ones
    legacy, current = dt.date(2026, 12, 28), dt.date(2027, 1, 4)
    assert rotation_headers("release-chopper", legacy) == ["Release & Blackduck"]
    assert rotation_headers("release-owner", legacy) == ["Release & Blackduck"]
    assert rotation_headers("release-chopper", current) == ["Release chopper"]
    assert rotation_headers("release-owner", current) == ["Release owner"]
    assert (expected_columns("flaky-canton", legacy), expected_columns("flaky-sdk", legacy)) == (
        3,
        2,
    )
    assert (expected_columns("flaky-canton", current), expected_columns("flaky-sdk", current)) == (
        2,
        1,
    )
    assert expected_columns("ci", legacy) == expected_columns("ci", current) == 1

    # _b64url: URL-safe alphabet, no padding
    assert _b64url(b"\xff\xff\xff") == b"____"
    assert b"=" not in _b64url(b"any data!")

    serial = (dt.date(2025, 6, 30) - SHEETS_EPOCH).days
    sheet = [
        ["Week", "CI", "Flaky Canton", "Flaky Canton"],
        [serial, "Ada", "Bjarne", "Carla"],
    ]
    # find_header_columns: the two literal "Flaky Canton" cells both match, absent -> LookupError
    assert find_header_columns(sheet, ROTATION_HEADERS["flaky-canton"]) == (0, [2, 3])
    assert find_header_columns(sheet, ROTATION_HEADERS["ci"]) == (0, [1])
    try:
        find_header_columns(sheet, ["Nope"])
        raise AssertionError("expected LookupError for a missing header")
    except LookupError:
        pass
    # expected-count validation: a matching count passes, a mismatch raises LookupError
    assert find_header_columns(sheet, ROTATION_HEADERS["flaky-canton"], 2) == (0, [2, 3])
    assert find_header_columns(sheet, ROTATION_HEADERS["ci"], 1) == (0, [1])
    try:
        find_header_columns(sheet, ROTATION_HEADERS["flaky-canton"], 1)  # 2 columns, expected 1
        raise AssertionError("expected LookupError for an unexpected column count")
    except LookupError:
        pass

    # names_for_week: matches the serial row, skips empty/bool/non-numeric col-A rows,
    # drops blank cells, raises when the week is absent
    mixed = [
        ["Week", "Flaky Canton", "Flaky Canton"],
        [],  # empty row
        [True, "x", "y"],  # bool col A (bool is an int subclass, must be skipped)
        ["note", "x", "y"],  # non-numeric col A
        [serial, "Bjarne", ""],  # the match, second person cell blank
    ]
    assert names_for_week(mixed, 0, [1, 2], dt.date(2025, 6, 30)) == ["Bjarne"]
    assert names_for_week(sheet, 0, [2, 3], dt.date(2025, 6, 30)) == ["Bjarne", "Carla"]
    try:
        names_for_week(sheet, 0, [2, 3], dt.date(2030, 1, 7))
        raise AssertionError("expected MissingWeekError for a missing week")
    except MissingWeekError:
        pass

    # resolve_slack_ids: accent/case-insensitive, order preserved, unknown names dropped
    smap = {"João Sá Sousa": "U1", "Sören Bleikertz": "U2"}
    assert resolve_slack_ids(["joao sa sousa", "Soren Bleikertz"], smap) == ["U1", "U2"]
    assert resolve_slack_ids(["Sören Bleikertz", "João Sá Sousa"], smap) == ["U2", "U1"]
    assert resolve_slack_ids(["Nobody Here"], smap) == []

    # integration: the real two-column flaky-canton layout resolves to two Slack IDs
    roster = {
        "slack_id_by_name": {"Ada": "UCI", "Bjarne": "UB", "Carla": "UC"},
        "fallback_pool": ["Ada"],
    }
    hr, cols = find_header_columns(sheet, ROTATION_HEADERS["flaky-canton"])
    fc = resolve_slack_ids(
        names_for_week(sheet, hr, cols, dt.date(2025, 6, 30)), roster["slack_id_by_name"]
    )
    assert fc == ["UB", "UC"], fc

    # fallback_pick: deterministic per workflow id, restores env, raises on an empty pool
    global fallback_pick, ROSTER_PATH
    saved = {k: os.environ.get(k) for k in ("CIRCLE_WORKFLOW_ID", "GITHUB_RUN_ID")}
    try:
        os.environ.pop("GITHUB_RUN_ID", None)
        os.environ["CIRCLE_WORKFLOW_ID"] = "wf-self-test"
        pick1 = fallback_pick(roster)
        pick2 = fallback_pick(roster)
        assert pick1 == pick2 and pick1 in {"UCI", "UB", "UC"}
    finally:
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
    try:
        fallback_pick({"slack_id_by_name": {"Ada": "UCI"}, "fallback_pool": []})
        raise AssertionError("expected RuntimeError for an empty fallback pool")
    except RuntimeError:
        pass

    # main(): when both the sheet lookup and the deterministic fallback pick fail,
    # exit 1 instead of silently returning 0, nobody was pinged at all.
    real_fallback_pick = fallback_pick
    real_roster_path = ROSTER_PATH
    real_argv = sys.argv
    import tempfile

    def raising_fallback_pick(_roster: dict[str, Any]) -> str:
        raise RuntimeError("boom")

    try:
        fallback_pick = raising_fallback_pick
        with tempfile.TemporaryDirectory() as tmp:
            roster_file = Path(tmp) / "roster.json"
            roster_file.write_text(
                json.dumps({"slack_id_by_name": {}, "fallback_pool": []}), encoding="utf-8"
            )
            ROSTER_PATH = roster_file
            values_file = Path(tmp) / "values.json"
            values_file.write_text(json.dumps([["Week"]]), encoding="utf-8")  # no "CI" header
            sys.argv = [
                "select_rota.py",
                "--rotation",
                "ci",
                "--date",
                "2025-06-30",
                "--values-file",
                str(values_file),
            ]
            assert main() == 1
    finally:
        fallback_pick = real_fallback_pick
        ROSTER_PATH = real_roster_path
        sys.argv = real_argv

    # format_week_date: month name plus un-padded day
    assert format_week_date(dt.date(2025, 8, 31)) == "August 31"
    assert format_week_date(dt.date(2025, 1, 6)) == "January 6"

    # send_dm: opens the 1:1 first, then posts to the returned conversation id (never the
    # user id). Fake slack_post so the two-call contract is checked without any network.
    global slack_post, send_dm
    real_slack_post = slack_post
    calls: list[tuple[str, dict[str, str]]] = []

    def fake_slack_post(url: str, token: str, fields: dict[str, str]) -> dict[str, Any]:
        calls.append((url, fields))
        return {"ok": True, "channel": {"id": "D123"}}

    try:
        slack_post = fake_slack_post
        send_dm("xoxb-test", "U999", "hi there")
    finally:
        slack_post = real_slack_post
    assert calls == [
        (SLACK_OPEN_DM_URL, {"users": "U999"}),
        (SLACK_POST_MESSAGE_URL, {"channel": "D123", "text": "hi there"}),
    ], calls

    # notify_tooling_failure: prefers paging the CI rota (a broken tool is a CI/tooling
    # problem), falling back to fallback_pool when the CI rota can't be resolved either,
    # when the original failure's rotation already IS "ci", or when there is no sheet
    # data to reuse and no sheet credentials to fetch fresh. fallback_pool is
    # deliberately a different person than the CI column here so the two paths are
    # distinguishable in the assertions.
    real_send_dm = send_dm
    dmed: list[str] = []

    def fake_send_dm(token: str, user_id: str, text: str) -> None:
        dmed.append(user_id)

    notify_roster = {
        "slack_id_by_name": {"Ada": "UCI", "Bjarne": "UB", "Carla": "UC"},
        "fallback_pool": ["Carla"],
    }
    ci_sheet = [
        ["Week", "CI", "Flaky Canton", "Flaky Canton", "Flaky Canton"],
        [serial, "Ada", "Bjarne", "Bjarne", "Bjarne"],
    ]
    no_ci_sheet = [["Week", "Flaky Canton"], [serial, "Bjarne"]]
    week = dt.date(2025, 6, 30)
    saved_sa_key = os.environ.pop("GCLOUD_SHEETS_SA_KEY", None)
    try:
        send_dm = fake_send_dm

        # no token: no-op, nobody DMed
        notify_tooling_failure("boom", notify_roster, None, "flaky-canton", week, ci_sheet)
        assert dmed == []

        # resolvable CI column in the reused sheet values: pages the CI rota
        notify_tooling_failure("boom", notify_roster, "xoxb-test", "flaky-canton", week, ci_sheet)
        assert dmed == ["UCI"], dmed
        dmed.clear()

        # the original failure's rotation already IS "ci": must not page "ci" about itself
        notify_tooling_failure("boom", notify_roster, "xoxb-test", "ci", week, ci_sheet)
        assert dmed == ["UC"], dmed
        dmed.clear()

        # no sheet values to reuse and no GCLOUD_SHEETS_SA_KEY to fetch fresh: falls back
        notify_tooling_failure("boom", notify_roster, "xoxb-test", "flaky-canton", week, None)
        assert dmed == ["UC"], dmed
        dmed.clear()

        # sheet values present but no "CI" column in them: falls back
        notify_tooling_failure(
            "boom", notify_roster, "xoxb-test", "flaky-canton", week, no_ci_sheet
        )
        assert dmed == ["UC"], dmed
        dmed.clear()

        # no rotation given (a failure unrelated to any specific rotation, e.g. a Slack
        # post itself failing): still resolves and pages the CI rota like the default case
        notify_tooling_failure("boom", notify_roster, "xoxb-test", None, week, ci_sheet)
        assert dmed == ["UCI"], dmed
        dmed.clear()
    finally:
        send_dm = real_send_dm
        if saved_sa_key is not None:
            os.environ["GCLOUD_SHEETS_SA_KEY"] = saved_sa_key

    print("select_rota self-checks passed")


def _run_self_test() -> None:
    """Run self_test() and fail if it leaked os.environ. Inlined rather than reusing
    flaky_common so select_rota stays standalone, it is also used outside the flaky
    pipeline (the red-main ping) and on branches that predate flaky_common."""
    before = dict(os.environ)
    try:
        self_test()
    finally:
        if dict(os.environ) != before:
            raise RuntimeError("self_test() polluted os.environ")


def test_self_test() -> None:
    """Pytest entry point so lint_and_test_py_scripts.yml's plain `pytest` run exercises
    these self-checks too, not just `--self-test` (which nothing else invokes in CI)."""
    _run_self_test()


if __name__ == "__main__":
    # select_rota's stdout is the data channel (Slack IDs), so unlike the other
    # pipeline steps the self-tests run only under --self-test, never on a real run.
    if "--self-test" in sys.argv:
        _run_self_test()
        raise SystemExit(0)
    raise SystemExit(main())
