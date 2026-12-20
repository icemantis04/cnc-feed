"""
feed_daemon.py -- run the SN and COBS feed builders from Cy's Unraid box, not GitHub Actions.
=============================================================================================
COBS (added 19/12/2026, Cy's call): the daily comet brightness feed runs here too, so COBS
sees ONE polite request a day from a home IP (Jure Zakrajsek's OK, email 19/12/2026). Each
feed is its own job: one failing never stops the other. The COBS GitHub workflow is a
manual-only fallback (no schedule), so COBS is never asked twice a day.

WHY: TNS 403-blocks GitHub's datacenter IP ranges (every cloud runner looks like a
scraper to their nginx), so the Actions cron has been publish-frozen since 2026-07-20.
A residential IP making ONE polite pull a day is exactly the client TNS is fine with --
so this daemon runs the same builder + publish step from a tiny Docker container on the
home server. The Actions cron stays enabled as a harmless fallback; whichever publishes
last simply wins (same data either way).

WHAT IT DOES, once a day at RUN_UTC_HOUR:RUN_UTC_MIN (default 01:45 UT, just after TNS
regenerates its daily files) plus once at container start:
  1. refresh build_sn_feed.py from this repo's main branch (so builder fixes propagate
     with no container maintenance; on any failure the cached copy runs instead --
     same trust boundary as the Actions workflow, which also executes main)
  2. run the builder (it soft-exits WITHOUT writing when TNS is unreachable/blocked,
     or when a zero-delta run has nothing to heal -- exactly like CI)
  3. if a fresh bright_sne.json was written, publish it over the sn-feed release asset
     via the GitHub API (delete-then-upload = `gh release upload --clobber`)

CONTAINER CONTRACT (see SETUP-UNRAID.md for the click-by-click):
  image  python:3.12-alpine, no ports, non-root (--user 99:100), --memory=256m
  mount  /mnt/user/appdata/cnc-feed -> /work   (this file lives there; logs + state too)
  env    TNS_BOT_API_KEY, TNS_BOT_ID, TNS_BOT_NAME   (the TNS bot, same as CI secrets)
         GH_FEED_TOKEN   (fine-grained PAT, Contents:RW on icemantis04/cnc-feed ONLY --
                          worst case if this box is ever compromised = a bogus feed file,
                          which the app validates and shrugs off; nothing else reachable)

Pure stdlib, no deps. The loop never exits: every failure is logged and the daemon
sleeps to the next slot (golden rule #5 -- a hiccup must never kill the pipeline).
"""

import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

REPO = "icemantis04/cnc-feed"
API = "https://api.github.com"
UPLOADS = "https://uploads.github.com"

WORK = os.path.dirname(os.path.abspath(__file__))          # /work in the container
LOG = os.path.join(WORK, "feed.log")

# one entry per feed; `sanity` = a string the real builder always contains (not an error page)
JOBS = [
    {"name": "SN", "builder": "build_sn_feed.py", "sanity": "def filter_feed",
     "tag": "sn-feed", "asset": "bright_sne.json", "count_key": "supernovae",
     "title": "Bright supernova feed", "notes": "Auto-updated daily."},
    {"name": "COBS", "builder": "build_cobs_feed.py", "sanity": "def fitted",
     "tag": "cobs-feed", "asset": "cobs_comets.json", "count_key": "comets",
     "title": "COBS comet brightness feed",
     "notes": ("Daily comet current/peak magnitudes from COBS (cobs.si), used with the "
               "COBS administrator's permission. Auto-updated.")},
]


def _raw_url(job):
    return f"https://raw.githubusercontent.com/{REPO}/main/{job['builder']}"


def _builder(job):
    return os.path.join(WORK, job["builder"])


def _out(job):
    return os.path.join(WORK, job["asset"])

RUN_UTC_HOUR = int(os.environ.get("RUN_UTC_HOUR", "1"))
RUN_UTC_MIN = int(os.environ.get("RUN_UTC_MIN", "45"))
HTTP_TIMEOUT = 30


def log(msg):
    line = f"{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%SZ')} {msg}"
    print(line, flush=True)                                # docker logs
    try:
        with open(LOG, "a", encoding="utf-8") as f:        # survives container recreate
            f.write(line + "\n")
    except OSError:
        pass


def _gh_request(url, token, method="GET", data=None, content_type=None):
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "cnc-feed-vmcron",
    }
    if content_type:
        headers["Content-Type"] = content_type
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as r:
        body = r.read()
    return json.loads(body) if body else None


def refresh_builder(job):
    """Best-effort: pull the latest builder from main; keep the cached copy on failure."""
    builder = _builder(job)
    try:
        with urllib.request.urlopen(_raw_url(job), timeout=HTTP_TIMEOUT) as r:
            text = r.read().decode("utf-8")
        if job["sanity"] not in text:                      # sanity: not an error page
            raise ValueError("downloaded builder failed sanity check")
        tmp = builder + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(text)
        os.replace(tmp, builder)                           # atomic
        log(f"{job['name']}: builder refreshed from main")
    except Exception as e:
        if os.path.exists(builder):
            log(f"{job['name']}: builder refresh failed ({e}); running the cached copy")
        else:
            raise                                          # first run with no cache: real error


def run_builder(job):
    """Run the builder exactly like CI: remove the output first so a file exists ONLY
    if this run freshly built one (soft-exit on a blocked/failed source => no file =>
    no publish)."""
    out = _out(job)
    try:
        os.remove(out)
    except FileNotFoundError:
        pass
    proc = subprocess.run([sys.executable, _builder(job), "--out", out],
                          cwd=WORK, capture_output=True, text=True, timeout=1800)
    for stream in (proc.stdout, proc.stderr):
        for ln in (stream or "").strip().splitlines():
            log(f"  {job['name']} builder: {ln}")
    if proc.returncode != 0:
        log(f"{job['name']}: builder exited {proc.returncode} -- no publish this run")
        return False
    return os.path.exists(out)


def _release(job, token):
    """The job's release; created on first use (the COBS one didn't exist yet)."""
    try:
        return _gh_request(f"{API}/repos/{REPO}/releases/tags/{job['tag']}", token)
    except urllib.error.HTTPError as e:
        if e.code != 404:
            raise
    log(f"{job['name']}: release {job['tag']} missing -- creating it")
    body = json.dumps({"tag_name": job["tag"], "target_commitish": "main",
                       "name": job["title"], "body": job["notes"]}).encode("utf-8")
    return _gh_request(f"{API}/repos/{REPO}/releases", token, method="POST",
                       data=body, content_type="application/json")


def publish(job):
    """Replace the job's release asset with the freshly built file (clobber)."""
    token = os.environ["GH_FEED_TOKEN"]
    rel = _release(job, token)
    for asset in rel.get("assets", []):
        if asset["name"] == job["asset"]:
            _gh_request(f"{API}/repos/{REPO}/releases/assets/{asset['id']}",
                        token, method="DELETE")
    with open(_out(job), "rb") as f:
        payload = f.read()
    _gh_request(f"{UPLOADS}/repos/{REPO}/releases/{rel['id']}/assets?name={job['asset']}",
                token, method="POST", data=payload, content_type="application/json")
    n = len(json.loads(payload.decode("utf-8")).get(job["count_key"], []))
    log(f"published {job['asset']} ({n} {job['count_key']}) to release {job['tag']}")


def run_job(job):
    try:
        refresh_builder(job)
        if run_builder(job):
            publish(job)
        else:
            log(f"{job['name']}: no fresh feed this run (source unavailable or nothing "
                "to heal) -- last-good asset stays published")
    except Exception as e:
        log(f"{job['name']}: RUN FAILED: {type(e).__name__}: {e}")


def run_once():
    log("--- feed run starting")
    for job in JOBS:                                       # each on its own: one failing
        run_job(job)                                       # never stops the next
    log("--- feed run done")


def seconds_until_next_slot(now=None):
    now = now or datetime.now(timezone.utc)
    slot = now.replace(hour=RUN_UTC_HOUR, minute=RUN_UTC_MIN, second=0, microsecond=0)
    if slot <= now:
        slot += timedelta(days=1)
    return (slot - now).total_seconds()


def main():
    for var in ("TNS_BOT_API_KEY", "TNS_BOT_ID", "TNS_BOT_NAME", "GH_FEED_TOKEN"):
        if not os.environ.get(var):
            print(f"Missing required env var {var} -- check the container template.",
                  flush=True)
            time.sleep(300)                                # don't hot-loop a bad config
            sys.exit(1)
    log(f"daemon up; daily slot {RUN_UTC_HOUR:02d}:{RUN_UTC_MIN:02d} UT; "
        "running once now (startup catch-up)")
    run_once()
    while True:
        wait = seconds_until_next_slot()
        log(f"sleeping {wait / 3600:.1f}h until the next daily slot")
        time.sleep(wait)
        run_once()


if __name__ == "__main__":
    main()
