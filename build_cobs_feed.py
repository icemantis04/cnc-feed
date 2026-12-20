"""
build_cobs_feed.py -- the COMET BRIGHTNESS FEED BUILDER for Clear Night Coach.
==============================================================================
Pulls the COBS (Comet OBServation database, cobs.si) Comet List + Orbital Elements APIs ONCE A DAY and
writes a small `cobs_comets.json` the app downloads from this repo's release. Users'
apps never call cobs.si: COBS sees one request a day from here.

PERMISSION: Jure Zakrajsek (COBS administrator) agreed to this by email on 19/12/2026
-- the Comet List / Orbital Elements APIs, fetched once a day to our own server, cached
and passed on to app users. The individual observations are NOT used (their
contributors' data); only COBS's own per-comet current / peak magnitudes. The app
credits COBS and links to cobs.si wherever a figure appears.

  cobs.si comet_list.api  --(this script, daily in CI)-->  cobs_comets.json  -->  the app

Output shape (the app's comets._cobs_rows reads it):
  {"generated_at": "YYYY-MM-DD", "source": "COBS Comet List API", "api_version": "1.x",
   "comets": [{"name", "current_mag", "peak_mag", "peak_mag_date", "n", "fitted"}, ...]}
Both COBS APIs are read once a day: the Comet List (figures) and the Orbital Elements
(which comets' laws COBS fitted to observations, and their slope n).
Only comets brighter than FAINTEST now are kept (the app never shows a fainter one).
A failed or odd-looking fetch writes NOTHING and exits 0, so the workflow keeps the
last good asset (no failure email). Offline test: `--mock saved_page.json`.
"""

import argparse
import json
import sys
import time
import urllib.request
from datetime import datetime, timezone

API = "https://cobs.si/api/comet_list.api"
ELEMENTS_API = "https://cobs.si/api/elements.api?format=mpc&is-observed=true&mag=obs"
UA = "clear-night-coach-feed/1.0 (daily cache; +https://clearnightcoach.com)"
MIN_COMETS = 10          # ~37 observation-fitted comets brighter than mag 20 on 19/12/2026
MAX_PAGES = 5            # 5,000 a page: one page today; never loop forever
KEEP = ("name", "current_mag", "peak_mag", "peak_mag_date")
# Rizzo 19/12/2026: COBS's current_mag is only observation-based when its magnitude law
# was FITTED to reports (elements remark 'COBS 30 days' / 'COBS 1 year'). The rest use
# MPC placeholder laws (often H 9, n 4): 107P/Wilson-Harrington would read mag 8.9.
# Those comets are left out, so the app keeps its hedged orbital estimate for them.
FAINTEST = 20.0         # fainter than this now is out of every rig's reach: left out


def _desig_key(name):
    """'2P/Encke' -> '2P', 'C/2023 H5 (Lemmon)' -> 'C/2023 H5' (mirrors the app's comets._desig_key)."""
    n = " ".join(str(name).split())
    if "(" in n:
        n = n.split("(")[0].strip()
    head = n.split("/")[0]
    if head and head[0].isdigit():
        return head.upper()
    return n.upper()


def fitted(text):
    """{designation key: n} for comets whose magnitude law COBS fitted to observations.
    MPC 1-line format: slope n in cols 96-100, name 102-158, source remark after 158.
    Anything odd counts as not fitted."""
    out = {}
    for line in text.splitlines():
        if len(line) < 160:
            continue
        if not line[158:].strip().split(",")[-1].strip().startswith("COBS"):
            continue
        name = line[102:158].strip()
        try:
            n = float(line[96:100])
        except ValueError:
            n = None
        if name:
            out[_desig_key(name)] = n
    return out


def _get_text(url):
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=60) as r:
        return r.read().decode("utf-8", "replace")


def _get(page):
    url = f"{API}?is-observed=true&page={page}"
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read().decode("utf-8"))


def _mag(v):
    try:
        v = float(v)
    except (TypeError, ValueError):
        return None
    return v if -30.0 < v < 40.0 else None


def build(pages, fit):
    """pages = the decoded API pages, fit = fitted(elements text). Returns the feed
    dict, or None if it looks wrong."""
    version, rows = None, []
    for p in pages:
        sig = p.get("signature") or {}
        version = version or sig.get("version")
        for o in p.get("objects") or []:
            m = _mag(o.get("current_mag")) if isinstance(o, dict) else None
            if m is None or m > FAINTEST or not o.get("name"):
                continue
            key = _desig_key(o["name"])
            if key not in fit:                  # not fitted to observations: leave it out
                continue
            row = {k: o.get(k) for k in KEEP}
            row["n"] = fit[key]
            row["fitted"] = True
            rows.append(row)
    if not str(version or "").startswith("1."):
        print(f"COBS API version {version!r} is not 1.x: format may have changed, not publishing.")
        return None
    if len(rows) < MIN_COMETS:
        print(f"Only {len(rows)} comets with a current magnitude: not publishing.")
        return None
    return {"generated_at": datetime.now(timezone.utc).date().isoformat(),
            "source": "COBS Comet List API", "api_version": version, "comets": rows}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="cobs_comets.json")
    ap.add_argument("--mock", help="build from a saved API page instead of fetching")
    ap.add_argument("--mock-elements", help="saved elements API text (with --mock)")
    a = ap.parse_args()
    if a.mock and not a.mock_elements:
        ap.error("--mock needs --mock-elements too")
    try:
        if a.mock:
            pages = [json.load(open(a.mock, encoding="utf-8"))]
            elements = open(a.mock_elements, encoding="utf-8").read()
        else:
            elements = _get_text(ELEMENTS_API)
            time.sleep(2)
            pages, page = [], 1
            while page <= MAX_PAGES:
                p = _get(page)
                pages.append(p)
                if page >= int((p.get("info") or {}).get("pages") or 1):
                    break
                page += 1
                time.sleep(2)
    except Exception as exc:
        print(f"COBS unavailable ({type(exc).__name__}): keeping the last published feed.")
        return 0
    fit = fitted(elements)
    if len(fit) < MIN_COMETS:
        print(f"Only {len(fit)} observation-fitted comets in the elements file: not publishing.")
        return 0
    feed = build(pages, fit)
    if feed is None:
        return 0
    with open(a.out, "w", encoding="utf-8") as f:
        json.dump(feed, f, separators=(",", ":"))
    print(f"Wrote {a.out}: {len(feed['comets'])} comets, COBS API {feed['api_version']}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
