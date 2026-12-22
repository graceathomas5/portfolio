"""
NYC streets scorecard: data pipeline.

Pulls three things and writes small JSON files that the web page (docs/index.html) reads:

  1. Bus speeds      MTA Bus Speeds, monthly, every route      (data.ny.gov, dataset cudb-vcni)
  2. Traffic deaths  NYPD Motor Vehicle Collisions, daily      (data.cityofnewyork.us, dataset h9gi-nx95)
  3. Streets Plan    DOT's yearly benchmark table              (data/dot-scorecard/streets_plan_benchmarks.csv, typed in
                     benchmarks                                 by hand from DOT's Streets Plan Update 2026)

Uses only Python's standard library, so it runs anywhere (including GitHub Actions) with no installs.
Both open-data portals run on Socrata, which accepts SQL-like queries ("SoQL") in the URL, so the
portal does the adding up and we download a few hundred rows instead of millions.

Run it with:  python3 scripts/dot_scorecard.py
"""

import csv
import http.client
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(ROOT, "data", "dot-scorecard")
OUT = DATA  # JSON lands next to the CSV; GitHub Pages serves it at /portfolio/data/dot-scorecard/

# Optional: a free Socrata app token raises rate limits. The pipeline works without one.
APP_TOKEN = os.environ.get("SOCRATA_APP_TOKEN", "")


TRIES = 4  # the portals sometimes time out; wait 10, 20, then 40 seconds between tries


def soql(domain, dataset, params):
    """Run one SoQL query and return the rows as a list of dicts. Retries temporary failures."""
    url = f"https://{domain}/resource/{dataset}.json?" + urllib.parse.urlencode(params)
    req = urllib.request.Request(url, headers={"User-Agent": "nyc-streets-scorecard"})
    if APP_TOKEN:
        req.add_header("X-App-Token", APP_TOKEN)
    for attempt in range(1, TRIES + 1):
        try:
            with urllib.request.urlopen(req, timeout=120) as r:
                return json.load(r)
        except (OSError, http.client.HTTPException, json.JSONDecodeError) as e:
            # A 4xx error means the query itself is wrong, so trying again won't help (429 = "slow down").
            bad_query = isinstance(e, urllib.error.HTTPError) and e.code < 500 and e.code != 429
            if bad_query or attempt == TRIES:
                raise
            wait = 10 * 2 ** (attempt - 1)
            print(f"  {dataset}: {e!r}; trying again in {wait} seconds ({attempt} of {TRIES} tries used)")
            time.sleep(wait)


def write_json(name, obj):
    with open(os.path.join(OUT, name), "w") as f:
        json.dump(obj, f, indent=1)
    print(f"wrote data/dot-scorecard/{name}")


def write_csv(name, header, rows):
    """Same numbers as the JSON, as a plain table. Datawrapper charts link to these files."""
    with open(os.path.join(OUT, name), "w", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(header)
        w.writerows(rows)
    print(f"wrote data/dot-scorecard/{name}")


AP_MONTHS = ["Jan.", "Feb.", "March", "April", "May", "June", "July", "Aug.", "Sept.", "Oct.", "Nov.", "Dec."]
FULL_MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September",
               "October", "November", "December"]


# ---------------------------------------------------------------- 1. Bus speeds
def bus_speeds():
    """
    Average weekday bus speed by month, citywide.

    Choices:
      - Weekdays only (day_type = 1). Weekend traffic is different and would muddy the trend.
      - Every kind of bus: Local, Limited, Select Bus Service and Express. Express buses spend much
        of their trip on highways, so including them raises the average.
      - Speed = total miles / total hours, so a busy route counts more than a quiet one.
        (Averaging each route's average speed would weight every route the same.)
    """
    rows = soql("data.ny.gov", "cudb-vcni", {
        "$select": "month, sum(total_mileage) as miles, sum(total_operating_time) as hours",
        "$where": "day_type = '1' AND month >= '2023-01-01'",
        "$group": "month",
        "$order": "month",
        "$limit": 5000,
    })
    months = [{"month": r["month"][:7], "mph": round(float(r["miles"]) / float(r["hours"]), 2)} for r in rows]

    # Compare each month with the same month a year earlier (speeds are seasonal).
    lookup = {x["month"]: x for x in months}
    for x in months:
        prev = lookup.get(f"{int(x['month'][:4]) - 1}{x['month'][4:]}")
        x["yoy_pct"] = round((x["mph"] / prev["mph"] - 1) * 100, 1) if prev else None

    write_json("bus_speeds_all.json", {"months": months})
    write_csv("bus_speeds.csv", ["Month", "Miles per hour"], [[x["month"], x["mph"]] for x in months])
    latest = months[-1]
    yoy = latest["yoy_pct"]
    change = "the same as" if yoy == 0 else f"{'up' if yoy > 0 else 'down'} {abs(yoy)}% from"
    write_json("bus_speeds_text.json", {
        "title": f"NYC buses averaged {latest['mph']:.1f} mph in {FULL_MONTHS[int(latest['month'][5:]) - 1]}"
                 f" {latest['month'][:4]}, {change} a year earlier",
        "describe": {"intro": "Average weekday speed by month, all bus service including express, in miles per hour"},
    })
    print(f"  latest month {latest['month']}: {latest['mph']} mph ({latest['yoy_pct']}% vs. a year earlier)")


# ---------------------------------------------------------------- 2. Traffic deaths
def traffic_deaths():
    """
    People killed in crashes, Jan. 1 through the latest date in the data, for each year since 2019.

    Comparing the same stretch of every year ("year to date") is fair even in December, when the
    current year is not over yet. These are NYPD crash reports, which can differ from DOT's official
    Vision Zero death counts (deaths can be added or reclassified later).
    """
    latest = soql("data.cityofnewyork.us", "h9gi-nx95", {"$select": "max(crash_date) as d"})[0]["d"][:10]
    cutoff = latest[5:]  # "MM-DD"
    years = []
    for y in range(2019, int(latest[:4]) + 1):
        r = soql("data.cityofnewyork.us", "h9gi-nx95", {
            "$select": "sum(number_of_persons_killed) as total, sum(number_of_pedestrians_killed) as pedestrians,"
                       " sum(number_of_cyclist_killed) as cyclists, sum(number_of_motorist_killed) as motorists",
            "$where": f"crash_date >= '{y}-01-01' AND crash_date <= '{y}-{cutoff}T23:59:59'",
        })[0]
        row = {"year": y, **{k: int(float(v or 0)) for k, v in r.items()}}
        # NYPD reports don't classify every death; keep the rest so the parts add up to the total.
        row["other"] = row["total"] - row["pedestrians"] - row["cyclists"] - row["motorists"]
        years.append(row)
    write_json("traffic_deaths.json", {"through": latest, "years": years})
    write_csv("traffic_deaths.csv",
              ["Year", "People killed", "Pedestrians", "Cyclists", "Motorists", "Not classified"],
              [[x["year"], x["total"], x["pedestrians"], x["cyclists"], x["motorists"], x["other"]] for x in years])
    # Datawrapper reads this file too, so the chart's title and description stay current.
    this, last = years[-1], years[-2]
    diff = this["total"] - last["total"]
    change = "the same as" if diff == 0 else f"{abs(diff)} {'fewer' if diff < 0 else 'more'} than"
    day = f"{AP_MONTHS[int(latest[5:7]) - 1]} {int(latest[8:10])}"
    write_json("traffic_deaths_text.json", {
        "title": f"{this['total']} people were killed in NYC crashes through {day}, {change} at this point in {last['year']}",
        "describe": {"intro": f"People killed in traffic crashes, Jan. 1 to {day} of each year"},
    })
    print(f"  through {latest}: {years[-1]['total']} deaths vs. {years[-2]['total']} at the same point last year")


# ---------------------------------------------------------------- 3. Streets Plan benchmarks
def benchmarks():
    with open(os.path.join(DATA, "streets_plan_benchmarks.csv")) as f:
        rows = list(csv.DictReader(f))
    for r in rows:
        for k in ("yearly_target", "completed_2024", "completed_2025"):
            r[k] = float(r[k])
    write_json("benchmarks.json", {"rows": rows})


if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    bus_speeds()
    traffic_deaths()
    benchmarks()
    write_json("updated.json", {"updated": datetime.now(timezone.utc).isoformat(timespec="minutes")})
