"""Pure helpers for the API: ranking zones and summarising the MapReduce output.

No third-party imports, so the unit tests run without FastAPI, Redis or OCI.
"""
import csv
import io


def parse_zone_lookup(text):
    """taxi_zone_lookup.csv text -> {zone id: "Zone, Borough"}."""
    names = {}
    for row in csv.DictReader(io.StringIO(text)):
        names[int(row["LocationID"])] = "%s, %s" % (row["Zone"], row["Borough"])
    return names


def top_zones(counts, names, n=10):
    """Redis hash {zone id: trips} -> the n busiest zones, ties broken by lower zone id."""
    ranked = sorted(((int(z), int(c)) for z, c in counts.items()), key=lambda zc: (-zc[1], zc[0]))
    return [{"zone": z, "name": names.get(z, "unknown"), "trips": c} for z, c in ranked[:n]]


def busiest_hours(hourly, n=5):
    """MapReduce rows [{zone, hour, trips, avg_fare}] -> the n hours with most trips across all zones."""
    per_hour = {}
    for row in hourly:
        per_hour[row["hour"]] = per_hour.get(row["hour"], 0) + row["trips"]
    ranked = sorted(per_hour.items(), key=lambda hc: (-hc[1], hc[0]))
    return [{"hour": h, "trips": t} for h, t in ranked[:n]]
