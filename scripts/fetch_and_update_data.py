"""Append completed daily observations from ECCC annual CSV downloads."""
import csv
import io
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

BASE = "https://climate.weather.gc.ca/climate_data/bulk_data_e.html"
ROOT = Path("climate_data")
DATE = "Date/Time"
FIELDS = ("Max Temp (°C)", "Min Temp (°C)", "Mean Temp (°C)", "Total Rain (mm)",
          "Total Snow (cm)", "Total Precip (mm)", "Snow on Grnd (cm)", "Spd of Max Gust (km/h)")
END = datetime.now(timezone.utc).date() - timedelta(days=1)


def download(station, year):
    params = dict(format="csv", stationID=station, Year=year, Month=1,
                  Day=1, timeframe=2, submit="Download Data")
    for attempt in range(3):
        try:
            with urlopen(BASE + "?" + urlencode(params), timeout=45) as response:
                data = response.read().decode("utf-8-sig")
            return parse(data, year)
        except (OSError, ValueError, csv.Error):
            if attempt == 2:
                raise
            time.sleep(3 ** (attempt + 1))


def parse(data, year):
    reader = csv.DictReader(io.StringIO(data))
    if not {DATE, *FIELDS}.issubset(reader.fieldnames or []):
        raise ValueError("Expected ECCC daily CSV columns. Check the bulk download URL.")
    rows = list(reader)
    if not rows or any(date.fromisoformat(r[DATE]).year != year or None in r
                       or None in r.values() for r in rows):
        raise ValueError(f"Invalid daily rows for {year}")
    return rows


def update(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        last = max(reader, key=lambda row: row[DATE])
        header = reader.fieldnames
    station = int(float(last["Station ID"]))
    latest = date.fromisoformat(last[DATE])
    pending = {}
    for year in range(latest.year, END.year + 1):
        for row in download(station, year):
            day = date.fromisoformat(row[DATE])
            if not latest < day <= END or not any(row[key].strip() for key in FIELDS):
                continue
            values = {key: row.get(key, "") for key in header}
            values["Station ID"] = station
            values["Station Name"] = last["Station Name"]
            direction = row.get("Dir of Max Gust (10s deg)", "")
            if "Dir of Max Gust (Degrees)" in header and direction.isdigit():
                values["Dir of Max Gust (Degrees)"] = int(direction) * 10
            pending[day] = values
    if pending:
        with path.open("rb") as stream:
            stream.seek(-1, 2)
            need_newline = stream.read() != b"\n"
        with path.open("a", encoding="utf-8", newline="") as stream:
            if need_newline:
                stream.write("\n")
            writer = csv.DictWriter(stream, fieldnames=header, lineterminator="\n")
            writer.writerows(pending[d] for d in sorted(pending))
    newest = max(pending, default=latest)
    print(f"{path.stem}: {len(pending)} added, through {newest}", flush=True)
    if newest < END - timedelta(days=3):
        print(f"::warning::{path.name} station {station} has no observations after {newest}")
    return newest


def main():
    files = sorted(ROOT.glob("*/*_daily_data.csv"))
    if not files:
        raise RuntimeError("No station files found")
    errors = []
    latest = []
    with ThreadPoolExecutor(max_workers=4) as pool:
        jobs = {path: pool.submit(update, path) for path in files}
        for path, job in jobs.items():
            try:
                latest.append(job.result())
            except Exception as exc:
                print(f"::error::{path.name} {exc}")
                errors.append(path.name)
    if errors:
        raise RuntimeError(f"Failed downloads: {errors}")
    if max(latest) < END - timedelta(days=3):
        raise RuntimeError("No recent daily observations across the network")


if __name__ == "__main__":
    main()
