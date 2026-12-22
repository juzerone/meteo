"""Fetches UHMR current weather data (WordPress REST API, HTML page as fallback)
and upserts it into Postgres."""
import logging, os, re, sys, time
from datetime import datetime, timedelta, timezone

import psycopg2
import requests
from bs4 import BeautifulSoup
from psycopg2.extras import execute_values

API_URL = "https://uhmr.gov.mk/wp-json/wp/v2/pages?slug=aktuelni-podatoci&_fields=content"
PAGE_URL = "https://uhmr.gov.mk/aktuelni-podatoci/"  # fallback
DATABASE_URL = os.environ["DATABASE_URL"]
SCRAPE_MINUTE = int(os.environ.get("SCRAPE_MINUTE", "5"))
CONTACT = os.environ.get("CONTACT", "")
DATE_RE = re.compile(r"^\d{2}\.\d{2}\.\d{4}$")
UTC1 = timezone(timedelta(hours=1))  # site uses fixed UTC+1 (no DST)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("scraper")


def num(s, cast=float):
    try:
        return cast(s.replace(",", "."))
    except ValueError:
        return None


def parse_table(html):
    soup = BeautifulSoup(html, "html.parser")
    rows = {}  # dedupe on (station, time): Postgres rejects duplicates within one upsert
    for tr in soup.select("table tr"):
        c = [td.get_text(strip=True).replace("\u200b", "").replace("\ufeff", "")
             for td in tr.find_all(["td", "th"])]
        if len(c) < 10 or not DATE_RE.match(c[1]):
            continue  # header / separator rows
        name, day, hh, p, t, h, ws, wd, rain, snow = c[:10]
        ts = (datetime.strptime(f"{day} {hh}", "%d.%m.%Y %H:%M")
              .replace(tzinfo=UTC1).astimezone(timezone.utc))
        wd = wd.replace("j", "ј")  # Latin j -> Cyrillic ј
        rows[(name, ts)] = (name, ts, num(p), num(t), num(h, int), num(ws),
                            None if wd in ("", "/") else wd, num(rain), num(snow))
    return list(rows.values())


def _from_api(headers):
    r = requests.get(API_URL, timeout=30, headers=headers)
    r.raise_for_status()
    return r.json()[0]["content"]["rendered"]


def _from_page(headers):
    r = requests.get(PAGE_URL, timeout=30, headers=headers)
    r.raise_for_status()
    return r.text


def fetch_rows():
    ua = f"meteo-archiver/1.0 ({CONTACT})" if CONTACT else "meteo-archiver/1.0"
    headers = {"User-Agent": ua}
    for name, getter in (("REST API", _from_api), ("HTML page", _from_page)):
        try:
            rows = parse_table(getter(headers))
            if rows:
                log.info("Source: %s", name)
                return rows
            log.warning("%s returned 0 rows", name)
        except Exception as e:
            log.warning("%s failed: %s", name, e)
    return []


UPSERT = """
INSERT INTO obs (station, obs_time_utc, pressure_hpa, temp_c, humidity_pct,
                 wind_ms, wind_dir, precip_mm, snow)
VALUES %s
ON CONFLICT (station, obs_time_utc) DO UPDATE SET
    pressure_hpa = COALESCE(EXCLUDED.pressure_hpa, obs.pressure_hpa),
    temp_c       = COALESCE(EXCLUDED.temp_c,       obs.temp_c),
    humidity_pct = COALESCE(EXCLUDED.humidity_pct, obs.humidity_pct),
    wind_ms      = COALESCE(EXCLUDED.wind_ms,      obs.wind_ms),
    wind_dir     = COALESCE(EXCLUDED.wind_dir,     obs.wind_dir),
    precip_mm    = COALESCE(EXCLUDED.precip_mm,    obs.precip_mm),
    snow         = COALESCE(EXCLUDED.snow,         obs.snow)
"""


def run_once():
    rows = fetch_rows()
    if not rows:
        raise RuntimeError("Parsed 0 rows - page layout may have changed")
    with psycopg2.connect(DATABASE_URL) as con, con.cursor() as cur:
        execute_values(cur, UPSERT, rows)
    log.info("Upserted %d rows (%d stations)", len(rows), len({r[0] for r in rows}))


SCHEMA = """
CREATE TABLE IF NOT EXISTS obs (
    station       TEXT        NOT NULL,
    obs_time_utc  TIMESTAMPTZ NOT NULL,
    pressure_hpa  REAL, temp_c REAL, humidity_pct SMALLINT,
    wind_ms       REAL, wind_dir TEXT, precip_mm REAL, snow REAL,
    first_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (station, obs_time_utc)
);
CREATE INDEX IF NOT EXISTS obs_time_idx ON obs (obs_time_utc);
"""


def ensure_schema(tries=30, delay=5):
    """Create the table if missing; wait for the DB (no depends_on on Kubernetes)."""
    for i in range(tries):
        try:
            with psycopg2.connect(DATABASE_URL) as con, con.cursor() as cur:
                cur.execute(SCHEMA)
            return
        except psycopg2.OperationalError as e:
            log.warning("DB not ready (%s/%s): %s", i + 1, tries, str(e).strip())
            time.sleep(delay)
    raise RuntimeError("Database never became reachable")


def check_freshness():
    """Exit non-zero if the newest observation is older than MAX_AGE_HOURS (alerting hook)."""
    max_age = float(os.environ.get("MAX_AGE_HOURS", "4"))
    with psycopg2.connect(DATABASE_URL) as con, con.cursor() as cur:
        cur.execute("SELECT max(obs_time_utc) FROM obs")
        latest = cur.fetchone()[0]
    if latest is None:
        raise RuntimeError("No observations in the database")
    age = datetime.now(timezone.utc) - latest
    log.info("Newest observation: %s (%.1f h ago)", latest, age.total_seconds() / 3600)
    if age > timedelta(hours=max_age):
        raise RuntimeError(f"Data is stale: newest observation is {age} old (limit {max_age} h)")


def seconds_until_next_run():
    now = datetime.now()
    nxt = now.replace(minute=SCRAPE_MINUTE, second=0, microsecond=0)
    if nxt <= now:
        nxt += timedelta(hours=1)
    return (nxt - now).total_seconds()


if __name__ == "__main__":
    ensure_schema()
    if "--check" in sys.argv:     # freshness check only
        check_freshness()
        sys.exit(0)
    if "--once" in sys.argv:      # CronJob mode: errors -> non-zero exit -> failed Job
        run_once()
        sys.exit(0)
    while True:
        try:
            run_once()
        except Exception:
            log.exception("Scrape failed; will retry next cycle")
        wait = seconds_until_next_run()
        log.info("Sleeping %.0f s", wait)
        time.sleep(wait)
