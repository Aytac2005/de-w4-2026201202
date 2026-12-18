import json
import logging
import random
import time
from pathlib import Path

import requests

BASE_URL = "http://localhost:8000/v1/readings"
PER_PAGE = 20
MAX_RETRIES = 5        # ən çox neçə dəfə təkrar cəhd
BASE_DELAY = 1.0       # ilk gözləmə (saniyə)
TIMEOUT = 5            # serverdən cavab gözləmə limiti (saniyə)

# Bütün hadisələr logs/pipeline.log faylına yazılır
Path("logs").mkdir(exist_ok=True)
logging.basicConfig(
    filename="logs/pipeline.log",
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    encoding="utf-8",
)
log = logging.getLogger("extract")


def fetch_page(day, page):
    """Bir səhifəni alır. Xəta olsa gözləyib təkrar cəhd edir."""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            r = requests.get(
                BASE_URL,
                params={"date": day, "page": page, "per_page": PER_PAGE},
                timeout=TIMEOUT,
            )
        except (requests.Timeout, requests.ConnectionError) as e:
            log.warning("day=%s page=%s attempt=%s status=NETWORK_ERROR %s", day, page, attempt, e)
            status = None
        else:
            status = r.status_code
            log.info("day=%s page=%s attempt=%s status=%s", day, page, attempt, status)
            if status == 200:
                return r.json()

        # Status koduna görə qərar
        if status is not None and status not in (429, 503):
            raise RuntimeError(f"Təkrar cəhd mənasızdır, status={status}")

        if attempt == MAX_RETRIES:
            break

        # Gözləmə müddəti
        if status == 429 and "Retry-After" in r.headers:
            wait = float(r.headers["Retry-After"])      # server deyir, ona hörmət edirik
        else:
            wait = BASE_DELAY * (2 ** (attempt - 1))    # 1, 2, 4, 8 ...
        wait += random.uniform(0, 1)                    # jitter
        log.warning("day=%s page=%s retry_in=%.2f", day, page, wait)
        time.sleep(wait)
    log.error("day=%s page=%s %s cəhddən sonra vaz keçdik", day, page, MAX_RETRIES)
    raise RuntimeError(f"day={day} page={page}: {MAX_RETRIES} cəhddən sonra alınmadı")


def extract_day(day):
    """Bir günün bütün səhifələrini oxuyur (generator)."""
    page = 1
    while True:
        data = fetch_page(day, page)
        if not data["items"]:        # boş səhifə = bitdi
            log.info("day=%s page=%s boş, dayanırıq", day, page)
            return
        # Xam cavabı bronze qatına saxlayırıq
        out = Path("bronze") / day / f"page_{page}.json"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
        yield data["items"]
        page += 1


if __name__ == "__main__":
    day = "2026-11-03"
    total = 0
    for items in extract_day(day):
        total += len(items)
    print(f"{day}: {total} oxunuş alındı")