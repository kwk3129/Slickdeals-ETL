import json
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

MAX_TAGS = 5
TAG_INSTRUCTIONS = (
    "You are a shopping assistant that helps categorize deals and products. "
    "Provide 3-5 relevant shopping tags in comma-separated format."
)


def normalize_tags(values):
    chosen = []
    for value in values or []:
        if value is None:
            continue
        text = " ".join(str(value).strip().lower().split())
        if not text or text in chosen:
            continue
        chosen.append(text)
        if len(chosen) >= MAX_TAGS:
            break
    return chosen


def parse_tag_text(text):
    if text is None:
        return []
    pieces = []
    for line in str(text).splitlines():
        pieces.extend(line.split(","))
    return normalize_tags(pieces)


def deal_text(deal):
    for field in ("editors_note", "description"):
        value = deal.get(field) if isinstance(deal, dict) else None
        if value is None:
            continue
        text = str(value).strip()
        if text:
            return text
    return ""


def load_deals(payload):
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    if isinstance(payload, dict):
        for key in ("deals", "items"):
            nested = payload.get(key)
            if isinstance(nested, list):
                return load_deals(nested)
        return [payload]
    if isinstance(payload, bytes):
        text = payload.decode("utf-8")
    else:
        text = str(payload or "")
    text = text.strip()
    if not text:
        return []
    try:
        return load_deals(json.loads(text))
    except json.JSONDecodeError:
        rows = []
        for line in text.splitlines():
            line = line.strip()
            if line:
                rows.append(json.loads(line))
        return load_deals(rows)


def batch_items(items, size):
    width = max(int(size), 1)
    return [items[index : index + width] for index in range(0, len(items), width)]


def failure_rate_exceeded(failed, attempted, threshold):
    if int(attempted) <= 0:
        return False
    return (float(failed) / float(attempted)) > float(threshold)


def coverage_ok(tagged_titles, titles, minimum):
    if int(titles) <= 0:
        return True
    return (float(tagged_titles) / float(titles)) >= float(minimum)


def select_deals_to_tag(deals, already_tagged_titles, max_items):
    chosen = []
    seen = set()
    cached = {str(title).strip() for title in (already_tagged_titles or []) if str(title).strip()}
    limit = int(max_items)
    if limit <= 0:
        return []
    for deal in deals or []:
        if not isinstance(deal, dict):
            continue
        title = str(deal.get("title") or "").strip()
        if not title or title in seen or title in cached:
            continue
        if not deal_text(deal):
            continue
        seen.add(title)
        chosen.append(deal)
        if limit >= 0 and len(chosen) >= limit:
            break
    return chosen


def tagged_titles(rows):
    titles = set()
    for row in rows or []:
        title = str(row.get("title") or "").strip()
        tag = row.get("tag")
        if title and tag:
            titles.add(title)
    return titles


def coerce_date_key(value):
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def tag_record(deal, tags, batch_date, batch_hour):
    title = str(deal.get("title") or "").strip()
    date_key = coerce_date_key(deal.get("date"))
    hour = int(batch_hour)
    day = str(batch_date)
    cleaned = normalize_tags(tags)
    if not cleaned:
        return [
            {
                "title": title,
                "tag": None,
                "date_key": date_key,
                "batch_date": day,
                "batch_hour": hour,
            }
        ]
    return [
        {
            "title": title,
            "tag": tag,
            "date_key": date_key,
            "batch_date": day,
            "batch_hour": hour,
        }
        for tag in cleaned
    ]


def call_with_retries(function, retries, backoff_seconds):
    attempts = max(int(retries), 1)
    last_error = None
    for attempt in range(attempts):
        try:
            return function()
        except Exception as error:
            last_error = error
            if attempt + 1 >= attempts:
                break
            time.sleep(float(backoff_seconds) * (2 ** attempt))
    raise last_error


def request_tags(client, model, text):
    response = client.responses.create(
        model=model,
        instructions=TAG_INSTRUCTIONS,
        input="Generate shopping tags for this deal description: %s" % text,
    )
    return parse_tag_text(getattr(response, "output_text", None))


def tag_one(client, model, deal, retries, backoff_seconds):
    text = deal_text(deal)

    def attempt():
        return request_tags(client, model, text)

    try:
        tags = call_with_retries(attempt, retries, backoff_seconds)
    except Exception:
        return None, True
    if not tags:
        return None, True
    return tags, False


def tag_deals(deals, client, model, batch_size, concurrency, retries, backoff_seconds, batch_date, batch_hour):
    rows = []
    failed = 0
    attempted = 0
    workers = max(int(concurrency), 1)
    for batch in batch_items(list(deals or []), batch_size):
        with ThreadPoolExecutor(max_workers=min(workers, len(batch))) as pool:
            futures = {
                pool.submit(tag_one, client, model, deal, retries, backoff_seconds): deal
                for deal in batch
            }
            for future in as_completed(futures):
                deal = futures[future]
                tags, did_fail = future.result()
                attempted += 1
                if did_fail:
                    failed += 1
                rows.extend(tag_record(deal, tags, batch_date, batch_hour))
    return rows, failed, attempted
