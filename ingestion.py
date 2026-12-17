"""Shared by the Spark notebook and the local staging command."""
import hashlib
import json
import time
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlencode, urljoin, urlsplit
from urllib.request import urlopen

BASE = "https://hapi.fhir.org/baseR4"
KINDS = ("Patient", "Encounter", "Observation", "Condition")


def now():
    return datetime.now(timezone.utc).isoformat()


def days(end):
    stop = date.fromisoformat(end) if end else datetime.now(timezone.utc).date()
    return [(stop - timedelta(days=i)).isoformat() for i in (3, 2, 1)]


def fetch(url):
    with urlopen(url, timeout=90) as response:
        return response.read()


def capture(root, kind, day, read=fetch, size=100):
    if kind not in KINDS:
        raise ValueError(kind)
    tomorrow = date.fromisoformat(day) + timedelta(days=1)
    query = urlencode([("_lastUpdated", "ge" + day + "T00:00:00Z"),
                       ("_lastUpdated", f"lt{tomorrow}T00:00:00Z"),
                       ("_count", size), ("_format", "json")])
    url = f"{BASE}/{kind}?{query}"
    folder = Path(root) / kind / day / uuid.uuid4().hex
    folder.mkdir(parents=True)
    seen, pages = set(), []
    while url:
        parsed = urlsplit(url)
        if parsed.netloc != urlsplit(BASE).netloc or parsed.scheme != "https" or url in seen:
            raise ValueError("Unexpected or repeated pagination URL")
        seen.add(url)
        for attempt in range(3):
            called = now()
            try:
                raw = read(url)
                break
            except OSError as exc:
                (folder / f"error-{len(pages)}-{attempt}.json").write_text(
                    json.dumps([called, url, type(exc).__name__]))
                if attempt == 2:
                    raise
                time.sleep(2 ** attempt)
        extracted = now()
        name = f"page-{len(pages):06}.json"
        (folder / name).write_bytes(raw)
        saved = now()
        bundle = json.loads(raw)
        if bundle.get("resourceType") != "Bundle" or bundle.get("type") != "searchset":
            raise ValueError("Expected a FHIR searchset")
        pages.append([name, called, extracted, saved, url])
        nxt = next((x["url"] for x in bundle.get("link", []) if x["relation"] == "next"), None)
        url = urljoin(url, nxt) if nxt else None
    (folder / "manifest.json").write_text(json.dumps(pages))
    return folder


def records(raw, kind):
    for entry in json.loads(raw).get("entry", []):
        obj = entry["resource"]
        if obj["resourceType"] != kind:
            if entry.get("search", {}).get("mode") == "outcome":
                continue
            raise ValueError("Unexpected resource")
        body = json.dumps(obj, sort_keys=True, separators=(",", ":"))
        content = dict(obj)
        meta = dict(content.pop("meta", {}))
        for key in ("versionId", "lastUpdated"):
            meta.pop(key, None)
        if meta:
            content["meta"] = meta
        digest = hashlib.sha256(json.dumps(content, sort_keys=True).encode()).hexdigest()
        yield (obj["id"], obj["meta"]["lastUpdated"], obj["meta"].get("versionId"), digest, body)


if __name__ == "__main__":
    import sys
    for resource in KINDS:
        for d in days(sys.argv[1] if len(sys.argv) > 1 else ""):
            print(capture("staging", resource, d))
