"""Publishes Whoa HQ's queued Instagram carousels. Runs in GitHub Actions, in the public 'whoa-media' repo.
Standard library only. Secrets come from GitHub Actions secrets as environment variables and are never printed.

  python ig_publish.py            publish every post that is due
  python ig_publish.py --dry-run  do everything except the final media_publish call (containers made, status FINISHED)
  python ig_publish.py --health   only check that today's 09:00 post went out
"""
import datetime as dt, json, os, pathlib, sys, time, urllib.error, urllib.parse, urllib.request

GRAPH = "https://graph.facebook.com/" + os.environ.get("GRAPH_VERSION", "v26.0")
HERE = pathlib.Path(__file__).resolve().parent
QUEUE = HERE / "ig_queue.json"
RETRIES, RETRY_WAIT = 2, 300           # retry twice, 5 minutes apart
KEEP_HOURS = 48                        # images are deleted this long after they publish
sleep = time.sleep                     # replaced in tests


class GraphError(Exception): pass


def token(): return os.environ["IG_ACCESS_TOKEN"]


def call(method, path, **params):
    """One Graph API call. The token goes in a header, so it never shows in a URL or a log."""
    url = GRAPH + "/" + path.lstrip("/")
    data = None
    if method == "GET": url += ("?" + urllib.parse.urlencode(params)) if params else ""
    else: data = urllib.parse.urlencode(params).encode()
    req = urllib.request.Request(url, data=data, method=method, headers={"Authorization": "OAuth " + token()})
    try:
        with urllib.request.urlopen(req, timeout=60) as r: return json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", "replace")
        try: msg = json.loads(body)["error"]["message"]
        except Exception: msg = body[:200]
        raise GraphError(f"{method} {path.split('?')[0]}: HTTP {e.code}: {msg}".replace(token(), "***")) from None


def alert(title, text):
    """Same ntfy alert as the Facebook health check."""
    topic = os.environ.get("NTFY_TOPIC")
    print(f"ALERT: {title}: {text}")
    if not topic: return
    try: urllib.request.urlopen(urllib.request.Request("https://ntfy.sh/" + topic, data=text.encode(), headers={"Title": title, "Priority": "high", "Tags": "warning"}), timeout=20)
    except Exception as e: print("ntfy failed:", type(e).__name__)


def fb_still_there(fb_id):
    """One review covers both platforms: publish only if the Facebook post is still scheduled, or already published."""
    page = os.environ["PAGE_ID"]
    after = None
    while True:
        r = call("GET", f"{page}/scheduled_posts", fields="id", limit=100, **({"after": after} if after else {}))
        if any(x["id"] == fb_id for x in r.get("data", [])): return True
        after = (r.get("paging") or {}).get("cursors", {}).get("after")
        if not after or not (r.get("paging") or {}).get("next"): break
    try: return bool(call("GET", fb_id, fields="is_published").get("is_published"))
    except GraphError: return False          # deleted on Facebook


def room_to_post(ig):
    r = call("GET", f"{ig}/content_publishing_limit", fields="quota_usage,config")
    d = (r.get("data") or [{}])[0]
    used, total = d.get("quota_usage", 0), (d.get("config") or {}).get("quota_total", 50)
    return used < total, f"{used} of {total} used in the last 24 hours"


def wait_finished(cid, tries=30, every=10):
    for _ in range(tries):
        s = call("GET", cid, fields="status_code").get("status_code")
        if s == "FINISHED": return
        if s in ("ERROR", "EXPIRED"): raise GraphError(f"container {cid} status {s}")
        sleep(every)
    raise GraphError(f"container {cid} not FINISHED in time")


def publish_one(e, dry):
    """Item containers, carousel container, wait for FINISHED, then media_publish. Returns the Instagram media id."""
    ig = os.environ["IG_USER_ID"]
    ok, why = room_to_post(ig)
    if not ok: raise GraphError("Instagram publishing limit reached: " + why)
    if len(e["images"]) == 1:
        cid = call("POST", f"{ig}/media", image_url=e["images"][0], caption=e["caption"])["id"]
    else:
        kids = [call("POST", f"{ig}/media", image_url=u, is_carousel_item="true")["id"] for u in e["images"][:10]]
        for k in kids: wait_finished(k)
        cid = call("POST", f"{ig}/media", media_type="CAROUSEL", children=",".join(kids), caption=e["caption"])["id"]
    wait_finished(cid)
    e["container"] = cid
    if dry: return "dry-run"
    return call("POST", f"{ig}/media_publish", creation_id=cid)["id"]


def due(q, now):
    return [e for e in q if e.get("status") == "pending" and dt.datetime.fromisoformat(e["publish_at"]) <= now]


def cleanup(q, now):
    """Delete each post's images 48 hours after it published. Returns the files removed."""
    gone = []
    for e in q:
        t = e.get("published_at")
        if t and e.get("status") in ("published", "skipped") and not e.get("cleaned") and now - dt.datetime.fromisoformat(t) >= dt.timedelta(hours=KEEP_HOURS):
            for p in e.get("paths", []):
                f = HERE / p
                if f.exists(): f.unlink(); gone.append(p)
                try: f.parent.rmdir()
                except OSError: pass
            e["cleaned"] = now.isoformat()
    return gone


def run(dry=False, now=None, only=None):
    now = now or dt.datetime.now(dt.timezone.utc)
    q = json.loads(QUEUE.read_text(encoding="utf-8")) if QUEUE.exists() else []
    todo = [e for e in q if e["id"] == only] if only else due(q, now)
    if dry and not todo: todo = [e for e in q if e.get("status") in ("pending", "dry-run")][:1]
    problems = []
    for e in todo:
        if not fb_still_there(e["fb_post_id"]):
            print(f"{e['id']}: Facebook post was removed, so it is skipped on Instagram too")
            if not dry: e.update(status="skipped", published_at=now.isoformat())
            continue
        for attempt in range(RETRIES + 1):
            try:
                mid = publish_one(e, dry)
                print(f"{e['id']}: {'containers ready, status FINISHED (dry run, not published)' if dry else 'published as ' + mid}")
                if not dry: e.update(status="published", media_id=mid, published_at=now.isoformat())
                break
            except Exception as x:
                print(f"{e['id']}: attempt {attempt + 1} failed: {x}")
                if attempt < RETRIES: sleep(RETRY_WAIT)
                else:
                    problems.append(f"{e.get('title', e['id'])}: {x}")
                    if not dry: e.update(status="failed", error=str(x)[:300])
    gone = [] if dry else cleanup(q, now)
    if not dry: QUEUE.write_text(json.dumps(q, indent=1, ensure_ascii=False), encoding="utf-8")
    if problems: alert("Whoa HQ: Instagram post failed", "; ".join(problems)[:900])
    print(f"done: {len(todo)} due, {len(problems)} failed, {len(gone)} old images deleted")
    return problems


def health(now=None):
    """Did today's 09:00 UK post go out? (Called by the 12:40 health check on the PC, and usable here too.)"""
    now = now or dt.datetime.now(dt.timezone.utc)
    q = json.loads(QUEUE.read_text(encoding="utf-8")) if QUEUE.exists() else []
    return morning_ok(q, now)


def morning_ok(q, now):
    """True/False for today's first post, or None when nothing was queued for this morning."""
    first = [e for e in q if e["publish_at"][:10] == now.date().isoformat() and e["publish_at"] <= now.isoformat()]
    if not first: return None
    e = min(first, key=lambda e: e["publish_at"])
    return e.get("status") in ("published", "skipped")


if __name__ == "__main__":
    if "--health" in sys.argv:
        ok = health(); print({None: "nothing queued this morning", True: "morning post went out", False: "morning post did NOT go out"}[ok])
        if ok is False: alert("Whoa HQ: Instagram morning post missing", "Today's first Instagram post has not published."); sys.exit(1)
        sys.exit(0)
    sys.exit(1 if run(dry="--dry-run" in sys.argv) else 0)
