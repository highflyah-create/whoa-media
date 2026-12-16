"""Publishes Whoa HQ's queued Instagram carousels. Runs in GitHub Actions, in the public 'whoa-media' repo.
Standard library only. Secrets come from GitHub Actions secrets as environment variables and are never printed.

  python ig_publish.py            publish every post that is due
  python ig_publish.py --dry-run  do everything except the final media_publish call (containers made, status FINISHED)
  python ig_publish.py --health   only check that today's 09:00 post went out

Backup bank (fix round 3): ig_queue.json also holds a few finished backup posts. If a posting time comes and its queued
post is missing, failed after its retries, or was removed on Facebook, the next backup post goes out instead.

Fix round 22 (on 15 Dec every media_publish call published the post but reported an error, and the old retry loop
published each post 3 times, then 3 backup posts 3 times each): a post can never publish twice.
  - PAUSED_INSTAGRAM in the repo stops every publish (dry runs still work).
  - The post is claimed on GitHub first, by one compare-and-swap commit on main (a push that is not a fast-forward is
    refused, so two runners can never both claim it). The container id is recorded the same way just before publishing.
  - media_publish is called once. Retries only rebuild containers (nothing is posted by those steps).
  - If media_publish errors or times out, nothing is retried blind: the container's status (PUBLISHED or FINISHED) and
    the account's recent posts decide. Published: recorded with its media id. FINISHED and not on the account: the
    publish step alone is tried once more. Cannot tell: "uncertain", an alert, and no backup post for that time.
  - Before any publish the account's recent posts are checked for the same caption (or the same first line).
"""
import datetime as dt, json, os, pathlib, subprocess, sys, time, urllib.error, urllib.parse, urllib.request, uuid
from zoneinfo import ZoneInfo

GRAPH = "https://graph.facebook.com/" + os.environ.get("GRAPH_VERSION", "v26.0")
HERE = pathlib.Path(__file__).resolve().parent
QUEUE = HERE / "ig_queue.json"
RETRIES, RETRY_WAIT = 2, 300           # retry twice, 5 minutes apart
KEEP_HOURS = 48                        # images are deleted this long after they publish
MISSING_WINDOW = 90                    # minutes after a posting time in which a missing post is replaced from the bank
CLAIM_MINUTES = 20                     # fix round 7: the PC's "publishing" claim on a post; older than this, it is treated as pending
DEDUPE_HOURS = 72                      # a post already on Instagram with the same caption this recently is never posted again
PAUSE = HERE / "PAUSED_INSTAGRAM"      # fix round 22: while this file is in the repo nothing is published
RESOLVE_TRIES, RESOLVE_WAIT = 6, 20    # fix round 22: after a publish error, look for the post for 2 minutes before deciding
WHO = lambda: os.environ.get("PUBLISHED_BY", "github")
UK = ZoneInfo("Europe/London")
DEFAULT_TIMES = ["09:00", "13:00", "17:00", "21:00"]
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


def build(e):
    """Item containers, carousel container, wait for FINISHED. Nothing is posted here, so this step may be retried.
    Returns the container id."""
    ig = os.environ["IG_USER_ID"]
    ok, why = room_to_post(ig)
    if not ok: raise GraphError("Instagram publishing limit reached: " + why)
    if len(e["images"]) == 1:
        cid = call("POST", f"{ig}/media", image_url=e["images"][0], caption=e["caption"])["id"]
    else:
        # fix round 5: read the carousel back before publishing: it must hold one image per slide. On a mismatch, build
        # it again once; if it still does not match, fail, so the retries and then the backup bank take over.
        want = len(e["images"][:10])
        for build_no in (1, 2):
            kids = [call("POST", f"{ig}/media", image_url=u, is_carousel_item="true")["id"] for u in e["images"][:10]]
            for k in kids: wait_finished(k)
            cid = call("POST", f"{ig}/media", media_type="CAROUSEL", children=",".join(kids), caption=e["caption"])["id"]
            got = count_children(cid)
            if got is None or got == want: break          # None: the API does not show a container's children; checked after publishing
            print(f"{e['id']}: carousel container holds {got} of {want} images (build {build_no})")
        else: raise GraphError(f"read-back: the carousel holds {got} images, not {want}")
    wait_finished(cid)
    e["container"] = cid
    return cid


def publish_step(e, cid):
    """The one call that posts: media_publish, once. Returns the media id, or raises (the caller then finds out what
    happened, see resolve; it never calls this blind a second time)."""
    r = call("POST", f"{os.environ['IG_USER_ID']}/media_publish", creation_id=cid)
    if not r.get("id"): raise GraphError(f"media_publish answered without a media id: {str(r)[:150]}")
    return r["id"]


def readback(e, mid):
    if len(e["images"]) > 1:
        got = count_children(mid)
        e["readback"] = {"images": got, "want": len(e["images"][:10])}
        if got is not None and got != len(e["images"][:10]): e["readback_error"] = f"published carousel holds {got} of {len(e['images'][:10])} images"


def publish_one(e, dry):
    """Build, then publish once (no retries here). Returns the media id, or "dry-run"."""
    cid = build(e)
    if dry: return "dry-run"
    mid = publish_step(e, cid)
    readback(e, mid)
    return mid


def container_status(cid):
    """FINISHED (made, not posted), PUBLISHED, IN_PROGRESS, ERROR, EXPIRED, or None if it cannot be read."""
    try: return call("GET", cid, fields="status_code").get("status_code")
    except Exception as x:
        print(f"{cid}: could not read the container status ({type(x).__name__})"); return None


def resolve(e, cid):
    """Fix round 22: media_publish errored or timed out. Did the post go out anyway? Looks for 2 minutes.
    Returns ("published", media id or None), ("not published", None) or ("uncertain", None)."""
    st = None
    for i in range(RESOLVE_TRIES):
        sleep(5 if i == 0 else RESOLVE_WAIT)
        mid = already_published(e, hours=24)
        if mid: return "published", mid
        st = container_status(cid)
        if st == "PUBLISHED" and i >= 2: return "published", None
        if st in ("ERROR", "EXPIRED"): return "not published", None
    if st == "FINISHED": return "not published", None
    return "uncertain", None


def count_children(media_id):
    """Fix round 5: how many images a carousel (container or published post) holds, or None if it cannot be read.
    A read failure never stops a post: the check only acts on a count it could read."""
    try: j = call("GET", media_id, fields="children{id}")
    except Exception as x:
        print(f"{media_id}: could not read its images back ({x})"); return None
    return len((j.get("children") or {}).get("data") or [])


def with_retries(e, dry, q=None, slot=None):
    """Fix round 22. Claim the post on GitHub, build its containers (retried twice, 5 minutes apart: nothing is posted
    by these steps), then publish once. Returns (media id or None, error or None, state) where state is "published",
    "failed" (certainly not posted: a backup may go out), "uncertain" (may be posted: no backup, alert) or "skipped"
    (someone else has it). A dry run only builds."""
    if dry:
        err = None
        for attempt in range(RETRIES + 1):
            try: return publish_one(e, True), None, "dry-run"
            except Exception as x:
                err = x; print(f"{e['id']}: attempt {attempt + 1} failed: {x}")
                if attempt < RETRIES: sleep(RETRY_WAIT)
        return None, err, "failed"
    claim = {"status": "publishing", "claimed_by": WHO(), "claimed_at": dt.datetime.now(dt.timezone.utc).isoformat(), "claim_id": uuid.uuid4().hex[:12],
             "run": os.environ.get("GITHUB_RUN_ID")}
    if slot is not None: claim["publish_at"] = slot.isoformat()
    ok, x = cas(e["id"], lambda y: y.update(claim), ok=lambda y: claimable(y, dt.datetime.now(dt.timezone.utc)) or y.get("status") == "bank" or _mine(y), why=f"claims {e['id']}")
    if not ok:
        if x: _copy_state(e, x)
        return None, None, "skipped"
    e.update(claim)
    err, cid = None, None
    for attempt in range(RETRIES + 1):
        try: cid = build(e); break
        except Exception as x_:
            err = x_; print(f"{e['id']}: building the post failed (try {attempt + 1}): {x_}")
            if attempt < RETRIES: sleep(RETRY_WAIT)
    if not cid: return None, err, "failed"          # nothing was posted: the caller records "failed"
    mid = already_published(e)                      # last look, just before the one call that posts
    if mid: e.update(note="found already on Instagram; not posted again"); return mid, None, "published"
    cas(e["id"], lambda y: y.update(container=cid, publish_called_at=dt.datetime.now(dt.timezone.utc).isoformat()), why=f"publishes {e['id']}")
    for step_try in (1, 2):
        try:
            mid = publish_step(e, cid)
            readback(e, mid)
            return mid, None, "published"
        except Exception as x_:
            err = x_; print(f"{e['id']}: media_publish answered with an error ({type(x_).__name__}: {x_}); checking whether it went out anyway")
            state, mid = resolve(e, cid)
            print(f"{e['id']}: after the error: {state}" + (f" as {mid}" if mid else ""))
            if state == "published": e["note"] = f"media_publish errored ({str(x_)[:120]}) but the post went out; not posted again"; return mid or "unknown", None, "published"
            if state == "uncertain": return None, err, "uncertain"
            # "not published": the container is still FINISHED and the account does not show it: the publish step alone may run once more
    return None, err, "failed"


def _mine(y):
    return y.get("status") == "publishing" and y.get("claimed_by") == WHO() and WHO() == "pc"


def _copy_state(e, f):
    for k in ("status", "media_id", "published_at", "published_by", "claimed_at", "claimed_by", "claim_id", "error", "container"):
        if k in f: e[k] = f[k]


def _set(e, **kw):
    """Change the entry here and on GitHub (one compare-and-swap commit)."""
    e.update(kw); cas(e["id"], lambda y: y.update(kw), why=f"{kw.get('status', 'updates')} {e['id']}")


def _git(*a, inp=None, env=None):
    hdr = os.environ.get("GIT_AUTH_HEADER")
    cmd = ["git", "-C", str(HERE), "-c", "user.name=Whoa HQ Instagram", "-c", "user.email=actions@users.noreply.github.com"] + (["-c", "http.extraheader=" + hdr] if hdr else []) + list(a)
    r = subprocess.run(cmd, input=inp, capture_output=True, timeout=120, env=env)
    if r.returncode:
        msg = r.stderr.decode("utf-8", "replace")
        raise RuntimeError(f"git {a[0]}: {msg.replace(hdr, '***') if hdr else msg}"[:300])
    return r.stdout


def cas(eid, change, ok=lambda y: True, why="updates"):
    """Fix round 22: one queue entry changed on GitHub as a compare-and-swap. Reads ig_queue.json from origin/main,
    checks `ok`, applies `change`, and commits that on top of origin/main without touching the working folder. The push
    is refused unless it is a fast-forward, so if anyone pushed in between, it reads again and re-checks.
    Returns (True, entry) or (False, entry as it is on GitHub). Off (returns True, None) unless IG_QUEUE_PUSH=git
    (the workflow and the PC fallback set it; tests do not)."""
    if os.environ.get("IG_QUEUE_PUSH") != "git": return True, None
    idx = str(HERE / ".git" / "whoa_cas_index")
    for attempt in range(8):
        _git("fetch", "-q", "origin", "main")
        base = _git("rev-parse", "origin/main").decode().strip()
        q = json.loads(_git("show", "origin/main:ig_queue.json").decode("utf-8"))
        q = {"posts": q} if isinstance(q, list) else q
        y = next((z for z in q.get("posts", []) + q.get("bank", []) if z.get("id") == eid), None)
        if y is None or not ok(y): return False, y
        change(y)
        blob = _git("hash-object", "-w", "--stdin", inp=json.dumps(q, indent=1, ensure_ascii=False).encode("utf-8")).decode().strip()
        env = dict(os.environ, GIT_INDEX_FILE=idx)
        _git("read-tree", base, env=env)
        _git("update-index", "--cacheinfo", f"100644,{blob},ig_queue.json", env=env)
        tree = _git("write-tree", env=env).decode().strip()
        commit = _git("commit-tree", tree, "-p", base, "-m", f"Instagram: {WHO()} {why}").decode().strip()
        try:
            _git("push", "-q", "origin", f"{commit}:refs/heads/main"); return True, y
        except RuntimeError as x:
            print(f"queue push refused (try {attempt + 1}), reading GitHub again: {str(x)[:120]}"); sleep(3)
    raise RuntimeError("could not update the queue on GitHub after 8 tries")


def load():
    """The queue file: {"times", "posts", "bank"}. An older plain list is read as posts with no bank."""
    q = json.loads(QUEUE.read_text(encoding="utf-8")) if QUEUE.exists() else {}
    if isinstance(q, list): q = {"posts": q}
    q.setdefault("posts", []); q.setdefault("bank", []); q.setdefault("times", DEFAULT_TIMES)
    return q


def entries(q):
    """Every post that has a posting time: queued posts and backup posts already used."""
    if isinstance(q, list): return q
    return q.get("posts", []) + [b for b in q.get("bank", []) if b.get("publish_at")]


def claimable(e, now):
    """Pending, or claimed by the PC's fallback so long ago that the PC must have stopped (fix round 7)."""
    if e.get("status") == "pending": return True
    if e.get("status") == "publishing" and e.get("claimed_at"):
        return now - dt.datetime.fromisoformat(e["claimed_at"]) > dt.timedelta(minutes=CLAIM_MINUTES)
    return False


def due(q, now):
    return [e for e in (q["posts"] if isinstance(q, dict) else q) if claimable(e, now) and dt.datetime.fromisoformat(e["publish_at"]) <= now]


def fresh_entry(e):
    """Fix round 7: the entry as it is on GitHub right now. A run's checkout can be minutes old, and the PC (or another
    run) may have published or claimed the post since. None if it cannot be read (then the other guards still hold)."""
    try:
        subprocess.run(["git", "-C", str(HERE), "fetch", "-q", "origin", "main"], capture_output=True, timeout=60, check=True)
        r = subprocess.run(["git", "-C", str(HERE), "show", "origin/main:ig_queue.json"], capture_output=True, timeout=30, check=True)
        q = json.loads(r.stdout.decode("utf-8"))
    except Exception: return None
    q = q if isinstance(q, list) else q.get("posts", []) + q.get("bank", [])
    return next((x for x in q if x.get("id") == e["id"]), None)


def _first(c): return (c or "").strip().split("\n")[0].strip().lower()


def already_published(e, hours=DEDUPE_HOURS):
    """Fix round 7: the media id if Instagram already shows a post with this caption from the last 72 hours, else None.
    The last guard against posting the same thing twice, whoever published it. Fix round 22: the same first line counts
    too (a caption edited after it went out is still the same post)."""
    try: r = call("GET", f"{os.environ['IG_USER_ID']}/media", fields="id,caption,timestamp", limit=25)
    except Exception as x:
        print(f"could not read recent Instagram posts ({x})"); return None
    now = dt.datetime.now(dt.timezone.utc)
    for m in r.get("data", []):
        ts = m.get("timestamp")
        if ts:
            try:
                if now - dt.datetime.strptime(ts, "%Y-%m-%dT%H:%M:%S%z") > dt.timedelta(hours=hours): continue
            except ValueError: pass
        c, mine = (m.get("caption") or "").strip(), (e.get("caption") or "").strip()
        if c == mine or (_first(mine) and _first(c) == _first(mine)): return m["id"]
    return None


def still_due(e, now):
    """Fix round 7: re-check just before publishing. Returns None to go ahead, or why it is skipped (and the entry is
    updated to match: published by someone else, or already on Instagram)."""
    f = fresh_entry(e)
    mine = f is not None and f.get("status") == "publishing" and f.get("claimed_by") and f.get("claimed_by") == os.environ.get("PUBLISHED_BY")
    if f is not None and not claimable(f, now) and not mine:
        for k in ("status", "media_id", "published_at", "published_by", "claimed_at", "claimed_by", "error"):
            if k in f: e[k] = f[k]
        return f"now '{f.get('status')}' on GitHub"
    mid = already_published(e)
    if mid:
        e.update(status="published", media_id=mid, published_at=e.get("published_at") or now.isoformat(), note="found already on Instagram; not posted again")
        return "already on Instagram"
    cid = (f or {}).get("container") or e.get("container")
    if cid and (f or e).get("publish_called_at") and container_status(cid) == "PUBLISHED":     # fix 22: a claim whose publish went out
        e.update(status="published", container=cid, published_at=e.get("published_at") or now.isoformat(), note="its container was already published; not posted again")
        return "its container was already published"
    return None


def slot_times(q, now):
    """Today's posting times (UK) as UTC datetimes."""
    d = now.astimezone(UK).date()
    out = []
    for t in q.get("times") or DEFAULT_TIMES:
        h, m = map(int, t.split(":"))
        out.append(dt.datetime(d.year, d.month, d.day, h, m, tzinfo=UK).astimezone(dt.timezone.utc))
    return out


def missing_slots(q, now):
    """Posting times that have come in the last 90 minutes with nothing queued, published or replaced for them."""
    out = []
    for t in slot_times(q, now):
        if not (t <= now < t + dt.timedelta(minutes=MISSING_WINDOW)): continue
        near = [e for e in entries(q) if abs(dt.datetime.fromisoformat(e["publish_at"]) - t) <= dt.timedelta(minutes=30)]
        if not near: out.append(t)            # a queued post that failed was already handed to the bank above
    return out


def slot_taken(q, slot):
    """Fix round 22: a post for this time is out, going out, or may be out: no backup post."""
    return [e["id"] for e in entries(q) if e.get("publish_at") and abs(dt.datetime.fromisoformat(e["publish_at"]) - slot) <= dt.timedelta(minutes=30)
            and e.get("status") in ("published", "publishing", "uncertain")]


def from_bank(q, slot, why, dry, now):
    """Publish the next unused backup post for this posting time. Returns a problem string, or None if it went out."""
    if not dry and slot_taken(q, slot): return None
    for b in q["bank"]:
        if b.get("status") != "bank": continue
        print(f"{slot:%H:%M} UTC: {why}, so backup post {b['id']} goes out instead")
        mid, err, state = with_retries(b, dry, slot=slot)
        if state == "skipped": continue
        if mid:
            if not dry: _set(b, status="published", media_id=mid, publish_at=slot.isoformat(), published_at=now.isoformat(), published_by=WHO(), used_for=why)
            return None
        if state == "uncertain":
            if not dry: _set(b, status="uncertain", publish_at=slot.isoformat(), error=str(err)[:300])
            return f"{slot:%H:%M} UTC: backup post {b['id']} may or may not have gone out ({err}); check Instagram, nothing else was posted"
        if not dry: _set(b, status="failed", error=str(err)[:300])
    return f"{slot:%H:%M} UTC: {why}, and no backup post could go out"


def cleanup(q, now):
    """Delete each post's images 48 hours after it published. Returns the files removed."""
    gone = []
    for e in (q["posts"] + q["bank"] if isinstance(q, dict) else q):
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
    if PAUSE.exists() and not dry:
        print("PAUSED_INSTAGRAM is in the repo: nothing is published"); return []
    q = load()
    if not dry:                                       # fix 22: a post left "uncertain" is never tried again; it is settled once Instagram shows it
        for e in entries(q):
            if e.get("status") == "uncertain":
                mid = already_published(e, hours=48)
                if mid: _set(e, status="published", media_id=mid, published_at=e.get("published_at") or now.isoformat(), note="was uncertain; found on Instagram")
    todo = [e for e in q["posts"] if e["id"] == only] if only else due(q, now)
    if dry and not todo: todo = [e for e in q["posts"] if e.get("status") in ("pending", "dry-run", "paused")][:1]
    if dry and todo and os.environ.get("IG_QUEUE_PUSH") == "git":       # fix 22: prove this runner can claim on GitHub (changes no status)
        ok, _ = cas(todo[0]["id"], lambda y: y.update(dry_run_claim_test=now.isoformat()), why=f"dry run claim test {todo[0]['id']}")
        print(f"claim test on GitHub: {'ok' if ok else 'refused'}")
    problems = []
    for e in todo:
        slot = dt.datetime.fromisoformat(e["publish_at"])
        # a post deleted from Facebook only, on the dashboard, has no fb_post_id any more: it still goes out here
        if e.get("fb_post_id") and not fb_still_there(e["fb_post_id"]):
            print(f"{e['id']}: Facebook post was removed, so it is skipped on Instagram too")
            if not dry: e.update(status="skipped", published_at=now.isoformat())
            p = from_bank(q, slot, "its post was removed on Facebook", dry, now)
            if p: problems.append(p)
            continue
        if not dry:
            why = still_due(e, now)
            if why: print(f"{e['id']}: skipped, {why}"); continue
        mid, err, state = with_retries(e, dry)
        if state == "skipped":
            print(f"{e['id']}: skipped, someone else has it ({e.get('status')})"); continue
        if mid:
            print(f"{e['id']}: {'containers ready, status FINISHED (dry run, not published)' if dry else 'published as ' + mid}")
            if not dry: _set(e, status="published", media_id=mid, published_at=now.isoformat(), published_by="unknown" if e.get("note", "").startswith("found already") else WHO())
            if e.get("readback_error"): problems.append(f"{e.get('title', e['id'])}: {e['readback_error']} (Instagram cannot delete it through the API; check it by hand)")
        elif state == "uncertain":
            _set(e, status="uncertain", error=str(err)[:300])
            problems.append(f"{e.get('title', e['id'])}: media_publish errored ({err}) and Instagram does not show yet whether it went out; it is NOT tried again and no backup post goes out. Check Instagram")
        else:
            if not dry: _set(e, status="failed", error=str(err)[:300])
            p = from_bank(q, slot, f"{e.get('title', e['id'])} failed ({err})", dry, now)
            if p: problems.append(p)
    if not only:
        for slot in missing_slots(q, now):
            p = from_bank(q, slot, "nothing was queued for this time", dry, now)
            if p: problems.append(p)
    if not dry and os.environ.get("GITHUB_ACTIONS") == "true" and os.environ.get("IG_QUEUE_PUSH") == "git":
        # fix 22: every status change is already on GitHub (compare-and-swap commits). The run's last commit starts from
        # GitHub's latest queue, so it never overwrites a change the PC made meanwhile.
        try: _git("fetch", "-q", "origin", "main"); _git("reset", "-q", "--hard", "origin/main"); q = load()
        except Exception as x: print(f"could not read GitHub's latest queue ({x}); saving this run's copy")
    gone = [] if dry else cleanup(q, now)
    if not dry: QUEUE.write_text(json.dumps(q, indent=1, ensure_ascii=False), encoding="utf-8")
    if problems: alert("Whoa HQ: Instagram post failed", ("; ".join(problems) + ". Already tried: building it 3 times, publishing it once (never twice), then the backup bank.")[:900])
    print(f"done: {len(todo)} due, {len(problems)} problems, {len(gone)} old images deleted")
    return problems


def health(now=None):
    """Did today's 09:00 UK post go out? (Called by the PC's health check, and usable here too.)"""
    return morning_ok(load(), now or dt.datetime.now(dt.timezone.utc))


def morning_ok(q, now):
    """True/False for today's first post, or None when nothing was queued for this morning."""
    first = [e for e in entries(q) if e["publish_at"][:10] == now.date().isoformat() and e["publish_at"] <= now.isoformat()]
    if not first: return None
    e = min(first, key=lambda e: e["publish_at"])
    if e.get("status") == "published": return True
    # removed on Facebook or failed: fine only if a backup post went out for that time instead
    return any(b.get("status") == "published" and b.get("publish_at") == e["publish_at"] for b in entries(q))


if __name__ == "__main__":
    if "--health" in sys.argv:
        ok = health(); print({None: "nothing queued this morning", True: "morning post went out", False: "morning post did NOT go out"}[ok])
        if ok is False: alert("Whoa HQ: Instagram morning post missing", "Today's first Instagram post has not published.")
        sys.exit(1 if ok is False else 0)
    sys.exit(1 if run(dry="--dry-run" in sys.argv) else 0)
