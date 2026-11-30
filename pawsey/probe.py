"""What only real object storage can answer, asked of one S3 prefix.

  python probe.py s3://bucket/prefix

1. Does a create-if-absent PUT (If-None-Match: *) refuse an existing key?
2. With 16 writers racing for one key, does exactly one win, and is the
   object the winner's body?
3. Is a new key visible to a listing straight after the PUT?
4. How long does one small conditional PUT take?
5. Does an overwrite-if-match PUT (If-Match: <etag>) succeed on the
   current ETag and refuse a stale one, leaving the body alone?
6. With 16 writers holding the same ETag, does exactly one If-Match PUT
   win, and is the object the winner's body?
7. Does a server-side copy work (Icechunk copies `repo` before each
   commit)?

1 to 4 are brstore's protocol (create-only). 5 to 7 are Icechunk 2's: it
commits by If-Match on one mutable object, `repo`, and is not safe on a
service that ignores If-Match.

Everything it writes is under <prefix>/probe/ and is deleted at the end.
Exit status 0 only if 1, 2 and 3 hold: brstore's commit protocol rests on
them. 5 to 7 are reported as `icechunk_protocol_safe_here` and do not
change the exit status.
"""
import json, os, statistics, sys, threading, time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from brstore import S3Objects

o = S3Objects(sys.argv[1].rstrip("/"))
tag = "%d-%d" % (os.getpid(), int(time.time()))
out, made = {}, []

k = f"probe/{tag}-once"
made.append(k)
try:
    first, second = o.put_new(k, b"first"), o.put_new(k, b"second")
except Exception as e:  # noqa: an endpoint that rejects the header outright
    print(json.dumps({"conditional_put_error": f"{type(e).__name__}: {e}"[:600], "commit_protocol_safe_here": False}, indent=1))
    sys.exit(1)
out["create_then_create"] = [first, second]
out["second_put_refused"] = bool(first and not second and o.get(k) == b"first")

k = f"probe/{tag}-race"
made.append(k)
wins = []
gate = threading.Barrier(16)


def racer(i):
    gate.wait()
    if o.put_new(k, b"writer-%02d" % i):
        wins.append(i)


th = [threading.Thread(target=racer, args=(i,)) for i in range(16)]
[t.start() for t in th]
[t.join() for t in th]
body = o.get(k)
out["race_winners"] = len(wins)
out["race_one_winner_and_its_body"] = len(wins) == 1 and body == b"writer-%02d" % wins[0]

seen, times = 0, []
for i in range(20):
    k = f"probe/{tag}-list-{i:02d}"
    made.append(k)
    t0 = time.perf_counter()
    assert o.put_new(k, b"x" * 2000)
    times.append(time.perf_counter() - t0)
    seen += k in o.list("probe")
out["listed_straight_after_put"] = f"{seen} of 20"
out["conditional_put_ms_median"] = round(1000 * statistics.median(times), 1)
t0 = time.perf_counter()
o.list("probe")
out["list_ms"] = round(1000 * (time.perf_counter() - t0), 1)

# 5 to 7: overwrite-if-match, as Icechunk 2 commits.
ob, PreconditionError = o.ob, o.ob.exceptions.PreconditionError


def put_if_match(key, data, etag):
    try:
        return ob.put(o.store, key, data, mode={"e_tag": etag})["e_tag"]
    except PreconditionError:
        return None


try:
    k = f"probe/{tag}-match"
    made.append(k)
    e1 = ob.put(o.store, k, b"v1", mode="create")["e_tag"]
    out["put_etag_equals_head_etag"] = e1 is not None and e1 == ob.head(o.store, k)["e_tag"]
    e2 = put_if_match(k, b"v2", e1)
    stale = put_if_match(k, b"v3", e1)
    out["if_match_current_accepted"] = e2 is not None and o.get(k) in (b"v2", b"v3")
    out["if_match_stale_refused"] = stale is None and o.get(k) == b"v2"

    k = f"probe/{tag}-match-race"
    made.append(k)
    e0 = ob.put(o.store, k, b"base", mode="create")["e_tag"]
    mwins = []
    gate = threading.Barrier(16)

    def matcher(i):
        gate.wait()
        if put_if_match(k, b"writer-%02d" % i, e0) is not None:
            mwins.append(i)

    th = [threading.Thread(target=matcher, args=(i,)) for i in range(16)]
    [t.start() for t in th]
    [t.join() for t in th]
    body = o.get(k)
    out["if_match_race_winners"] = len(mwins)
    out["if_match_race_one_winner_and_its_body"] = len(mwins) == 1 and body == b"writer-%02d" % mwins[0]

    k2 = f"probe/{tag}-copy"
    made.append(k2)
    ob.copy(o.store, k, k2)
    out["copy_ok"] = o.get(k2) == body
    out["icechunk_protocol_safe_here"] = bool(
        out["if_match_current_accepted"] and out["if_match_stale_refused"]
        and out["if_match_race_one_winner_and_its_body"] and out["copy_ok"])
except Exception as e:  # noqa: an endpoint that rejects the header outright
    out["if_match_error"] = f"{type(e).__name__}: {e}"[:600]
    out["icechunk_protocol_safe_here"] = False

for k in made:
    try:
        o.delete(k)
    except Exception:
        pass
ok = out["second_put_refused"] and out["race_one_winner_and_its_body"] and seen == 20
out["commit_protocol_safe_here"] = bool(ok)
print(json.dumps(out, indent=1))
sys.exit(0 if ok else 1)
