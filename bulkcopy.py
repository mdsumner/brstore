"""Copy a selection of a virtual store's bytes onto object storage, timed in phases.

  python bulkcopy.py <seed store> <dest s3 root> [--route NAME] [--last N] [--array NAME ...]
                     [--sel DIM=LO:HI[:STEP] ...] [--target none|public] [--jobs 1]
                     [--verify 24] [--no-seed] [--no-flat] [--out results.json]

Built for one question: how does copying Bluelink bytes from NCI Gadi in
place (sources read from /g/data, but only the 1-CPU copyq job reaches
Acacia) compare in practice with copying them from outside (Pawsey Setonix
reading NCI's THREDDS, several requests at a time)? Both routes do the same
four phases with the same code and write to the same kind of place, so the
only differences are the machine, how sources are read, and --jobs.

  1. seed    the replayed store (rows that point at the sources, made by
             "run.sh real") is copied to <dest>/store as it is: every object
             is immutable and create-only, so this is a plain copy, versions/
             last so a reader never sees a version whose objects are missing.
  2. copy    materialize.py on that store on Acacia: the selection's distinct
             ranges are fetched once, neighbours joined, packed, and its rows
             rewritten to point at the packs, one commit per 256 MB batch.
  3. verify  --verify rows of the new version, picked across the selection:
             the bytes in the pack on Acacia equal the bytes at the source
             range the seed version named (sha256). Bytes, not structure: the
             pixels of these sources were already checked against GDAL.
  4. flat    the materialized version exported as the three-file flat store
             (arrays.json plus refs_<array>.parquet, packs remapped to the
             store's own s3:// prefix) and put at <dest>/flat/. This is the
             input for re-initialising an Icechunk repository from flat byte
             refs, if one is wanted; the store itself needs none of it.

Selection: --last N is the last N steps of each array's first dimension (the
time axis of Bluelink); --sel adds to it as in materialize.py.

Credentials: the AWS_* environment, else the access_key_id,
secret_access_key and endpoint of the rclone remote $RCLONE_REMOTE (default
pawsey1197) read from the rclone config file ($RCLONE_CONFIG, else
~/.config/rclone/rclone.conf). They are never printed. An encrypted rclone
config cannot be read this way: export AWS_* yourself.

Prints one JSON object of results, also written to --out.
"""
import argparse, configparser, hashlib, json, os, platform, random, socket, sys, time
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import brstore
import materialize as M


def key_print(key):
    """8 hex characters of the key's sha256: compare across machines without showing it."""
    return hashlib.sha256(key.encode()).hexdigest()[:8]


def aws_from_rclone():
    if os.environ.get("AWS_ACCESS_KEY_ID"):
        return f"AWS_ACCESS_KEY_ID from the environment (sha256 {key_print(os.environ['AWS_ACCESS_KEY_ID'])})"
    remote = os.environ.get("RCLONE_REMOTE", "pawsey1197").rstrip(":")
    path = os.environ.get("RCLONE_CONFIG") or os.path.expanduser("~/.config/rclone/rclone.conf")
    cp = configparser.ConfigParser(interpolation=None)
    if not cp.read(path) or remote not in cp:
        sys.exit(f"bulkcopy: no AWS_* in the environment and no remote [{remote}] in {path}")
    sec = cp[remote]
    if "access_key_id" not in sec:
        sys.exit(f"bulkcopy: remote [{remote}] in {path} has no access_key_id (encrypted config? export AWS_* yourself)")
    os.environ["AWS_ACCESS_KEY_ID"] = sec["access_key_id"]
    os.environ["AWS_SECRET_ACCESS_KEY"] = sec.get("secret_access_key", "")
    ep = os.environ.get("AWS_ENDPOINT_URL") or sec.get("endpoint", "https://projects.pawsey.org.au")
    os.environ["AWS_ENDPOINT_URL"] = ep if "://" in ep else "https://" + ep
    os.environ.setdefault("AWS_REGION", "us-east-1")
    return f"rclone remote {remote} in {path} (access_key_id sha256 {key_print(sec['access_key_id'])})"


def seed(src_root, dest, jobs):
    """Copy every object of a local store to dest, versions/ and tags/ last."""
    keys = []
    for dirpath, _, files in os.walk(src_root):
        for f in files:
            keys.append(os.path.relpath(os.path.join(dirpath, f), src_root).replace(os.sep, "/"))
    late = [k for k in keys if k.startswith(("versions/", "tags/"))]
    early = [k for k in keys if k not in set(late)]
    nbytes = 0

    def put(k):
        with open(os.path.join(src_root, k), "rb") as f:
            data = f.read()
        dest.put_new(k, data)  # False if it is there already: same name, same bytes
        return len(data)

    with ThreadPoolExecutor(jobs) as pool:
        for group in (early, sorted(late, key=lambda k: (k.split("/")[0], len(k), k))):
            nbytes += sum(pool.map(put, group))
    return {"objects": len(keys), "mb": round(nbytes / 2**20, 3)}


def sample_rows(s, m, arrays, sel, k):
    """k rows of the selection, as (array, key, path, offset, size), spread across it."""
    rows = []
    for name, nd, t in M.planned_rows(s, m, arrays, sel):
        cols = [t[f"dim_{d}"].to_pylist() for d in range(nd)]
        for i, (p, o, z) in enumerate(zip(t["path"].to_pylist(), t["offset"].to_pylist(), t["size"].to_pylist())):
            rows.append((name, tuple(c[i] for c in cols), p, o, z))
    random.Random(1).shuffle(rows)
    return rows[:k]


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("seed", help="local replayed store (run.sh real makes $BR_WORK/real/real-store)")
    ap.add_argument("dest", help="s3://bucket/prefix for this route; the store goes to <dest>/store")
    ap.add_argument("--route", default=socket.gethostname().split(".")[0])
    ap.add_argument("--last", type=int, default=8, help="last N steps of dim 0 (0: all)")
    ap.add_argument("--array", action="append")
    ap.add_argument("--sel", action="append")
    ap.add_argument("--target", default="public")
    ap.add_argument("--base", default="")
    ap.add_argument("--jobs", type=int, default=1)
    ap.add_argument("--seed-jobs", type=int, default=8, help="parallel PUTs while seeding")
    ap.add_argument("--verify", type=int, default=24)
    ap.add_argument("--no-seed", action="store_true", help="the store is at <dest>/store already")
    ap.add_argument("--no-flat", action="store_true")
    ap.add_argument("--out")
    A = ap.parse_args(argv)
    jobs = max(1, min(A.jobs, 10))  # NCI THREDDS: 10 at once is thought safe
    dest = A.dest.rstrip("/")
    if not dest.startswith("s3://"):
        sys.exit("bulkcopy: dest must be s3://bucket/prefix")
    creds = aws_from_rclone()
    print(f"[{A.route}] credentials: {creds}; endpoint {os.environ.get('AWS_ENDPOINT_URL')}", flush=True)

    try:
        cpus = len(os.sched_getaffinity(0))
    except AttributeError:
        cpus = os.cpu_count()
    R = {"route": A.route, "host": socket.gethostname(), "cpus_usable": cpus, "python": platform.python_version(),
         "pbs_queue": os.environ.get("PBS_QUEUE"), "slurm_partition": os.environ.get("SLURM_JOB_PARTITION"),
         "target": A.target, "jobs": jobs, "dest": dest + "/store", "credentials": creds,
         "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    T = R["seconds"] = {}

    t0 = time.time()
    if not A.no_seed:
        R["seed"] = seed(os.path.abspath(A.seed), brstore.S3Objects(dest + "/store"), max(1, A.seed_jobs))
    T["seed"] = round(time.time() - t0, 2)
    print(f"[{A.route}] seed: {R.get('seed')} in {T['seed']} s", flush=True)

    s = brstore.Store(dest + "/store")
    m0 = s.manifest(s.latest())
    table = m0["table"]
    arrays = [a for a in table["arrays"] if a["storage"] == "referenced" and (a["array"] in A.array if A.array else a["kind"] == "data")]
    if not arrays:
        sys.exit("bulkcopy: no referenced data array" + (f" named {', '.join(A.array)}" if A.array else ""))
    sel = M.parse_sel(A.sel)
    if A.last:
        d0 = {a["dims"][0] for a in arrays}
        if len(d0) != 1:
            sys.exit(f"bulkcopy: --last needs one first dimension, the arrays have {sorted(d0)}")
        n = max(a["shape"][0] for a in arrays)
        sel.setdefault(d0.pop(), (max(0, n - A.last), n, 1))
    R["selection"] = {"arrays": [a["array"] for a in arrays], "sel": {k: list(v) for k, v in sel.items()},
                      "from_version": m0["version"]}
    R["plan"] = M.plan(s, m0, arrays, sel)
    print(f"[{A.route}] plan: {json.dumps(R['plan'])}", flush=True)
    if not R["plan"]["rows"]:
        sys.exit("bulkcopy: nothing to fetch: the selection is in packs already (use a fresh dest)")
    check = sample_rows(s, m0, arrays, sel, A.verify)

    read = M.source_reader(table, A.target, A.base)
    t0 = time.time()
    r = M.materialize(s, arrays, sel, read, jobs)
    T["copy"] = round(time.time() - t0, 2)
    R["copy"] = {k.replace("bytes_", "mb_"): (round(v / 2**20, 3) if k.startswith("bytes_") else v) for k, v in r.items()}
    R["copy"]["mb_per_s"] = round(r["bytes_packed"] / 2**20 / max(T["copy"], 1e-9), 2)
    print(f"[{A.route}] copy: {json.dumps(R['copy'])}", flush=True)

    t0 = time.time()
    m1 = s.manifest(s.latest())
    bad = []
    for name, key, p, o, z in check:
        row = s.chunk_row(m1, name, key)
        got = s.o.get(row["path"], row["offset"], row["size"]) if row and row["path"].startswith("packs/") else None
        if got is None or hashlib.sha256(got).digest() != hashlib.sha256(read(p, o, z)).digest():
            bad.append([name, list(key)])
    T["verify"] = round(time.time() - t0, 2)
    R["verify"] = {"rows": len(check), "equal": len(check) - len(bad), "differ": bad[:10]}
    print(f"[{A.route}] verify: {len(check) - len(bad)} of {len(check)} rows equal to their source bytes", flush=True)

    if not A.no_flat:
        t0 = time.time()
        out = os.path.join(os.environ.get("TMPDIR", "/tmp"), f"bulkcopy-flat-{os.getpid()}")
        v = s.checkout(m1["version"], out, "acacia", [])
        o = brstore.S3Objects(dest + "/flat")
        mb = 0
        for f in sorted(os.listdir(out)):
            with open(os.path.join(out, f), "rb") as fh:
                data = fh.read()
            o.put_new(f, data)
            mb += len(data)
        T["flat"] = round(time.time() - t0, 2)
        R["flat"] = {"version": v, "where": dest + "/flat", "files": len(os.listdir(out)), "mb": round(mb / 2**20, 3)}
        print(f"[{A.route}] flat export of version {v}: {R['flat']}", flush=True)

    T["total"] = round(sum(T.values()), 2)
    R["passed"] = not bad
    txt = json.dumps(R, indent=1)
    print(txt)
    if A.out:
        with open(A.out, "w") as f:
            f.write(txt + "\n")
    remote = os.environ.get("RCLONE_REMOTE", "pawsey1197").rstrip(":")
    print(f"remove with: rclone purge {remote}:{dest[len('s3://'):]}")
    return 0 if not bad else 1


if __name__ == "__main__":
    sys.exit(main())
