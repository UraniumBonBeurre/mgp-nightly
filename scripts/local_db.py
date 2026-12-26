#!/usr/bin/env python3
"""
scripts/local_db.py — Base de données du relevé de nuit, sur le serveur GitHub lui-même (25/12)

Le 24/12, Supabase a coupé l'accès du site : 7 Go sortis sur 5,5 autorisés par mois. Le relevé travaille donc sur sa propre
copie de la base (PostgreSQL et PostgREST dans Docker, mêmes adresses /rest/v1/ : aucun autre script ne change), gardée dans R2
d'une nuit à l'autre. Le compartiment R2 étant public, la copie est chiffrée avec la clé de service de Supabase ; elle ne contient
ni e-mail ni identifiant de visiteur.

    python3 scripts/local_db.py start     # démarre la base et y charge la copie de la veille
    python3 scripts/local_db.py events    # verse les visites, clics, robots et ventes déposés par le Worker dans R2 (26/12)
    python3 scripts/local_db.py answers   # réponses aux requêtes des pages, lues par le Worker avant Supabase (worker/src/backup.ts)
    python3 scripts/local_db.py stats     # réponses du tableau de bord seulement (chaque heure)
    python3 scripts/local_db.py save      # renvoie la copie dans R2, la précédente gardée ; « save-hour » : sans toucher à la précédente
"""

import gzip
import hashlib
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from settings import R2_ACCESS_KEY_ID, R2_ACCOUNT_ID, R2_BUCKET_NAME, R2_SECRET_ACCESS_KEY, SUPABASE_KEY  # noqa: E402

COPY, PREVIOUS = "db/base.enc", "db/base-prev.enc"
QUEUE, DONE = "db/ev/", Path("events-done.json")
API = "http://127.0.0.1:8000/rest/v1/"
MIN_PRODUCTS = 100_000          # copie manifestement incomplète : jamais enregistrée par-dessus la bonne
NGINX = """events {} http { client_max_body_size 100m; server { listen 127.0.0.1:8000; location /rest/v1/ {
proxy_set_header Authorization ""; proxy_read_timeout 600s; proxy_pass http://127.0.0.1:3000/; } } }"""
DATE = re.compile(r"\d{4}-\d\d-\d\d(?:T[0-9A-F%:.]*Z?)?")
EAN14 = re.compile(r"^[a-z0-9]{14}$")


def r2():
    import boto3
    return boto3.client("s3", endpoint_url=f"https://{R2_ACCOUNT_ID}.r2.cloudflarestorage.com", aws_access_key_id=R2_ACCESS_KEY_ID,
                        aws_secret_access_key=R2_SECRET_ACCESS_KEY, region_name="auto")


def run(*cmd: str, **kw) -> str:
    return subprocess.run(cmd, check=True, text=True, stdout=subprocess.PIPE, **kw).stdout


def crypt(src: str, dst: str, *mode: str):
    run("openssl", "enc", *mode, "-aes-256-cbc", "-pbkdf2", "-md", "sha256", "-pass", "env:DB_PASS", "-in", src, "-out", dst,
        env={**os.environ, "DB_PASS": SUPABASE_KEY})


def call(path: str, body: str | None = None, prefer: str = ""):
    req = urllib.request.Request(API + path, data=body.encode() if body is not None else None,
                                 headers={"Content-Type": "application/json", **({"Prefer": prefer} if prefer else {})})
    with urllib.request.urlopen(req, timeout=120) as r:
        return r.read()


def start():
    r2().download_file(R2_BUCKET_NAME, COPY, "base.enc")
    crypt("base.enc", "base.dump", "-d")
    run("docker", "run", "-d", "--name", "db", "--network", "host", "--shm-size", "1g", "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
        "postgres:17", "-c", "listen_addresses=127.0.0.1", "-c", "port=5433", "-c", "shared_buffers=1GB", "-c", "maintenance_work_mem=512MB",
        "-c", "fsync=off", "-c", "max_wal_size=4GB")
    for _ in range(60):          # le premier démarrage de l'image redémarre une fois : prêt quand le port répond
        if subprocess.run(["docker", "exec", "db", "pg_isready", "-h", "127.0.0.1", "-p", "5433"], stdout=subprocess.DEVNULL).returncode == 0:
            break
        time.sleep(1)
    run("docker", "cp", "base.dump", "db:/tmp/base.dump")
    run("docker", "exec", "db", "pg_restore", "-h", "127.0.0.1", "-p", "5433", "-U", "postgres", "-d", "postgres", "--no-owner", "--no-privileges",
        "--exit-on-error", "-j", "4", "/tmp/base.dump")
    run("docker", "exec", "db", "psql", "-h", "127.0.0.1", "-p", "5433", "-U", "postgres", "-c", "analyze")
    run("docker", "run", "-d", "--name", "rest", "--network", "host", "-e", "PGRST_DB_URI=postgres://postgres@127.0.0.1:5433/postgres",
        "-e", "PGRST_DB_SCHEMAS=public", "-e", "PGRST_DB_ANON_ROLE=postgres", "-e", "PGRST_DB_MAX_ROWS=1000", "-e", "PGRST_SERVER_HOST=127.0.0.1",
        "postgrest/postgrest:v12.2.3")
    Path("nginx.conf").write_text(NGINX)
    run("docker", "run", "-d", "--name", "web", "--network", "host", "-v", f"{Path('nginx.conf').resolve()}:/etc/nginx/nginx.conf:ro", "nginx:alpine")
    for _ in range(60):
        try:
            print(f"Base du relevé prête : {json.loads(call('rpc/db_usage', '{}'))['products']} produits")
            return
        except (urllib.error.URLError, ConnectionError):
            time.sleep(1)
    sys.exit("la base du relevé ne répond pas")


def events():
    s3 = r2()
    keys = sorted(o["Key"] for page in s3.get_paginator("list_objects_v2").paginate(Bucket=R2_BUCKET_NAME, Prefix=QUEUE) for o in page.get("Contents", []))
    with ThreadPoolExecutor(max_workers=16) as pool:
        items = list(pool.map(lambda k: json.loads(s3.get_object(Bucket=R2_BUCKET_NAME, Key=k)["Body"].read()), keys))
    refused = 0
    for e in items:
        try:
            for _ in range(e["n"]):
                call(e["path"], json.dumps(e["body"]), "resolution=merge-duplicates,return=minimal")
        except urllib.error.HTTPError as err:
            refused += 1
            print(f"  ⚠ {err.code} {e['path']}")
    DONE.write_text(json.dumps(keys))          # effacés par save(), une fois la base enregistrée
    print(f"Événements versés : {len(keys) - refused} sur {len(keys)}")


def save(keep_previous: bool = True):
    n = json.loads(call("rpc/db_usage", "{}"))["products"]
    if n < MIN_PRODUCTS:
        sys.exit(f"{n} produits seulement : copie de la veille gardée")
    run("docker", "exec", "db", "pg_dump", "-h", "127.0.0.1", "-p", "5433", "-U", "postgres", "-d", "postgres", "-Fc", "-f", "/tmp/new.dump")
    run("docker", "cp", "db:/tmp/new.dump", "new.dump")
    crypt("new.dump", "new.enc", "-e")
    s3 = r2()
    if keep_previous:
        s3.copy_object(Bucket=R2_BUCKET_NAME, Key=PREVIOUS, CopySource={"Bucket": R2_BUCKET_NAME, "Key": COPY})
    s3.upload_file("new.enc", R2_BUCKET_NAME, COPY)
    done = json.loads(DONE.read_text()) if DONE.exists() else []
    for i in range(0, len(done), 1000):
        s3.delete_objects(Bucket=R2_BUCKET_NAME, Delete={"Objects": [{"Key": k} for k in done[i:i + 1000]], "Quiet": True})
    print(f"Copie de la base enregistrée : {n} produits, {Path('new.enc').stat().st_size / 1048576:.0f} Mo")


def answer_key(path: str, body: str | None = None) -> str:
    """Nom du fichier d'une réponse : introuvable sans la clé de service (taux de commission) ; les dates n'y entrent pas.
    Même calcul dans worker/src/backup.ts."""
    return "db/r/" + hashlib.sha256(f"{SUPABASE_KEY}|{DATE.sub('@', path)}|{body or ''}".encode()).hexdigest() + ".json"


def dated(path: str, now: datetime) -> str:
    """{d-7} : date d'il y a 7 jours ; {t-3} : date et heure d'il y a 3 jours (encodées)."""
    def sub(m):
        t = now + timedelta(days=int(m[2]))
        return t.strftime("%Y-%m-%d") if m[1] == "d" else t.strftime("%Y-%m-%dT%H%%3A%M%%3A%S.000Z")
    return re.sub(r"\{([dt])([+-]\d+)\}", sub, path)


def answers(*lists: str):
    s3, now = r2(), datetime.now(timezone.utc)

    def r2_json(key: str) -> dict:
        try:
            raw = s3.get_object(Bucket=R2_BUCKET_NAME, Key=key)["Body"].read()
        except s3.exceptions.NoSuchKey:
            return {}
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

    # Requêtes des pages, relevées une fois en rendant tout le site ; [adresse, corps ou null]
    queries = [(p, b) for name in lists for p, b in json.loads(s3.get_object(Bucket=R2_BUCKET_NAME, Key=answer_key(name))["Body"].read())]
    # Vitrine de l'accueil et des soldes : produits choisis cette nuit (scripts/showcase.py). {ean:…} → leurs codes, dans l'ordre du Worker
    front = {}
    for m in ("fr", "uk", "us", "de", "it", "es"):
        for row, eans in r2_json(f"pages/front/{m}.json").items():
            front[f"{m}.{row}"] = [e for e in eans if EAN14.match(e)] if isinstance(eans, list) else []
    show = r2_json("pages/showcase/fr.json").get("rayons", {})
    nav = [r["slug"] for r in json.loads(call("rpc/rayon_counts", '{"p_market":"fr"}')) if int(r["products"]) > 0 and r["slug"] != "autres"]
    front["fr.soldes"] = [e for i in range(3) for s in nav if len(show.get(s, [])) > i and EAN14.match(e := show[s][i]["e"])]

    def one(q) -> str | None:
        path, body = q
        if (m := re.search(r"\{ean:([a-z.]+)\}", path)):
            if not front.get(m[1]):
                return None
            path = path.replace(m[0], ",".join(front[m[1]]))
        path = dated(path, now)
        while True:
            try:
                raw = call(path, dated(body, now).replace("%3A", ":") if body else body)
            except urllib.error.HTTPError as e:
                return f"{e.code} {path[:120]}"
            s3.put_object(Bucket=R2_BUCKET_NAME, Key=answer_key(path, body), Body=raw, ContentType="application/json", CacheControl="no-store")
            more = re.search(r"&limit=1000&offset=(\d+)$", path)          # liste lue en entier par le Worker (allRows)
            if not more or len(json.loads(raw)) < 1000:
                return None
            path = path[:more.start(1)] + str(int(more[1]) + 1000)

    with ThreadPoolExecutor(max_workers=8) as pool:
        errors = [e for e in pool.map(one, queries) if e]
    print(f"Réponses préparées pour le site : {len(queries) - len(errors)} sur {len(queries)}")
    if errors:
        sys.exit("\n".join(errors[:10]))


if __name__ == "__main__":
    {"start": start, "events": events, "answers": lambda: answers("queries", "stats"), "stats": lambda: answers("stats"),
     "save": save, "save-hour": lambda: save(False)}[sys.argv[1]]()
