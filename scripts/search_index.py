#!/usr/bin/env python3
"""
scripts/search_index.py — Recherche, filtres et listes des rayons sans base de données (27/12)

Un fichier R2 par marché (search/{marché}.bin), refait par le relevé de nuit ; le Worker n'en lit que les morceaux utiles
(worker/src/search.ts, même format des deux côtés). Avant : chaque recherche et chaque filtre interrogeait Supabase, coupé
le 24/12 (quota de sortie).

Produits rangés par intérêt (colonne mix) : leur rang est leur numéro. Le fichier, entiers sur 4 octets (petit-boutiste) :
    en-tête    JSON complété par des espaces, HEAD octets : place de chaque partie, synonymes, rayons attendus, mots d'accessoires
    colonnes   une valeur par produit : flags, rayon (1 octet), sous (2), prix, reconditionné, écart, bon plan, marque, boutique (4)
    marques    une ligne « nom normalisé \\t nom \\t produits », les plus fournies d'abord
    table      début de chaque casier de mots (BUCKETS + 1)
    casiers    mots rangés par leurs 3 premiers caractères : [nombre de mots][longueur + mot]…[produits par mot]…[produits]…
    fiches     une ligne JSON par produit (colonnes COLS), complétée à la même longueur

    python3 scripts/search_index.py [--out DOSSIER]     # --out : écrit sur le disque au lieu de R2
"""

import json
import re
import sys
import unicodedata
from array import array
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from local_db import call, r2  # noqa: E402
from settings import R2_BUCKET_NAME  # noqa: E402

MARKETS = ("fr", "uk", "us", "de", "it", "es")
HEAD, BUCKETS = 65536, 2048
MAX_ROW = 1400                   # fiche plus longue (image à rallonge) : sans image
COLS = ("ean,slug,title,brand,category,rayon,image_url,offers_count,merchants_count,min_price,max_price,price_gap,old_price,discount_pct,"
        "refurbished_min_price,best_merchant,updated_at,prev_price,price_changed_at,drop_pct,lowest_since,mix,sous_rayon,deal_ok,saving").split(",")
ACC, NO_IMAGE, REFURB_TITLE = 1, 2, 4                          # flags
OTHER, FIRST, LAST = 63, 8, 62                                 # place d'un mot : 63 = marque ou catégorie, 8 = premier mot après la marque
REFURB = {"fr": "reconditionn", "uk": "refurbish", "us": "refurbish", "de": "generalüberholt", "it": "ricondizionat", "es": "reacondicionad"}  # rayon.ts
DEAL_PCT, DEAL_SAVING, DROP_DAYS = 20, 20, 7                   # rayon.ts, dealFilter

# Mots d'accessoires et « pour… » : mêmes listes que search_is_accessory (supabase/migrations/20261222b_search_accessories.sql)
ACC_WORDS = (r"coques?|housses?|etuis?|sacoches?|sacs?|backpacks?|rucksacks?|sac a dos|spares?|spare parts?|cooling|ersatzteile?|ricambi|repuestos?|"
             r"nettoyants?|cleaners?|magnets?|aimants?|pochettes?|protections?|protege|films?|verre trempe|chargeurs?|cables?|cordons?|adaptateurs?|"
             r"filtres?|supports?|socles?|station d accueil|hubs?|docks?|skins?|stickers?|autocollants?|bracelets?|manettes?|antivols?|brosses?|"
             r"boitiers?|cases?|covers?|sleeves?|bags?|protectors?|tempered glass|chargers?|adapters?|adaptors?|locks?|filters?|stands?|mounts?|"
             r"holders?|straps?|controllers?|grips?|decals?|enclosures?|replacement|keycaps?|caps?|hulle|tasche|schutzfolie|panzerglas|ladegerat|"
             r"ladekabel|kabel|halterung|gehause|custodia|pellicola|caricatore|cavo|adattatore|supporto|funda|carcasa|protector|cargador|adaptador|"
             r"soporte|brackets?|aerials?|splitters?|remotes?|telecommandes?|meubles?|"
             r"[a-z]*(?:halter|halterung|halterungen|stander|hulle|hullen|taschen?|kabel|folien?|ladegerat|netzteil|klemme|armband|adapter|reiniger|"
             r"ersatz|schloss)|lowboards?|kommoden?|smartphonebox|contenitor[ei]|testin[ae]|cinghi[ae]|sacchett[oi]|spazzol[ae]|ricambio|staff[ae]|"
             r"cinturin[oi]|custodie|cavi|caricabatterie|vetro temperato|fundas|carcasas|cargadores|soportes|correas?|recambios?|repuesto|cristal templado")
ACC_CATS = "accessoires?|accessories|accessory|zubehor|accessori|accesorios"
FOR = "pour|for|fur|per|para|compatible|compatibile|kompatibel"
RE_ACC = re.compile(rf"\b(?:{ACC_WORDS})\b")
RE_ACC_CAT = re.compile(rf"\b(?:{ACC_WORDS}|{ACC_CATS})\b")
RE_AFTER = re.compile(rf"(?:{ACC_WORDS}|units?|cabinets?)\b")          # accessoire juste après le mot (« TV Unit »)
FOR_WORDS = set(FOR.split("|"))


def norm(s: str | None) -> str:
    """Comme search_norm (SQL) et searchNorm (worker/src/api.ts)."""
    s = unicodedata.normalize("NFKD", s or "")
    s = "".join(c for c in s if not "\u0300" <= c <= "\u036f").lower().replace("œ", "oe").replace("æ", "ae").replace("ß", "ss").replace("ø", "o")
    return re.sub(r"[^a-z0-9]+", " ", s).strip()


def fnv(s: str) -> int:
    """Empreinte sur 4 octets (FNV-1a, UTF-8), jamais 0. Même calcul dans search.ts."""
    h = 0x811C9DC5
    for b in s.encode():
        h = ((h ^ b) * 0x01000193) & 0xFFFFFFFF
    return h or 1


def bucket_of(word: str) -> int:
    """Casier d'un mot : ses 3 premiers caractères ; un code-barres entier a le sien (sinon tous ceux d'un pays ensemble)."""
    return fnv(word if len(word) >= 8 and word.isdigit() else word[:3]) % BUCKETS


def words_of(p: dict) -> dict[str, int]:
    """Mots d'un produit → place dans le titre (6 bits) et « accessoire de ce mot » (« coque pour iPhone » : iphone)."""
    brand, title = norm(p["brand"]).split(), norm(p["title"]).split()
    lead = len(brand) if brand and title[:len(brand)] == brand and len(brand) <= FIRST else 0
    out: dict[str, int] = {}
    after_for = False
    for i, w in enumerate(title):
        rel = after_for or any(RE_AFTER.match(" ".join(title[j:j + 3])) for j in range(i + 1, min(i + 5, len(title))))
        out.setdefault(w, min(FIRST - lead + i, LAST) | (64 if rel else 0))
        after_for = after_for or w in FOR_WORDS
    for i, w in enumerate(brand):                              # marque absente du titre : comme si elle le précédait
        out.setdefault(w, FIRST - len(brand) + i if len(brand) <= FIRST else OTHER)
    for w in [*norm(p["category"]).split(), p["ean"]]:
        out.setdefault(w, OTHER)
    return out


def is_accessory(p: dict) -> bool:
    last = norm(re.sub(r"^.*[/>|]", "", p["category"] or ""))
    return bool(RE_ACC.search(" ".join(norm(p["title"]).split()[:6])) or RE_ACC_CAT.search(last))


def cents(v) -> int:
    return 0 if v is None else min(round(float(v) * 100), 0xFFFFFFFE)


def deal_ranks(rows: list[dict], since: str) -> array:
    """Rang de chaque produit dans le tri « Bons plans » (rayon.ts, rayonOrder), 0 = pas un bon plan."""
    num = lambda v: -1e9 if v is None else float(v)  # noqa: E731
    ok = [i for i, p in enumerate(rows) if (p["deal_ok"] and num(p["discount_pct"]) >= DEAL_PCT and num(p["saving"]) >= DEAL_SAVING)
          or (p["drop_pct"] is not None and (p["price_changed_at"] or "") >= since)]
    ok.sort(key=lambda i: (not rows[i]["deal_ok"], -num(rows[i]["deal_score"]), -num(rows[i]["drop_pct"]), rows[i]["ean"]))
    out = array("I", bytes(4 * len(rows)))
    for rank, i in enumerate(ok, 1):
        out[i] = rank
    return out


def build(market: str, rows: list[dict], synonyms: dict, intent: dict, today: str) -> bytes:
    rows.sort(key=lambda p: (not p["image_url"], p["mix"] is None, p["mix"] or 0, p["ean"]))
    rayons = sorted({p["rayon"] for p in rows if p["rayon"]})
    sous = sorted({f'{p["rayon"]}/{p["sous_rayon"]}' for p in rows if p["rayon"] and p["sous_rayon"]})
    ray_no, sous_no = {r: i + 1 for i, r in enumerate(rayons)}, {s: i + 1 for i, s in enumerate(sous)}
    flags, col_rayon, col_sous = array("B"), array("B"), array("H")
    price, refurb, gap, brand, shop = (array("I") for _ in range(5))
    posts: dict[str, array] = {}
    brands: dict[str, int] = {}
    for i, p in enumerate(rows):
        flags.append((ACC if is_accessory(p) else 0) | (0 if p["image_url"] else NO_IMAGE)
                     | (REFURB_TITLE if p["refurbished_min_price"] is not None and REFURB[market] in p["title"].lower() else 0))
        col_rayon.append(ray_no.get(p["rayon"], 0))
        col_sous.append(sous_no.get(f'{p["rayon"]}/{p["sous_rayon"]}', 0))
        price.append(cents(p["min_price"]))
        refurb.append(cents(p["refurbished_min_price"]))
        gap.append(cents(p["price_gap"]) + 1 if p["merchants_count"] >= 2 else 0)       # 0 : une seule boutique
        brand.append(fnv(p["brand"].strip().lower()) if p["brand"] else 0)
        shop.append(fnv(p["best_merchant"]) if p["best_merchant"] else 0)
        if p["brand"]:
            brands[p["brand"]] = brands.get(p["brand"], 0) + 1
        for w, at in words_of(p).items():
            posts.setdefault(w[:40], array("I")).append(i << 7 | at)

    cases: list[list[str]] = [[] for _ in range(BUCKETS)]
    for w in sorted(posts):
        cases[bucket_of(w)].append(w)
    table, body = array("I", [0]), bytearray()
    for ws in cases:
        if ws:
            names = b"".join(bytes([len(w)]) + w.encode() for w in ws)
            body += array("I", [len(ws)]).tobytes() + names + bytes(-len(names) % 4) + array("I", [len(posts[w]) for w in ws]).tobytes()
            for w in ws:
                body += posts[w].tobytes()
        table.append(len(body))

    lines = []
    for p in rows:
        line = json.dumps([p[c] for c in COLS], ensure_ascii=False, separators=(",", ":")).encode()
        lines.append(line if len(line) <= MAX_ROW else json.dumps([None if c == "image_url" else p[c] for c in COLS], ensure_ascii=False, separators=(",", ":")).encode())
    width = max(map(len, lines), default=0) + 1

    since = (datetime.fromisoformat(today) - timedelta(days=DROP_DAYS)).strftime("%Y-%m-%d")
    parts = {"flags": flags, "rayon": col_rayon, "sous": col_sous, "price": price, "refurb": refurb, "gap": gap, "deal": deal_ranks(rows, since),
             "brand": brand, "shop": shop,
             "brands": "".join(f"{norm(b)}\t{b}\t{n}\n" for b, n in sorted(brands.items(), key=lambda x: (-x[1], x[0])) if "\t" not in b).encode(),
             "table": table, "words": bytes(body), "rows": b"".join(x.ljust(width) for x in lines)}
    at, places, out = HEAD, {}, []
    for name, data in parts.items():
        raw = data if isinstance(data, bytes) else data.tobytes()
        places[name] = [at, len(raw)]
        raw += bytes(-len(raw) % 4)
        out.append(raw)
        at += len(raw)
    head = json.dumps({"v": 1, "date": today, "n": len(rows), "width": width, "cols": COLS, "parts": places, "rayons": rayons, "sous": sous,
                       "synonyms": synonyms, "intent": intent, "accessory": ACC_WORDS, "for": FOR}, ensure_ascii=False, separators=(",", ":")).encode()
    if len(head) > HEAD:
        sys.exit(f"en-tête trop long : {len(head)} octets")
    return head.ljust(HEAD) + b"".join(out)


def read(market: str) -> list[dict]:
    """Produits en vente d'un marché, par pages de 1 000 (plafond de PostgREST)."""
    select, out, last = ",".join([*COLS, "deal_score"]), [], ""
    while True:
        page = json.loads(call(f"products_ean?select={select}&market=eq.{market}&offers_count=gt.0&ean=gt.{last}&order=ean&limit=1000"))
        out += page
        if len(page) < 1000:
            return out
        last = page[-1]["ean"]


def main():
    folder = Path(sys.argv[sys.argv.index("--out") + 1]) if "--out" in sys.argv else None
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    synonyms = {r["term"]: r["alts"] for r in json.loads(call("search_synonyms?select=term,alts"))}
    intent = {r["term"]: r["rayons"] for r in json.loads(call("search_intent?select=term,rayons"))}
    s3 = None if folder else r2()

    def one(market: str) -> str:
        rows = read(market)
        if len(rows) < 1000:
            raise RuntimeError(f"{market} : {len(rows)} produits seulement, fichier de la veille gardé")
        data = build(market, rows, synonyms, intent, today)
        if folder:
            (folder / f"{market}.bin").write_bytes(data)
        else:
            tmp = Path(f"search-{market}.bin")
            tmp.write_bytes(data)
            s3.upload_file(str(tmp), R2_BUCKET_NAME, f"search/{market}.bin", ExtraArgs={"ContentType": "application/octet-stream", "CacheControl": "no-store"})
            tmp.unlink()
        return f"  {market} : {len(rows)} produits, {len(data) / 1048576:.0f} Mo"

    with ThreadPoolExecutor(max_workers=2) as pool:
        for line in pool.map(one, MARKETS):
            print(line, flush=True)


if __name__ == "__main__":
    main()
