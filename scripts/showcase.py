#!/usr/bin/env python3
"""
scripts/showcase.py — Vitrine des rayons (refonte du 06/12) : 3 produits par rayon, chacun d'un sous-rayon différent

Montrée dans le menu « Rayons » de l'en-tête et dans le filtre par rayon de la page Bons plans (worker/src/ui.ts) :
le premier produit en grand, les deux autres plus petits à ses côtés. Les produits doivent être reconnaissables d'un
coup d'œil et « du moment » : candidats = produits comparés chez au moins 2 boutiques (produits connus), avec image,
les mieux classés du relevé (rang d'intérêt, colonne mix) ; Gemini Flash Lite (offre gratuite, un appel par marché)
retient dans chaque rayon les 3 plus parlants pour le mois en cours, un par sous-rayon. Réponse refusée ou incomplète :
choix automatique (sous-rayons les plus fournis, produit le mieux classé).

Écrit pages/showcase/{m}.json : { date, rayons: { slug: [ {e, s, t, i, sr}, … ] } } (EAN, slug, titre, image,
sous-rayon). Lancé chaque nuit après le catalogue (jobs/nightly.yml), lu par le Worker (index.ts, rayons()).

    python3 scripts/showcase.py                # tous les marchés
    python3 scripts/showcase.py --market fr    # un marché
    python3 scripts/showcase.py --dry-run      # affiche sans écrire
"""

import argparse
import json
import sys
from collections import defaultdict
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
import catalog_sync as cs  # noqa: E402
import track_prices as tp  # noqa: E402
from scripts.classify_rayons import API, MODELS  # noqa: E402
from settings import GOOGLE_AI_API_KEY  # noqa: E402

MARKETS = ("fr", "uk", "us", "de", "it", "es")
PER_RAYON = 60          # candidats lus par rayon (les mieux classés)
PER_SOUS = 8            # candidats gardés par sous-rayon
MONTHS = ["janvier", "février", "mars", "avril", "mai", "juin", "juillet", "août", "septembre", "octobre", "novembre", "décembre"]
# Accessoires et consommables : jamais en vitrine (même esprit que search_is_accessory côté base)
ACCESSORY = ("coque", "housse", "etui", "étui", "protection", "verre trempé", "film ", "câble", "cable", "chargeur", "adaptateur",
             "support", "filtre", "cartouche", "toner", "encre", "ruban", "ramette", "recharge", "pile", "batterie de rechange",
             "case", "cover", "charger", "adapter", "mount", "stand", "ink", "refill", "hülle", "kabel", "ladegerät", "custodia",
             "cavo", "funda", "cargador", "chaussettes", "socks", "pièce détachée", "spare")


def is_accessory(title: str) -> bool:
    t = f" {title.lower()} "
    return any(w in t for w in ACCESSORY)


def candidates(market: str) -> dict[str, list[dict]]:
    """Rayon → candidats {e, s, t, i, sr, b} : comparés (2 boutiques et plus), avec image, les mieux classés d'abord."""
    rayons = [r["slug"] for r in tp._sb("POST", "rpc/rayon_counts", {"p_market": market}) or []
              if int(r.get("products") or 0) > 0 and r["slug"] != "autres"]
    out = {}
    for ray in rayons:
        rows = tp._sb("GET", f"products_ean?select=ean,slug,title,image_url,sous_rayon,brand&market=eq.{market}&rayon=eq.{ray}"
                             f"&merchants_count=gte.2&offers_count=gt.0&image_url=not.is.null&sous_rayon=not.is.null"
                             f"&order=mix.asc.nullslast&limit={PER_RAYON}") or []
        if len({r["sous_rayon"] for r in rows}) < 3:          # peu de sous-rayons comparés : produits d'une seule boutique en plus
            rows += tp._sb("GET", f"products_ean?select=ean,slug,title,image_url,sous_rayon,brand&market=eq.{market}&rayon=eq.{ray}"
                                  f"&merchants_count=eq.1&offers_count=gt.0&image_url=not.is.null&sous_rayon=not.is.null"
                                  f"&order=mix.asc.nullslast&limit={PER_RAYON}") or []
        per = defaultdict(int)
        keep = []
        for r in rows:
            if is_accessory(r["title"] or "") or "autre" in (r["sous_rayon"] or "") or per[r["sous_rayon"]] >= PER_SOUS:
                continue
            per[r["sous_rayon"]] += 1
            keep.append({"e": r["ean"], "s": r["slug"], "t": r["title"], "i": r["image_url"], "sr": r["sous_rayon"], "b": r.get("brand") or ""})
        if keep:
            out[ray] = keep
    return out


def fallback(items: list[dict]) -> list[dict]:
    """Sans Gemini : un produit par sous-rayon, sous-rayons les plus fournis d'abord, le mieux classé de chacun."""
    count = defaultdict(int)
    for x in items:
        count[x["sr"]] += 1
    order = sorted(count, key=lambda s: -count[s])
    out = [next(x for x in items if x["sr"] == s) for s in order[:3]]
    return out + [x for x in items if x not in out][:3 - len(out)]          # moins de 3 sous-rayons : le même, autre produit


def pick(items: list[dict], ids: list[int]) -> list[dict] | None:
    """Indices choisis par Gemini → 3 produits de sous-rayons distincts (sinon None : choix automatique)."""
    chosen, seen = [], set()
    for i in ids:
        if isinstance(i, int) and 0 <= i < len(items) and items[i]["sr"] not in seen:
            chosen.append(items[i])
            seen.add(items[i]["sr"])
    if len(seen) < min(3, len({x["sr"] for x in items})):
        return None
    for i in ids:                                         # moins de 3 sous-rayons : compléter dans le même
        if len(chosen) < 3 and isinstance(i, int) and 0 <= i < len(items) and items[i] not in chosen:
            chosen.append(items[i])
    return chosen[:3] if len(chosen) >= min(3, len(items)) else None


def ask(cands: dict[str, list[dict]], month: str) -> dict[str, list[int]]:
    import random
    import time
    import urllib.error
    import urllib.request
    blocks = []
    for ray, items in cands.items():
        lines = "\n".join(f"{i}\t{x['sr']}\t{x['t'][:110]}" for i, x in enumerate(items))
        blocks.append(f"## {ray}\n{lines}")
    prompt = ("You choose the showcase of each department of a French price comparison website (month: " + month + "). "
              "For each department below (id<TAB>sub-department<TAB>product title), pick exactly 3 product ids, from 3 DIFFERENT "
              "sub-departments when the list has 3 or more (otherwise several from the same one). The product must really belong to "
              "the department (ignore misfiled items). Choose products that a shopper recognises at first glance from a small photo (iconic, well-known "
              "brands, clear main product, not an accessory, spare part or consumable), and that fit the current season "
              "(gift season in November-December). Put first the most iconic one, shown large.\n\n" + "\n\n".join(blocks))
    body = {"contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {"responseMimeType": "application/json", "temperature": 0,
                                 "responseSchema": {"type": "ARRAY", "items": {"type": "OBJECT", "required": ["d", "ids"], "properties": {
                                     "d": {"type": "STRING", "enum": list(cands)}, "ids": {"type": "ARRAY", "items": {"type": "INTEGER"}}}}}}}
    last = None
    for attempt in range(6):
        model = MODELS[min(attempt // 2, len(MODELS) - 1)]
        req = urllib.request.Request(API.format(model), data=json.dumps(body).encode(), method="POST",
                                     headers={"x-goog-api-key": GOOGLE_AI_API_KEY, "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=180) as r:
                res = json.loads(r.read())
            out = json.loads(res["candidates"][0]["content"]["parts"][0]["text"])
            return {o["d"]: o["ids"] for o in out if o.get("d") in cands and isinstance(o.get("ids"), list)}
        except urllib.error.HTTPError as e:
            last = f"{model} {e.code}"
            time.sleep(min(60, 5 * 2 ** attempt) + random.uniform(0, 2))
        except (KeyError, IndexError, json.JSONDecodeError, TimeoutError, urllib.error.URLError) as e:
            last = f"{model} {str(e)[:80]}"
            time.sleep(min(30, 3 * 2 ** attempt))
    print(f"  Gemini indisponible ({last}) : choix automatique")
    return {}


def build(market: str, today: date) -> dict:
    cands = candidates(market)
    answers = ask(cands, MONTHS[today.month - 1]) if GOOGLE_AI_API_KEY and cands else {}
    rayons, auto = {}, 0
    for ray, items in cands.items():
        chosen = pick(items, answers.get(ray, [])) if ray in answers else None
        if not chosen:
            chosen, auto = fallback(items), auto + 1
        rayons[ray] = [{k: x[k] for k in ("e", "s", "t", "i", "sr")} for x in chosen]
    print(f"{market} : {len(rayons)} rayons, {auto} en choix automatique")
    return {"date": today.isoformat(), "rayons": rayons}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--market", choices=MARKETS)
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    today = date.today()
    for m in [args.market] if args.market else MARKETS:
        data = build(m, today)
        if args.dry_run:
            for ray, xs in data["rayons"].items():
                print(f"  {ray:22} " + " | ".join(f"{x['sr']}: {x['t'][:38]}" for x in xs))
        else:
            cs.r2_put_json(f"pages/showcase/{m}.json", data)


if __name__ == "__main__":
    main()
