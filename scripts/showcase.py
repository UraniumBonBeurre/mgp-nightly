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

Vitrine de l'accueil (16/12) : « Les pépites du jour » et « Viennent de baisser » étaient classées au seul pourcentage
(adaptateur de câble à 2,99 €, dose de lavage pour robot). Même méthode : produits d'au moins FRONT_MIN €, sans accessoire,
puis Gemini retient les produits phares, d'un rayon différent chacun. Écrit pages/front/{m}.json : { date, deals: [EAN…],
drops: [EAN…] } ; le Worker (index.ts, listPage) ne montre que ceux dont la remise ou la baisse tient toujours.

    python3 scripts/showcase.py                # tous les marchés
    python3 scripts/showcase.py --market fr    # un marché
    python3 scripts/showcase.py --dry-run      # affiche sans écrire
"""

import argparse
import json
import re
import sys
from collections import defaultdict
from datetime import date, timedelta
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


# Accueil : prix des produits ; 8 par section, sinon 4 (4 par ligne) : moins de produits plutôt que des produits à côté
FRONT_MIN, FRONT_MAX, FRONT_SIZES = 80, 1500, (8, 4)
FRONT_SKIP = {"autres", "composants-pc", "reseau-stockage", "peripheriques", "impression", "bureau-papeterie", "animaux", None}   # trop spécifiques
FRONT_SKIP_SOUS = {"", "sante-pharmacie", "complements-nutrition"}
_ACCESSORY_WORD = re.compile(r"\b(" + "|".join(re.escape(w.strip()) for w in ACCESSORY) + r")s?\b", re.IGNORECASE)
FRONT_LISTS = {
    "deals": "deal_ok=eq.true&discount_pct=gte.20&saving=gte.20",                      # mêmes seuils que worker/src/rayon.ts
    "drops": "drop_pct=gte.10&price_changed_at=gte.{since}",
}
FRONT_PROMPT = (
    "You choose the shop window of the home page of a price comparison website (country: {market}, month: {month}). Two rows: "
    "'deals' (discount announced by the shop) and 'drops' (price we saw fall). For each row below "
    "(id<TAB>department/sub-department<TAB>product title<TAB>price, shop), pick 14 product ids, the most desirable and best known first (fewer only when fewer fit). "
    "These products must appeal to almost everybody and be understood at a glance: well-defined main products such as a TV, a "
    "laptop, a tablet, a robot vacuum, a watch, headphones, a camera, a coffee machine, a bike, sneakers, a coat or a bag, from "
    "brands most people know. Cover as many DIFFERENT departments as possible (one or two products each), and never the same kind "
    "of product twice, even across the two rows. NEVER pick: accessories, spare parts, consumables, adapters, mounts, car "
    "radios or car parts, hunting, weapon or tactical gear, professional or workshop equipment, network or server hardware, book "
    "sets, novelty jewellery or tableware, artificial grass, items filed in the wrong department, unknown brands when a known one exists, unclear or badly written titles, prices that look wrong.\n\n")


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


def ask(cands: dict[str, list[dict]], month: str, intro: str | None = None) -> dict[str, list[int]]:
    import random
    import time
    import urllib.error
    import urllib.request
    blocks = []
    for ray, items in cands.items():
        lines = "\n".join(f"{i}\t{x['sr']}\t{x['t'][:110]}" + (f"\t{x['x']}" if x.get("x") else "") for i, x in enumerate(items))
        blocks.append(f"## {ray}\n{lines}")
    prompt = intro + "\n\n".join(blocks) if intro else ("You choose the showcase of each department of a French price comparison website (month: " + month + "). "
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


def front_candidates(market: str, where: str, today: date) -> list[dict]:
    """Produits possibles d'une section de l'accueil, les mieux classés d'abord : au plus 4 par sous-rayon, 12 par rayon et
    30 par boutique. Baisses de 6 jours au plus : encore dans les 7 jours du Worker en fin de journée."""
    rows = tp._sb("GET", f"products_ean?select=ean,title,rayon,sous_rayon,min_price,best_merchant,merchants_count&market=eq.{market}"
                         f"&offers_count=gt.0&image_url=not.is.null&sous_rayon=not.is.null&min_price=gte.{FRONT_MIN}&min_price=lte.{FRONT_MAX}"
                         f"&{where.format(since=(today - timedelta(days=6)).isoformat())}&order=mix.asc.nullslast&limit=1000") or []
    per = defaultdict(int)
    out = []
    for r in rows:
        sr = f"{r['rayon']}/{r['sous_rayon']}"
        caps = ((sr, 4), (r["rayon"], 12), (f"@{r['best_merchant']}", 30))
        if (r["rayon"] in FRONT_SKIP or r["sous_rayon"] in FRONT_SKIP_SOUS or "autre" in r["sous_rayon"] or "accessoire" in r["sous_rayon"]
                or _ACCESSORY_WORD.search(r["title"] or "") or cs._REFURB_WORD.search(r["title"] or "") or any(per[k] >= n for k, n in caps)):
            continue
        for k, _ in caps:
            per[k] += 1
        out.append({"e": r["ean"], "t": r["title"], "r": r["rayon"], "sr": sr, "shop": r["best_merchant"],
                    "n": r["merchants_count"] or 0, "x": f"{float(r['min_price']):.0f}, {r['best_merchant']}"})
    return out


def pick_front(items: list[dict], ids: list[int], taken: set[str]) -> list[dict]:
    """Produits de la section : ceux de Gemini, un par rayon d'abord puis deux, 4 fois la même boutique au plus, jamais deux du
    même sous-rayon, et de préférence aucun sous-rayon déjà montré dans l'autre section (`taken`). Moins de 4 : choix
    automatique, produits comparés puis les mieux classés."""
    out: list[dict] = []

    def add(pool, per_rayon, per_shop, avoid=frozenset()):
        for x in pool:
            if (x["sr"] not in avoid and all(o["sr"] != x["sr"] for o in out) and sum(o["r"] == x["r"] for o in out) < per_rayon
                    and sum(o["shop"] == x["shop"] for o in out) < per_shop):
                out.append(x)

    chosen = [items[i] for i in ids if isinstance(i, int) and 0 <= i < len(items)]
    add(chosen, 1, 4, taken)
    add(chosen, 2, 4, taken)
    add(chosen, 2, 4)
    if len(out) < min(FRONT_SIZES):
        add(chosen, 4, 4)
        add(sorted(items, key=lambda x: x["n"] < 2), 4, 4)
    return out[:next((n for n in FRONT_SIZES if len(out) >= n), 0)]


def build_front(market: str, today: date) -> tuple[dict, dict]:
    cands = {k: c for k, where in FRONT_LISTS.items() if (c := front_candidates(market, where, today))}
    intro = FRONT_PROMPT.format(market=market, month=MONTHS[today.month - 1])
    answers = ask(cands, MONTHS[today.month - 1], intro) if GOOGLE_AI_API_KEY and cands else {}
    out, taken = {"date": today.isoformat()}, set()
    for k, items in cands.items():
        chosen = pick_front(items, answers.get(k, []), taken)
        taken |= {x["sr"] for x in chosen}
        out[k] = [x["e"] for x in chosen]
    print(f"{market} : accueil, " + ", ".join(f"{k} {len(out[k])} sur {len(c)} ({'Gemini' if answers.get(k) else 'automatique'})" for k, c in cands.items()))
    return out, cands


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
        front, cands = build_front(m, today)
        if args.dry_run:
            for k, items in cands.items():
                by = {x["e"]: x for x in items}
                print(f"  {k}\n" + "\n".join(f"    {i + 1:2} {by[e]['sr'][:44]:44} {by[e]['x'][:30]:30} {by[e]['t'][:70]}" for i, e in enumerate(front[k])))
        else:
            cs.r2_put_json(f"pages/front/{m}.json", front)


if __name__ == "__main__":
    main()
