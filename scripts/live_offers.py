#!/usr/bin/env python3
"""
scripts/live_offers.py — Offres des grandes enseignes revues en journée (16/12)

Le relevé complet passe une fois par nuit ; Darty, Fnac et Rue du Commerce mettent leurs flux à jour plusieurs fois par
jour. Le 16/12 au soir, 12 fiches sur les 128 consultées dans la semaine avaient chez eux une offre neuve épuisée ou plus
chère depuis le matin (iPad mini : neuf à 759,99 € affiché, plus que du reconditionné à 889,99 € chez Darty).

Relit leurs 4 flux (track_prices.PERIMETER) et ceux de leurs vendeurs tiers (MARKETPLACES, 22/12 : Fnac les met à jour juste après
notre relevé, 20 % des prix changent d'une fois à l'autre), compare à l'état du matin (R2 catalog/state) et écrit les seules
différences dans catalog/live/fr/{0 à f}.json.gz (premier caractère du fragment de la fiche : un seul fichier serait trop long à lire
pour le Worker) : { at, m: [boutiques dont tous les flux ont été relus], o: { EAN: { "darty-fr-n": null (épuisée) | {p, op, sh, u si
l'offre a changé, mp : vendeur tiers} } } }. La fiche les applique et date de cette relecture les prix des boutiques relues
(worker/src/live.ts). Ni base ni historique touchés : le relevé de nuit suivant repart de ses propres données.

    python3 scripts/live_offers.py             # relit et écrit
    python3 scripts/live_offers.py --dry-run   # affiche sans écrire
"""

import argparse
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
import catalog_sync as cs  # noqa: E402
import track_prices as tp  # noqa: E402

KEY = f"{cs.PREFIX}/live/fr"
GONE_MAX = 0.10          # plus de 10 % des offres disparues d'un coup : flux incomplet, ignoré (16/12 : de 0,7 à 3 %)


def cheapest(offers) -> dict[tuple[str, str], dict]:
    """(EAN, état) → offre la moins chère : celle que montre la fiche (catalog_sync.build_product)."""
    out: dict[tuple[str, str], dict] = {}
    for o in offers:
        k = (o["k"], o["c"])
        if k not in out or o["p"] < out[k]["p"]:
            out[k] = o
    return out


def changes(merchant: str, state: dict, incoming: dict) -> dict[str, dict] | None:
    """Offres du matin épuisées (None) ou dont le prix ou le lien a changé. None si le flux paraît incomplet ou ses prix cassés.
    Vendeur tiers dont le prix devient invraisemblable (cs.MP_RANGE, comparé au matin) : offre retirée."""
    third = merchant.endswith(tp.MP)
    morning = {i: {**v, "id": i} for i, v in state.items() if v["s"] and not v["x"]}
    now = {i: {"id": i, "k": o["ean"], "c": o["condition"], "p": cs.num(o["price"]), "op": cs.num(o["old_price"]),
               "sh": cs.num(o.get("shipping")), "u": o["merchant_url"], "mp": o.get("seller")} for i, o in incoming.items() if o["in_stock"]}
    if sum(i not in now for i in morning) > GONE_MAX * len(morning) or cs.prices_crashed(state, incoming):
        return None
    live, out = cheapest(now.values()), {}
    for (ean, cond), old in cheapest(morning.values()).items():
        new = live.get((ean, cond))
        if new and third and not cs.MP_RANGE[0] * old["p"] <= new["p"] <= cs.MP_RANGE[1] * old["p"]:
            new = None
        if new is None or new["p"] != old["p"] or new["id"] != old["id"]:
            out.setdefault(ean, {})[f"{merchant}-{cond[0]}"] = new and {
                "p": new["p"], "op": new["op"], "sh": new["sh"], **({"u": new["u"]} if new["id"] != old["id"] else {}),
                **({"mp": new["mp"]} if third else {})}
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    offers: dict[str, dict] = {}
    feeds = tp.PERIMETER + tp.MARKETPLACES
    read = {f.merchant_key for f in feeds}
    for feed in feeds:
        state = cs.r2_get_json(f"{cs.PREFIX}/state/{feed.feed_id}.json.gz") or {}
        found = changes(feed.merchant_key, state, tp.download_feed(feed, only=frozenset(v["k"] for v in state.values())))
        label = f"{feed.merchant_name} ({feed.condition})"
        if found is None:
            print(f"{label} : flux incomplet ou prix cassés, ignoré")
            read.discard(feed.merchant_key)
            continue
        for ean, o in found.items():
            offers.setdefault(ean, {}).update(o)
        gone = sum(v is None for o in found.values() for v in o.values())
        print(f"{label} : {gone} épuisées, {len(found) - gone} au prix ou au lien changé")
    parts: dict[str, dict] = defaultdict(dict)
    for ean, o in offers.items():
        parts[cs.shard_of(ean)[0]][ean] = o
    if not args.dry_run:
        for x in "0123456789abcdef":
            cs.r2_put_json(f"{KEY}/{x}.json.gz", {"at": at, "m": sorted(read), "o": parts[x]}, cache_seconds=0)
    print(f"{len(offers)} produits{' (rien écrit)' if args.dry_run else ' écrits'}")


if __name__ == "__main__":
    main()
