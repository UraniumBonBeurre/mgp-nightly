#!/usr/bin/env python3
"""
scripts/site_check.py — Nos prix face à ceux des pages des boutiques, chaque lundi

Un flux peut mentir longtemps sans que rien ne casse. Premier contrôle, le 22/12 : cinq flux hors TVA (GamingKit, Akko,
MonsGeek… 13 % de nos clics, aucune vente), une boutique dont toutes les pages renvoyaient 404, une autre restée trois
semaines sur ses prix du Cyber Monday (143 £ chez nous, 249 £ chez elle).

Pour chaque boutique, SAMPLE offres tirées au sort sont comparées à leur page, à l'adresse directe (jamais le lien
affilié), une page à la fois par site. Verdict sur au moins MIN_READ pages :
  liens  presque toutes les pages sont introuvables ;
  tva    le site affiche notre prix plus la TVA du pays : flux hors taxes, à ajouter à track_prices.EX_VAT ;
  prix   le site affiche nettement plus que nous (promotion finie, prix réservé aux membres, ou code promo).
Rien n'est retiré automatiquement (Sharper Image : prix avec code, juste). Message Telegram pour les seuls nouveaux cas ;
résultat dans dashboard_cache (« site_check »). Boutiques qui refusent la lecture automatique (Darty, Fnac) : non contrôlées.

    python3 scripts/site_check.py              # tous les pays
    python3 scripts/site_check.py --dry-run    # affiche sans écrire ni prévenir
"""

import argparse
import html
import random
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
import catalog_sync as cs  # noqa: E402
import track_prices as tp  # noqa: E402
from scripts.awin_commissions import telegram  # noqa: E402

SAMPLE, MIN_READ, MAJORITY, TOLERANCE = 6, 4, 0.7, 0.04
STEP = 3             # une fiche sur trois suffit pour tirer au sort ; nombres d'offres du message arrondis d'autant
CURRENCY = {"fr": "EUR", "de": "EUR", "it": "EUR", "es": "EUR", "uk": "GBP", "us": "USD"}
LANG = {"fr": "fr-FR,fr", "de": "de-DE,de", "it": "it-IT,it", "es": "es-ES,es", "uk": "en-GB,en", "us": "en-US,en"}
COUNTRY = {"uk": "GB"}
UA = "Mozilla/5.0 (compatible; PriceCheck/1.0)"


def direct_url(url: str) -> str:
    """Adresse de la boutique, sans passer par le réseau d'affiliation."""
    q = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
    return next((q[k][0] for k in ("ued", "murl", "p") if q.get(k) and q[k][0].startswith("http")), url)


def number(text: str) -> float | None:
    t = re.sub(r"\s", "", str(text))
    t = t.replace(".", "").replace(",", ".") if re.search(r",\d{1,2}$", t) else t.replace(",", "")
    try:
        return float(re.sub(r"[^0-9.]", "", t))
    except ValueError:
        return None


def page_ratio(body: str, price: float, currency: str) -> float | None:
    """Prix de la page (données structurées) rapporté au nôtre ; 1 si notre prix y figure ; None si illisible ou autre devise."""
    seen = set(re.findall(r'(?:priceCurrency"\s*:\s*"|price:currency"[^>]*content="|itemprop="priceCurrency"[^>]*content=")([A-Z]{3})', body))
    if seen and currency not in seen:
        return None
    found = [v for block in re.findall(r"<script[^>]*application/ld\+json[^>]*>(.*?)</script>", body, re.S | re.I)
             for v in re.findall(r'"(?:price|lowPrice)"\s*:\s*"?([0-9][0-9.,]*)"?', block)]
    found += re.findall(r'price:amount"[^>]*content="([^"]+)"', body) + re.findall(r'itemprop="price"[^>]*content="([^"]+)"', body)
    prices = [n for n in map(number, found) if n]
    near = min(prices, key=lambda n: abs(n - price), default=None)
    if near and abs(near / price - 1) <= TOLERANCE:
        return 1.0
    text = html.unescape(re.sub(r"<[^>]+>", " ", re.sub(r"<(script|style)[^>]*>.*?</\1>", " ", body, flags=re.S | re.I)))
    if f"{price:.2f}" in text or f"{price:.2f}".replace(".", ",") in text:
        return 1.0
    return round(near / price, 3) if near else None


def verdict(pages: list[dict], market: str) -> str | None:
    """pages : {"code": statut HTTP, "ratio": prix de la page / le nôtre ou None}. None : trop peu de pages lues."""
    if len(pages) >= MIN_READ and sum(p["code"] in (404, 410) for p in pages) >= 0.8 * len(pages):
        return "liens"
    ratios = [p["ratio"] for p in pages if p.get("ratio")]
    if len(ratios) < MIN_READ:
        return None
    vat = cs.VAT_RATES.get(market)
    if vat and sum(abs(r / vat - 1) < 0.004 for r in ratios) >= MAJORITY * len(ratios):
        return "tva"
    return "prix" if sum(r > 1 + TOLERANCE for r in ratios) >= MAJORITY * len(ratios) else "ok"


def read_page(offer: dict) -> dict:
    m = offer["market"]
    req = urllib.request.Request(urllib.parse.quote(offer["url"], safe=":/?&=%#+,;@!~*()'$[]"), headers={
        "User-Agent": UA, "Accept": "text/html", "Accept-Language": f"{LANG[m]};q=0.9",
        "Cookie": f"localization={COUNTRY.get(m, m.upper())}; cart_currency={CURRENCY[m]}"})     # Shopify : prix du pays visé
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return {"code": r.status, "ratio": page_ratio(r.read(3_000_000).decode("utf-8", "replace"), offer["price"], CURRENCY[m])}
    except urllib.error.HTTPError as e:
        return {"code": e.code, "ratio": None}
    except Exception:  # noqa: BLE001 — site injoignable : page non lue
        return {"code": 0, "ratio": None}


def check_shop(offers: list[dict]) -> list[dict]:
    pages = []
    for o in offers:
        pages.append(read_page(o))
        if pages[-1]["code"] in (0, 401, 403, 429):   # site muet ou lecture refusée : on n'insiste pas
            break
        time.sleep(1.5)
    return pages


def samples() -> tuple[dict, dict]:
    """(boutique, site) → SAMPLE offres au plus, et nombre approché d'offres par pays. Même site pour plusieurs pays : contrôlé une fois."""
    rng, picked, count = random.Random(), defaultdict(list), defaultdict(lambda: defaultdict(int))
    for market in CURRENCY:
        with ThreadPoolExecutor(max_workers=10) as pool:
            shards = pool.map(lambda i: cs.r2_get_json(f"{cs.PREFIX}/shards/{market}/{i:03x}.json.gz") or {}, range(0, 16 ** cs.SHARD_HEX, STEP))
            for doc in (d for s in shards for d in s.values()):
                for o in doc["o"]:
                    url = direct_url(o["u"])
                    key = (o["n"], urllib.parse.urlparse(url).netloc)
                    count[key][market] += STEP
                    n = sum(count[key].values()) // STEP
                    offer = {"market": market, "price": o["p"], "url": url}
                    if len(picked[key]) < SAMPLE:
                        picked[key].append(offer)
                    elif rng.random() < SAMPLE / n:
                        picked[key][rng.randrange(SAMPLE)] = offer
    return picked, count


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    picked, count = samples()
    keys = sorted(picked, key=lambda k: -sum(count[k].values()))
    with ThreadPoolExecutor(max_workers=48) as pool:
        pages = dict(zip(keys, pool.map(lambda k: check_shop(picked[k]), keys)))
    result = {}
    for (name, host), ps in pages.items():
        what = verdict(ps, picked[(name, host)][0]["market"])
        if what:
            ratios = sorted(p["ratio"] for p in ps if p.get("ratio"))
            result[f"{name} ({host})"] = {"verdict": what, "ratio": ratios[len(ratios) // 2] if ratios else None,
                                          "offers": dict(count[(name, host)])}
    bad = {k: v for k, v in result.items() if v["verdict"] != "ok"}
    print(f"Boutiques : {len(keys)}, contrôlées : {len(result)}, à vérifier : {len(bad)}")
    say = {"liens": "pages introuvables", "tva": "prix hors TVA dans son flux", "prix": "prix plus élevés sur son site"}
    lines = {k: f"• {k}, environ {sum(v['offers'].values())} offres ({', '.join(m.upper() for m in v['offers'])}) : {say[v['verdict']]}"
                + (f" (× {v['ratio']:.2f})".replace(".", ",") if v["ratio"] and v["verdict"] != "liens" else "") for k, v in bad.items()}
    print("\n".join(lines.values()))
    if args.dry_run:
        return
    before = (tp._sb("GET", "dashboard_cache?select=value&key=eq.site_check") or [{}])[0].get("value") or {}
    now = datetime.now(timezone.utc).isoformat()
    tp._sb("POST", "dashboard_cache?on_conflict=key", [{"key": "site_check", "value": {"date": now[:10], "shops": result}, "updated_at": now}],
           prefer="resolution=merge-duplicates,return=minimal")
    new = [line for k, line in lines.items() if (before.get("shops", {}).get(k) or {}).get("verdict") != bad[k]["verdict"]]
    if new:
        telegram(f"🔎 Prix comparés aux pages de {len(result)} boutiques. Nouveaux cas à vérifier :\n\n" + "\n".join(new)
                 + "\n\nDemande à Claude de les contrôler.")


if __name__ == "__main__":
    main()
