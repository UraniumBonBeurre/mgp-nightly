#!/usr/bin/env python3
"""
catalog_sync.py — Relevé quotidien, stockage hybride Supabase + R2 (docs/PLAN-REORIENTATION.md §0.4 sexies)
==========================================================================================================

1. Pour chaque flux du périmètre (track_prices.build_perimeter) : télécharge le flux, le compare à son
   état précédent (R2 catalog/state/{feed}.json.gz), met à jour prix, prix barré, stock et historique.
2. Regroupe toutes les offres actives par produit (marché + EAN ou clé synthétique).
3. Réécrit dans R2 les fragments de fiches touchés (catalog/shards/{market}/{xxx}.json, gzip).
4. Met à jour dans Supabase l'index de navigation products_ean, pour les seuls produits modifiés.

Usage :
    .venv/bin/python catalog_sync.py                 # relevé complet
    .venv/bin/python catalog_sync.py --bootstrap     # 1re fois : historique repris de price_points
    .venv/bin/python catalog_sync.py --dry-run
"""

import argparse
import gzip
import hashlib
import heapq
import json
import math
import os
import re
import statistics
import sys
import time
import unicodedata
import urllib.parse
import urllib.request
from collections import defaultdict
from datetime import datetime, timedelta, timezone

import boto3
from botocore.config import Config

import rakuten
import track_prices as tp
from settings import AWIN_API_TOKEN, AWIN_PUBLISHER_ID, R2_ACCESS_KEY_ID, R2_ACCOUNT_ID, R2_BUCKET_NAME, R2_SECRET_ACCESS_KEY

SHARD_HEX = 3                     # 16³ = 4 096 fragments par marché
RETIRED_DAYS = 60                 # fiche d'un produit en rupture partout : gardée en ligne (worker/src/unavailable.ts)
HISTORY_MAX = 120                 # changements de prix gardés par offre
STALE_DAYS = 45                   # flux plus ancien : pas de bon plan
PERPETUAL_SHARE = 0.8             # boutique « toujours en promo » : pas de bon plan
PREFIX = "catalog"
# Au-delà, plus aucun nouveau produit dans l'index (limite gratuite : 500 Mo). Arrêt d'urgence seulement : la
# taille est tenue par CATALOG_MAX, et la place des produits retirés est réutilisée sans que le fichier rétrécisse
# (440 bloquait tout ajout dès 446 Mo, même après 143 000 retraits).
DB_GUARD_MB = 475
# Nouveaux produits ajoutés à l'index par relevé (comparables d'abord). Les ajouts massifs (100 000 lignes)
# ont saturé l'instance gratuite trois fois le 16/11 ; le reste entre aux relevés suivants (un produit absent
# de l'index est toujours repris).
NEW_ROWS_MAX = 15_000
CHANGED_ROWS_MAX = 40_000         # lignes existantes modifiées par relevé ; le reste au relevé suivant (rien n'est perdu :
                                  # l'index est comparé à chaque relevé, indépendamment de l'état des flux)
# Taille du catalogue (18/11, base pleine à 446 Mo pour 276 000 produits, ≈ 1,55 Ko chacun) : nombre de produits
# fixe, quel que soit le nombre de programmes rejoints. Les comparables d'abord, puis le reste partagé à parts
# égales entre les boutiques (select_catalog) : chaque nouveau programme réduit un peu la part des plus grosses.
CATALOG_MAX = 248_000             # 240 000 jusqu'au 15/12 ; + 8 000 pour Decathlon (SHOP_FLOORS), sans retirer d'autres produits
COMPARABLE_MAX = 150_000
SHOP_MAX = 25_000                 # par boutique et par marché, comparables compris (≈ 10 % ; 10 000 jusqu'au 25/11 bloquait Darty)
# Répartition du reste du catalogue (25/11) : chaque boutique garde ses SHOP_FLOOR meilleurs produits (variété des
# partenaires), puis la place restante va aux produits qui rapportent le plus (product_value), toutes boutiques
# confondues. Avant : parts égales par boutique et tirage au hasard dans chacune (343 PC portables sur 363 de Rue du
# Commerce absents, 8 472 paires de chaussettes présentes).
SHOP_FLOOR = 300
# Planchers particuliers (nom affiché de la boutique). Decathlon, 15/12 : au plancher commun, 684 produits gardés, les plus
# chers (prix médian 450 €), presque rien en yoga, natation ou boxe ; à 8 000, tout ce qui dépasse environ 15 €.
SHOP_FLOORS = {"Decathlon": 8_000}
# Plancher par rayon et par marché (25/11) : chaque type de produit reste trouvable (matelas, jouets avant Noël…), même
# quand la demande mesurée penche vers le high-tech : 20 % des produits candidats du rayon, entre 500 et 2 000 (tous
# s'il y en a moins), les plus intéressants d'abord. Sans lui, les jouets passaient de 912 à 539 produits en France.
RAYON_FLOOR_SHARE, RAYON_FLOOR_MIN, RAYON_FLOOR_MAX = 0.2, 500, 2000
VAT = 1.2                         # commission calculée sur le prix hors taxes (environ)
DEFAULT_PCT = 4.0                 # taux inconnu (boutique sans grille de commission lue)
VALUE_PRICE_CAP = 3000            # au-delà, le prix n'augmente plus la valeur (achats rares)
# Ordre d'affichage (rang mix) : prix moins déterminant (plafond 1 500 €, puissance 0,5) et produits vendus par
# plusieurs boutiques devant : le 25/11, avec le score de sélection, l'iPhone 18 Pro 2 To à 3 129 € passait avant
# l'iPhone 17 que les gens cherchent. Valeur × nombre de boutiques (5 au plus) depuis le 22/12, + 30 % par boutique
# avant : ChatGPT ouvre 13 fois plus une fiche à 2 boutiques qu'une fiche seule, 37 fois plus à 3.
DISPLAY_PRICE_CAP = 1200
# Variété de l'ordre d'affichage (25/11, retours d'utilisateurs simulés : 48 Apple sur 48 en tête des ordinateurs,
# 20 Samsung d'affilée, que des aspirateurs) : dans un rayon, chaque produit de plus d'une même marque, d'un même modèle
# (couleurs) ou d'un même sous-rayon vaut un peu moins pour l'ordre. Pénalité 1 / (1 + pas × place), qui s'adoucit : la
# précédente (0,88 ** place…) s'annulait dès la 50e place, 72 % des produits français étaient rangés au hasard (22/12).
BRAND_STEP, FAMILY_STEP, SOUS_STEP, SHOP_STEP = 0.3, 1.0, 0.02, 0.2
RANK_SLACK = 2 * 262144           # rang réécrit dans l'index seulement s'il bouge de plus de 2 paliers (environ 25 %)
FOREIGN_TITLE_FACTOR = 0.4        # boutique dont la plupart des titres sont dans une autre langue que celle du marché
JUNK_TITLE_FACTOR = 0.1           # titre technique (« product_1652424798 ») ou d'un seul mot
EXPENSIVE_RATIO = 2.5             # au-delà de 2,5 × le prix habituel du rayon, sans ses accessoires : recule (racine du rapport)
# Mots qui trahissent la langue d'un titre (minuscules, accents gardés) ; uk et us : anglais.
LANG_MARKERS = {
    "de": re.compile(r"\b(und|mit|für|fur|der|die|das|schwarz|weiß|weiss|grau|matte|fussmatte|fußmatte|größe|stück|zubehör|herren|damen)\b|[ßäöü]"),
    "fr": re.compile(r"\b(et|avec|pour|noir|blanc|gris|taille|homme|femme|lot de|coffret)\b|[éèêàç]"),
    "en": re.compile(r"\b(and|with|for|black|white|grey|gray|size|mens|womens|pack of)\b"),
    "it": re.compile(r"\b(con|per|nero|bianco|grigio|taglia|uomo|donna|confezione)\b"),
    "es": re.compile(r"\b(con|para|negro|blanco|talla|hombre|mujer|paquete)\b|ñ"),
}
MARKET_LANG_OF = {"fr": "fr", "uk": "en", "us": "en", "de": "de", "it": "it", "es": "es"}


def foreign_title(title: str | None, market: str) -> bool:
    """Titre dans une autre langue que celle du marché : marqueurs d'une autre langue et aucun de la sienne."""
    t = (title or "").lower()
    own = MARKET_LANG_OF.get(market, "en")
    return not LANG_MARKERS[own].search(t) and any(rx.search(t) for lang, rx in LANG_MARKERS.items() if lang != own)


def junk_title(title: str | None) -> bool:
    t = (title or "").strip()
    return bool(re.fullmatch(r"(product|item|sku|article)[_ -]?\d+", t, re.IGNORECASE)) or len(t.split()) < 2
ACCESSORY_FACTOR = 0.3            # coque, câble, chargeur… derrière les appareils (sauf recherche d'un accessoire)
FOREIGN_SHOP_FACTOR = 0.5         # produit vendu seulement par une boutique d'un autre pays (titre dans sa langue)
# Mots d'accessoire (même liste que la fonction SQL search_is_accessory, sans manettes : produit principal du gaming).
_ACCESSORY = re.compile(r"\b(coques?|housses?|etuis?|sacoches?|sacs?|backpacks?|rucksacks?|sac a dos|spares?|spare parts?|"
    r"ersatzteile?|ricambi|repuestos?|nettoyants?|cleaners?|magnets?|aimants?|pochettes?|protections?|protege|films?|"
    r"verre trempe|chargeurs?|cables?|cordons?|adaptateurs?|filtres?|supports?|socles?|station d accueil|hubs?|docks?|"
    r"skins?|stickers?|autocollants?|antivols?|brosses?|boitiers?|cases?|covers?|sleeves?|bags?|protectors?|"
    r"tempered glass|chargers?|adapters?|adaptors?|locks?|filters?|stands?|mounts?|holders?|straps?|grips?|decals?|"
    r"enclosures?|replacement|keycaps?|hulle|tasche|schutzfolie|panzerglas|ladegerat|ladekabel|kabel|halterung|"
    r"gehause|custodia|pellicola|caricatore|cavo|adattatore|supporto|funda|carcasa|protector|cargador|adaptador|soporte|"
    r"brackets?|piles?|batteries?|knopfzelle|akku|batterie)\b")
_ACCESSORY_CAT = re.compile(r"\b(accessoires?|accessories|accessory|zubehor|accessori|accesorios)\b")


def is_accessory(title: str | None, category: str | None) -> bool:
    """Accessoire d'après les 6 premiers mots du titre ou le dernier niveau de la catégorie de la boutique."""
    head = " ".join(brand_key(title).split()[:6])
    cat = brand_key(re.sub(r"^.*[/>|]", "", category or ""))
    return bool(_ACCESSORY.search(head) or _ACCESSORY.search(cat) or _ACCESSORY_CAT.search(cat))


def adjust_display(scores: dict, products: dict, keys: dict) -> dict:
    """Ordre d'affichage : boutique dont la plupart des titres (≥ 50 %, 20 produits au moins) sont dans une autre langue
    que celle du marché (Matten Welt, titres allemands sur le marché français, 25/11), titre technique, prix bien
    au-dessus du prix habituel du rayon (médiane de ses produits, accessoires exclus : un iPhone était jugé trop cher à
    côté des coques, 22/12) : reculent."""
    foreign = defaultdict(lambda: [0, 0])
    prices = defaultdict(list)
    for (m, k), kv in keys.items():
        row = products[m][k]["row"]
        f = foreign[(m, kv[4])]
        f[0] += foreign_title(row.get("title"), m)
        f[1] += 1
        if row.get("min_price") and not is_accessory(row.get("title"), row.get("category")):
            prices[(m, kv[0])].append(row["min_price"])
    median = {key: sorted(v)[len(v) // 2] for key, v in prices.items()}
    out = {}
    for (m, k), v in scores.items():
        row, kv = products[m][k]["row"], keys[(m, k)]
        f = foreign[(m, kv[4])]
        if f[1] >= 20 and f[0] >= 0.5 * f[1]:
            v *= FOREIGN_TITLE_FACTOR
        if junk_title(row.get("title")):
            v *= JUNK_TITLE_FACTOR
        ref = median.get((m, kv[0]))
        if ref and row.get("min_price") and row["min_price"] > EXPENSIVE_RATIO * ref:
            v *= (EXPENSIVE_RATIO * ref / row["min_price"]) ** 0.5
        out[(m, k)] = v
    return out


def diversify(scores: dict, keys: dict) -> dict:
    """Score d'affichage avec variété : keys[(m, k)] = (rayon, marque, modèle, sous-rayon, boutique). Dans chaque rayon,
    le score du i-ème produit d'une même marque (classés par score) est divisé par 1 + BRAND_STEP × i, d'un même modèle
    par 1 + FAMILY_STEP × i (2e couleur : moitié), d'un même sous-rayon et d'une même boutique de la même façon."""
    out = dict(scores)
    for idx, step in ((1, BRAND_STEP), (2, FAMILY_STEP), (3, SOUS_STEP), (4, SHOP_STEP)):
        groups = defaultdict(list)
        for mk, kv in keys.items():
            if kv[idx]:
                groups[(mk[0], kv[0], kv[idx])].append(mk)
        for g in groups.values():
            g.sort(key=lambda mk: -scores[mk])
            for i, mk in enumerate(g):
                out[mk] /= 1 + step * i
    return out
# Demande par rayon : recherches et clics observés sur le site (high-tech surtout, 24/11) et prix moyen du rayon.
# Poids de départ des rayons et des marchés (03/12, demande du propriétaire : « donner sa chance à chaque produit, quel que
# soit le pays ») : égaux. Ce qui départage les produits, c'est ce qu'ils rapportent (prix × commission, product_value)
# et une demande mesurée bornée (scripts/demand.py). Avant : électronique 1,0, maison et jouets 0,5, mode 0,25, marchés
# étrangers 0,7 ; avec la demande mesurée (88 % des visites venant de ChatGPT, surtout pour du high-tech français), TV
# ×3,0 contre maison 0,2 et mode 0,1 en France, et les vues étrangères héritaient des goûts français.
RAYON_DEMAND = {**dict.fromkeys(("smartphones", "ordinateurs", "tv-video", "audio", "ecrans", "photo", "gaming",
                                 "objets-connectes", "petit-electromenager", "gros-electromenager", "peripheriques",
                                 "composants-pc", "reseau-stockage", "impression", "beaute-sante", "maison", "sport",
                                 "jouets", "bricolage-jardin", "animaux", "mode", "bureau-papeterie", "logiciels"), 1.0),
                "autres": 0.5}             # « autres » : produits encore sans rayon
MARKET_WEIGHT = {"fr": 1.0, "uk": 1.0, "us": 1.0, "de": 1.0, "it": 1.0, "es": 1.0}
STALE_FEED_FACTOR = 0.5           # flux non mis à jour depuis plus de tp.STALE_FEED_DAYS jours : choisi et classé après
EXISTING_BONUS = 1.15             # produit déjà dans l'index : gardé à valeur presque égale (pas de va-et-vient)
# Produit vendu seulement reconditionné (25/11 : 4 500 téléphones et ordinateurs du flux Darty reconditionné
# invisibles, dont le Galaxy S24) : fiche à part, mention dans le titre (cartes, recherche, Google).
REFURB_LABEL = {"fr": "reconditionné", "uk": "refurbished", "us": "refurbished", "de": "generalüberholt",
                "it": "ricondizionato", "es": "reacondicionado"}
_REFURB_WORD = re.compile(r"reconditionn|refurbish|generalüberholt|ricondizionat|reacondicionad|\boccasion\b|seconde vie", re.IGNORECASE)
# Pays de livraison (table merchant_ships, scripts/ship_zones.py, 22/11). Une boutique en euros est aussi affichée
# sur les autres marchés en euros qu'elle livre (A) ; une boutique d'une autre devise qui livre un pays n'entre pas
# dans ses comparaisons (prix en dollars ou en livres, douane possible) mais dans la page « bons plans livrés
# depuis l'étranger » de ce marché (B, foreign_deals, fichier R2 foreign/{marché}.json.gz lu par le Worker).
MARKET_COUNTRY = {"fr": "FR", "de": "DE", "it": "IT", "es": "ES", "uk": "GB", "us": "US"}
MARKET_CURRENCY = {"fr": "EUR", "de": "EUR", "it": "EUR", "es": "EUR", "uk": "GBP", "us": "USD"}
EUR_MARKETS = ("fr", "de", "it", "es")
FOREIGN_MAX = 200                 # bons plans de l'étranger par marché
FOREIGN_PER_SHOP = 8
FOREIGN_MIN_PCT = 20              # remise (prix barré) ou baisse relevée minimale

s3 = boto3.client(
    "s3", endpoint_url=f"https://{R2_ACCOUNT_ID}.r2.cloudflarestorage.com",
    aws_access_key_id=R2_ACCESS_KEY_ID, aws_secret_access_key=R2_SECRET_ACCESS_KEY,
    region_name="auto", config=Config(retries={"max_attempts": 5}),
)


# ── Fonctions pures (testées dans tests/test_catalog_sync.py) ────────────────

def ships_to(countries, market: str) -> bool:
    return bool(countries) and (MARKET_COUNTRY.get(market) in countries or "*" in countries)


def reach_markets(market: str, currency: str, awin_mid: int, ships: dict, home: set) -> list[str]:
    """Marchés où sont affichées les offres d'un flux : le sien, puis les autres marchés en euros que la boutique
    livre (même devise : comparables aux boutiques du pays), sauf ceux où elle a déjà un flux dans la langue."""
    out = [market]
    if currency == "EUR" and market in EUR_MARKETS:
        c = ships.get(awin_mid)
        out += [m for m in EUR_MARKETS if m != market and ships_to(c, m) and (awin_mid, m) not in home]
    return out


def convert(amount: float, src: str, dst: str, rates: dict) -> float:
    """Conversion au cours BCE (rates : devise → unités pour 1 euro)."""
    return round(amount / rates[src] * rates[dst], 2)


def foreign_deals(products: dict, slugs: dict, ships: dict, rates: dict, today: str) -> dict[str, dict]:
    """Bons plans livrés depuis l'étranger, par marché : produits d'une boutique d'une autre devise qui livre ce
    pays, avec une remise (prix barré) ou une baisse relevée d'au moins FOREIGN_MIN_PCT %. Prix converti au cours
    BCE du jour ; seulement les produits présents dans l'index (fiche d'origine consultable)."""
    cands = []
    for src, prods in products.items():
        for key, prod in prods.items():
            r, slug = prod["row"], slugs.get((src, key))
            best = next((o for o in prod["doc"]["o"] if o["c"] == "new"), None)
            if not (slug and best and r.get("image_url") and (r.get("min_price") or 0) >= 10):
                continue
            disc = round(100 * (1 - r["min_price"] / r["old_price"])) if r.get("deal_ok") and r.get("old_price") else 0
            drop = r.get("drop_pct") or 0
            pct, old = (disc, r["old_price"]) if disc >= drop else (drop, r.get("prev_price"))
            if FOREIGN_MIN_PCT <= pct <= 80 and old:
                cands.append((pct, src, key, slug, r, best["a"], old, prod["doc"]["o"]))
    cands.sort(key=lambda c: (-c[0], c[1], c[2]))
    out = {}
    for target, cur in MARKET_CURRENCY.items():
        items, per_shop = [], defaultdict(int)
        for pct, src, key, slug, r, mid, old, offers in cands:
            src_cur = MARKET_CURRENCY.get(src)
            if not src_cur or src_cur == cur or not ships_to(ships.get(mid), target) or per_shop[r["best_merchant"]] >= FOREIGN_PER_SHOP:
                continue
            per_shop[r["best_merchant"]] += 1
            items.append({"s": src, "k": key, "u": slug, "t": r["title"], "b": r.get("brand"), "i": r["image_url"],
                          "m": r["best_merchant"], "p": r["min_price"], "op": old, "c": src_cur, "pct": pct,
                          "x": convert(r["min_price"], src_cur, cur, rates), "xo": convert(old, src_cur, cur, rates),
                          # boutiques de la fiche qui livrent ce pays (fiche traduite du Worker : les autres sont masquées)
                          "ok": sorted({o["a"] for o in offers if o["c"] == "new" and ships_to(ships.get(o["a"]), target)})})
            if len(items) == FOREIGN_MAX:
                break
        if items:
            out[target] = {"date": today, "currency": cur, "rates": rates, "items": items}
    return out


# Fiche d'un bon plan de l'étranger traduite dans la langue de chaque vue du marché (Worker, foreignProduct)
VIEW_LANGS = {"fr": ("fr", "en"), "uk": ("en",), "us": ("en",), "de": ("de",), "it": ("it",), "es": ("es",)}
SOURCE_LANG = {"fr": "fr", "uk": "en", "us": "en", "de": "de", "it": "it", "es": "es"}
LANG_NAME = {"fr": "French", "en": "English", "de": "German", "it": "Italian", "es": "Spanish"}
GEMINI_API = "https://generativelanguage.googleapis.com/v1beta/models/{}:generateContent"
GEMINI_MODELS = ("gemini-3.5-flash-lite", "gemini-3.1-flash-lite", "gemini-flash-lite-latest")  # 3.5 d'abord (quota, 23/11) ; alias en dernier secours


def gemini_translate(lang: str, pairs: list[tuple[str, str]]) -> dict[int, tuple[str, str]]:
    """Titres et descriptions de produits traduits par Gemini Flash Lite (offre gratuite) → {i: (titre, description)}."""
    key = os.environ.get("GOOGLE_AI_API_KEY")
    if not key:
        raise RuntimeError("GOOGLE_AI_API_KEY absent")
    lines = "\n".join(json.dumps({"i": i, "t": t, "d": d}, ensure_ascii=False) for i, (t, d) in enumerate(pairs))
    prompt = (f"Translate these product listings (English, German, French, Italian or Spanish) into {LANG_NAME[lang]}. "
              f"Always translate every descriptive word (product type, features, colours, 'with', 'battery'...); keep only "
              f"brand names, model names and numbers, sizes and units unchanged. Return one object per input with the same "
              f"i, t = translated title, d = translated description (empty string if the input has none).\n{lines}")
    body = {"contents": [{"parts": [{"text": prompt}]}], "generationConfig": {
        "responseMimeType": "application/json", "temperature": 0,
        "responseSchema": {"type": "ARRAY", "items": {"type": "OBJECT", "required": ["i", "t", "d"], "properties": {
            "i": {"type": "INTEGER"}, "t": {"type": "STRING"}, "d": {"type": "STRING"}}}}}}
    last = None
    for attempt in range(6):
        model = GEMINI_MODELS[min(attempt // 2, len(GEMINI_MODELS) - 1)]
        req = urllib.request.Request(GEMINI_API.format(model), data=json.dumps(body).encode(), method="POST",
                                     headers={"x-goog-api-key": key, "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=120) as r:
                out = json.loads(json.loads(r.read())["candidates"][0]["content"]["parts"][0]["text"])
            return {o["i"]: (o["t"].strip(), o["d"].strip()) for o in out if isinstance(o.get("i"), int) and o.get("t")}
        except Exception as e:  # noqa: BLE001 — quota, surcharge, réponse tronquée : on réessaie puis on abandonne
            last = str(e)[:100]
            time.sleep(10 * (attempt + 1))
    raise RuntimeError(f"Gemini indisponible ({last})")


def translate_foreign(fd: dict, products: dict, prev: dict, ask=gemini_translate, budget_s: float = 480, pause_s: float = 4.5) -> int:
    """Ajoute aux bons plans de l'étranger leur titre (tt) et leur description (dd) dans la langue de chaque vue du
    marché. Traductions de la veille reprises si le titre d'origine n'a pas changé ; durée limitée (le reste garde le
    texte d'origine, traduit la nuit suivante). Retourne le nombre de traductions demandées."""
    start, pending = time.time(), defaultdict(list)       # (langue, marché d'origine, produit) → objets à compléter
    for m, data in fd.items():
        old = {(i["s"], i["k"]): i for i in (prev.get(m) or {}).get("items", [])}
        for it in data["items"]:
            o = old.get((it["s"], it["k"]))
            for lang in VIEW_LANGS.get(m, ()):
                if lang == SOURCE_LANG.get(it["s"]):
                    continue
                if o and o.get("t") == it["t"] and lang in (o.get("tt") or {}):
                    it.setdefault("tt", {})[lang] = o["tt"][lang]
                    if lang in (o.get("dd") or {}):
                        it.setdefault("dd", {})[lang] = o["dd"][lang]
                else:
                    pending[(lang, it["s"], it["k"])].append(it)
    asked, by_lang = 0, defaultdict(list)
    for (lang, src, key), its in pending.items():
        by_lang[lang].append((src, key, its))
    for lang, rows in by_lang.items():
        for b in range(0, len(rows), 20):
            if time.time() - start > budget_s:
                return asked
            batch = rows[b:b + 20]
            pairs = [(its[0]["t"], ((products.get(src, {}).get(key, {}).get("doc") or {}).get("d") or "")[:800]) for src, key, its in batch]
            try:
                res = ask(lang, pairs)
            except Exception as e:  # noqa: BLE001
                print(f"  ⚠ traduction ({lang}) interrompue : {str(e)[:120]}")
                return asked
            asked += len(batch)
            for i, (_, _, its) in enumerate(batch):
                if i in res:
                    for it in its:
                        it.setdefault("tt", {})[lang] = res[i][0]
                        if res[i][1]:
                            it.setdefault("dd", {})[lang] = res[i][1]
            time.sleep(pause_s)                                   # 15 requêtes par minute au plus (offre gratuite)
    return asked


def shard_of(key: str) -> str:
    return hashlib.sha1(key.encode()).hexdigest()[:SHARD_HEX]


def num(d) -> float | None:
    return None if d is None else float(d)


def update_state(state: dict, incoming: dict, today: str) -> tuple[dict, set]:
    """Applique le flux du jour à l'état précédent du flux.

    state    : aw_id → {"k", "p", "o", "s", "c", "h": [[date, prix], …], "x": date de retrait ou None}
    incoming : aw_id → offre (track_prices.row_to_offer)
    Retourne (nouvel état, clés produit touchées).
    """
    touched, new = set(), {}
    for aw_id, o in incoming.items():
        p, op = num(o["price"]), num(o["old_price"])
        cur = state.get(aw_id)
        hist = list(cur["h"]) if cur else []
        if not hist or hist[-1][1] != p:
            hist.append([today, p])
        sh = num(o.get("shipping"))           # frais de port (10/12) : un changement réécrit aussi la fiche
        entry = {"k": o["ean"], "p": p, "o": op, "s": o["in_stock"], "c": o["condition"], "sh": sh, "h": hist[-HISTORY_MAX:], "x": None}
        if cur is None or (cur["p"], cur["o"], cur["s"], cur["c"], cur["k"], cur.get("x"), cur.get("sh")) != (p, op, o["in_stock"], o["condition"], o["ean"], None, sh):
            touched.add(o["ean"])
            if cur and cur["k"] != o["ean"]:
                touched.add(cur["k"])
        new[aw_id] = entry
    for aw_id, cur in state.items():
        if aw_id not in incoming:
            if cur.get("x") is None:
                touched.add(cur["k"])
            new[aw_id] = {**cur, "s": False, "x": cur.get("x") or today}
    # Oubli des offres retirées depuis plus de 30 jours (l'état ne grossit pas sans fin).
    limit = (datetime.fromisoformat(today) - timedelta(days=30)).date().isoformat()
    new = {k: v for k, v in new.items() if not v["x"] or v["x"] >= limit}
    return new, touched


PRICE_CRASH_SHARE, PRICE_CRASH_MIN = 0.25, 100


def prices_crashed(prev: dict, incoming: dict) -> str | None:
    """Flux aux prix cassés : un quart au moins de ses offres (100 au minimum) ont changé de plus de ×3 depuis le dernier
    relevé. Retourne le motif, ou None. PCHUB.UK a donné 3,60 £ à 25 630 articles du 8 au 10/12 : un serveur à 200 000 £
    s'affichait à 3,60 £, et ce prix restait dans l'historique de la fiche."""
    pairs = [(num(o["price"]), prev[aw]["p"]) for aw, o in incoming.items()
             if o["price"] and aw in prev and prev[aw]["p"] and not prev[aw].get("x")]
    n = sum(1 for p, q in pairs if not q / 3 <= p <= q * 3)
    return f"prix cassés : {n} sur {len(pairs)} changés de plus de ×3" if n >= max(PRICE_CRASH_MIN, PRICE_CRASH_SHARE * len(pairs)) else None


VAT_RATES = {"fr": 1.2, "uk": 1.2, "de": 1.19, "it": 1.22, "es": 1.21}
VAT_SHIFT_SHARE = 0.4


def vat_shift(prev: dict, incoming: dict, market: str) -> str | None:
    """Flux dont les prix ont bougé d'un coup du montant exact de la TVA (40 % des offres au moins, 100 au minimum) : la
    boutique donne sans doute ses prix hors taxes, ou l'inverse. Signalé sans rien corriger, car ce peut être une opération
    « TVA offerte » : voir ce que la boutique fait payer au panier, puis track_prices.EX_VAT."""
    pairs = [(num(o["price"]), prev[aw]["p"]) for aw, o in incoming.items()
             if o["price"] and aw in prev and prev[aw]["p"] and not prev[aw].get("x")]
    for factor in (VAT_RATES[market], 1 / VAT_RATES[market]) if market in VAT_RATES else ():
        n = sum(1 for p, q in pairs if abs(p / q / factor - 1) < 0.003)
        if n >= max(PRICE_CRASH_MIN, VAT_SHIFT_SHARE * len(pairs)):
            return f"{n} prix sur {len(pairs)} ont changé de {(factor - 1) * 100:+.0f} % d'un coup, le montant exact de la TVA"
    return None


# Colonnes comparées à l'index existant : une ligne n'est renvoyée que si l'une d'elles a changé.
SIG_NUM = ("min_price", "max_price", "old_price", "refurbished_min_price", "prev_price")
SIG_COLS = ("title", "brand", "category", "image_url", "offers_count", "merchants_count", "best_merchant", "deal_ok",
            "price_changed_at", "drop_pct", "lowest_since") + SIG_NUM
# Rang d'intérêt (25/11) : comparé à part, une ligne dont seul le rang change passe après les vrais changements.
RANK_COL = "mix"


def row_sig(r: dict) -> int:
    """Empreinte d'une ligne d'index (prix arrondis au centime : 35.9, « 35.90 » et 35.90 sont égaux), sans le rang."""
    return hash(tuple(round(float(r[c]), 2) if c in SIG_NUM and r.get(c) is not None else r.get(c) for c in SIG_COLS))


# Variantes d'un même article dans une boutique (18/11 : teintes « Shade 1/2/4/5 », couleurs, tailles).
_COLOURS = set("""black white red blue green yellow orange pink purple violet grey gray brown beige navy gold silver
rose copper bronze cream ivory khaki olive teal turquoise burgundy maroon multicolor multicolour natural clear
transparent dark light noir blanc rouge bleu vert jaune gris marron brun dore argent cuivre bordeaux kaki creme
ivoire fonce clair schwarz weiss rot blau gruen grun gelb rosa lila violett grau braun silber kupfer dunkel hell
anthrazit anthracite""".split())
_SIZES = {"xxs", "xs", "s", "m", "l", "xl", "xxl", "xxxl", "2xl", "3xl", "4xl", "5xl"}
# Mot de variante : le nombre qui le suit (« Shade 4 », « Taille 38 ») est aussi ignoré.
_VARIANT_WORDS = {"shade", "teinte", "farbe", "colour", "color", "couleur", "size", "taille", "grosse", "groesse",
                  "gr", "nr", "no", "ton", "tone", "variante", "variant", "eu", "uk", "us"}


def variant_key(title: str) -> str:
    """Titre sans couleur, taille ni numéro de teinte : deux variantes d'un article ont la même clé, deux modèles
    (« iPhone 14 » / « iPhone 15 », « 1 TB » / « 2 TB ») restent distincts."""
    t = unicodedata.normalize("NFKD", (title or "").lower().replace("ß", "ss"))
    toks = re.sub(r"[^a-z0-9]+", " ", "".join(c for c in t if not unicodedata.combining(c))).split()
    out, skip_num = [], False
    for tok in toks:
        if tok in _VARIANT_WORDS:
            skip_num = True
            continue
        if (skip_num and tok.isdigit()) or tok in _COLOURS or tok in _SIZES:
            continue
        skip_num = False
        out.append(tok)
    return " ".join(out)


# Pages « modèle » (03/12) : toutes les versions (stockage, couleur) d'un téléphone, pour les questions posées aux IA et à
# Google (« prix iPhone 18 Pro », « Galaxy S26 le moins cher »), qui portent sur un modèle et non sur un code-barres.
MODEL_RAYONS = ("smartphones",)
# Familles regroupées en pages modèle : rayon → sous-rayon exigé (None : tout le rayon, accessoires écartés par model_of).
# 04/12 : tablettes ajoutées (iPad Air M4 : 44 versions) ; essayés et écartés : consoles (pas de capacité dans les titres),
# PC portables (13" et 15", M4 et M5 mélangés), casques, montres, aspirateurs (groupes de 2 à 5 couleurs, peu utiles).
MODEL_SCOPES = {"smartphones": None, "ordinateurs": "tablettes"}
MODEL_MIN = 2                      # versions (codes-barres) au moins pour une page
_CAPACITY = re.compile(r"\b(\d{1,4})\s?(go|gb|to|tb)\b", re.IGNORECASE)
_SCREEN = re.compile(r"\b\d{1,2}[.,]\d{1,2}\s*(?:\"|”|''|pouces|inch(?:es)?|zoll|pollici|pulgadas)?|\b\d{1,2}\s*(?:\"|”|pouces|inch)", re.IGNORECASE)
_PHONE_NOISE = {"smartphone", "telephone", "portable", "mobile", "debloque", "unlocked", "double", "dual", "sim", "nano", "esim",
                "e", "4g", "5g", "lte", "nfc", "oled", "amoled", "android", "handy", "cellulare", "movil", "libre", "telefono",
                "go", "gb", "ram", "to", "tb", "et", "and", "und", "y",
                "puce", "chip", "wifi", "wi", "fi", "cellular", "tablette", "tablet", "tdd", "fdd",
                # 04/12 : couleurs de constructeur restées dans les noms (« Z Fold 7 Noir Absolu », « S26 FE Vert d'eau »)
                "graphite", "absolu", "nuit", "lavande", "eau", "d", "titane", "titanium", "minuit", "midnight", "starlight",
                "lumiere", "stellaire", "tactile"}
# 04/12 : mot après lequel le titre ne décrit plus le modèle (« Xiaomi 18 Pro Conçu avec Leica », « S26 Ultra Entreprise
# Edition », « iPhone 17 16 cm iOS 26 USB Type C ») ; référence constructeur (« S938U1 », « MJT64QN ») : coupée aussi.
_MODEL_STOP = {"avec", "with", "mit", "con", "concu", "designed", "entreprise", "enterprise", "edition", "cm", "ios", "android", "usb", "rom",
               "sm", "intel", "snapdragon", "mediatek", "exynos", "copilot"}         # tablettes : « SM-X230 », processeur
_PART_NUMBER = re.compile(r"[A-Z]+\d+[A-Z]+\d*")
_PHONE_EXCLUDE = re.compile(r"\b(coque|etui|housse|protection|protege|verre|film|chargeur|cable|support|adaptateur|stylet|bracelet|"
                        r"ecouteurs?|case|cover|charger|protector|bundle|reconditionn\w*|refurbished|occasion|lot|pack|hulle|"
                        r"schutz|custodia|funda|memory card|carte memoire)\b", re.IGNORECASE)


def _fold_accents(s: str) -> str:
    t = unicodedata.normalize("NFKD", (s or "").lower())
    return "".join(c for c in t if not unicodedata.combining(c))


def model_of(title: str, brand: str | None) -> tuple[str, str, str, str] | None:
    """(clé, nom affiché, capacité, taille d'écran) d'un téléphone ou d'une tablette : titre coupé avant la capacité de
    stockage, sans taille d'écran, couleur ni mots techniques (5G, double SIM, « Puce »…) ; « + » et « XL » gardés
    (« Galaxy S26+ » ≠ « Galaxy S26 ») ; marque en tête une seule fois (« Apple iPad Air Puce Apple M4 » → « Apple iPad
    Air M4 »). None : accessoire, reconditionné, lot, ou pas de capacité."""
    if not title or _PHONE_EXCLUDE.search(_fold_accents(title)):
        return None
    caps = list(_CAPACITY.finditer(title))
    if not caps:
        return None
    head = re.sub(r"[()\[\]/]", " ", title[:caps[0].start()])        # « Phone (4a) Pro » : contenu gardé
    head = re.sub(r"\b\d{1,3}(?:[.,]\d{1,2})?\s*cm\b", " ", head, flags=re.IGNORECASE)        # « 16 cm », « 15,8 cm »
    head = re.sub(r"\b(\d{1,2}(?:[.,]\d{1,2})?)[- ]?(?:inch|inches|in\b|zoll|pollici|pulgadas)", r'\1"', head, flags=re.IGNORECASE)   # « 11-inch »
    head = re.sub(r"\s\+(\s|$)", " ", head)                                # « Wi-Fi + Cellular » : « + » isolé retiré
    head = _SCREEN.sub(" ", re.sub(r"(\w)\+", r"\1 +", head))
    raw = re.findall(r"[A-Za-z0-9À-ÿ]+|\+", head)
    for i, t in enumerate(raw):
        if i >= 2 and (_fold_accents(t) in _MODEL_STOP or (len(t) >= 5 and _PART_NUMBER.fullmatch(t))):
            raw = raw[:i]
            break
    toks = [t for t in raw if _fold_accents(t) not in _PHONE_NOISE and _fold_accents(t) not in _COLOURS]
    b = (brand or "").strip()
    if b and toks and _fold_accents(toks[0]) != _fold_accents(b.split()[0]):
        toks = b.split() + toks
    if toks:                                                       # marque répétée plus loin (« … Puce Apple M4 »)
        first = _fold_accents(toks[0])
        toks = toks[:1] + [t for t in toks[1:] if _fold_accents(t) != first]
    if len(toks) < 2:
        return None
    key = re.sub(r"([a-z]) (\d)", r"\1\2", " ".join("plus" if t == "+" else _fold_accents(t) for t in toks))   # « Fold 7 » = « Fold7 »
    name = " ".join(toks).replace(" +", "+")
    last = caps[-1]
    scr = _SCREEN.search(re.sub(r"\b(\d{1,2}(?:[.,]\d{1,2})?)[- ]?(?:inch|inches|zoll)", r'\1"', title, flags=re.IGNORECASE))
    screen = re.sub(r"\s*(\"|”|''|pouces|inch(es)?|zoll|pollici|pulgadas)$", "", scr.group(0).strip(), flags=re.IGNORECASE) + '"' if scr else ""
    return key, name, f"{last.group(1)} {last.group(2).upper().replace('GO', 'Go').replace('TO', 'To')}", screen


def guess_rayon(row: dict, prev_rayon: str | None, rules: dict, merchant_key: str | None) -> str:
    """Rayon d'un produit : celui de l'index s'il existe, sinon celui de sa catégorie décidé par Gemini
    (category_rayons, scripts/classify_categories.py), sinon les mots-clés de la catégorie, sinon le rayon par défaut
    de la boutique, sinon « autres » (classé ensuite par Gemini, scripts/classify_rayons.py). Pas de règles sur le
    titre : trop d'erreurs (« Coquelicot » → téléphones par « coque », « Video Game Vixen Costume » → TV).
    Catégorie jugée trop vague par Gemini (« autres ») : pas de mots-clés, le titre décidera (classify_rayons.py).
    Decathlon : catégories commerciales (rakuten.py), même traitement."""
    by_cat = rules["category"].get(row.get("category") or "")
    vague = by_cat or (row.get("category") or "").startswith(rakuten.DECATHLON_PREFIX)
    return prev_rayon or (by_cat if by_cat and by_cat != "autres" else None) or \
        (None if vague else rayon_for(row.get("category"), rules["cat"])) or \
        rules["merchant"].get(merchant_key or "", "autres")


def brand_key(s: str | None) -> str:
    """Marque ou recherche normalisée : minuscules, sans accents ni ponctuation (« De'Longhi » → « de longhi »)."""
    t = unicodedata.normalize("NFKD", (s or "").lower())
    return " ".join(re.sub(r"[^a-z0-9]+", " ", "".join(c for c in t if not unicodedata.combining(c))).split())


def product_value(row: dict, pct: float | None, rayon: str | None, eur: float = 1.0, market: str = "fr",
                  demand: dict | None = None, sous: str | None = None, mid: int | None = None, display: bool = False) -> float:
    """Intérêt d'un produit, pour choisir et classer le catalogue : commission par vente en euros (prix hors taxes ×
    taux de la boutique pour ce rayon), à la puissance 0,7 (un article cher se vend moins souvent), × demande du
    rayon, du sous-rayon et de la marque, × fiabilité du marchand, × audience du marché (demand : mesurés chaque nuit
    par scripts/demand.py ; sans mesure, poids de départ RAYON_DEMAND et MARKET_WEIGHT), ÷ 5 sans photo, × 1,3 en bon
    plan ou en baisse, + 15 % par boutique de plus qui le vend (jusqu'à 4 : c'est une vraie comparaison).
    display : variante pour l'ordre d'affichage (DISPLAY_PRICE_CAP, puissance 0,3, × nombre de boutiques, marque ×1,6 au plus)."""
    d = demand or {}
    price = min((row.get("min_price") or 0) * eur, DISPLAY_PRICE_CAP if display else VALUE_PRICE_CAP)
    r = rayon or "autres"
    w_rayon = d.get("rayon", {}).get(market, {}).get(r, RAYON_DEMAND.get(r, 0.5))
    # Poids du marché : mesuré, mais jamais sous le poids de départ (29/11 : la demande venant surtout de France, les
    # marchés étrangers perdaient des produits, donc des visites, donc du poids — effet qui s'entretenait)
    w = w_rayon * max(d.get("market", {}).get(market, 0.0), MARKET_WEIGHT.get(market, 0.7)) \
        * d.get("sous", {}).get(market, {}).get(f"{r}/{sous}", 1.0) \
        * d.get("brand", {}).get(market, {}).get(brand_key(row.get("brand")), 1.0) \
        * d.get("merchant", {}).get(str(mid), 1.0)
    if display:                       # marque : effet limité dans l'ordre (quelques recherches suffisaient à tout teinter)
        w = w / d.get("brand", {}).get(market, {}).get(brand_key(row.get("brand")), 1.0) \
            * min(1.6, d.get("brand", {}).get(market, {}).get(brand_key(row.get("brand")), 1.0))
    v = (price / VAT * (pct if pct is not None else DEFAULT_PCT) / 100) ** (0.3 if display else 0.7) * w
    if not row.get("image_url"):
        v /= 5
    if row.get("deal_ok") or row.get("drop_pct"):
        v *= 1.3
    return v * (1 + (1.0 if display else 0.15) * min(max((row.get("merchants_count") or 1) - 1, 0), 4))


def rank_mix(value: float, market: str, key: str) -> int:
    """Rang d'intérêt écrit dans la colonne mix (plus petit = plus intéressant) : 1 024 paliers de 12 % (20 par
    décade, un palier ne change que si l'intérêt bouge vraiment : peu de réécritures), puis tirage stable qui mélange
    les produits d'un même palier (boutiques variées)."""
    bucket = max(0, min(1023, round(20 * math.log10(max(value, 1e-12)) + 500)))
    return (1023 - bucket) * 262144 + int(hashlib.sha1(f"{market}:{key}".encode()).hexdigest()[:5], 16) % 262144


def select_catalog(products: dict, owner: dict, existing, budget: int = CATALOG_MAX,
                   comparable_max: int = COMPARABLE_MAX, shop_max: int = SHOP_MAX,
                   value: dict | None = None, floor: int = SHOP_FLOOR, rayon_of: dict | None = None,
                   pinned=()) -> tuple[set, int]:
    """Produits gardés dans le catalogue : (marché, clé), et le nombre de produits seuls gardés au-delà du plancher.

    products : marché → clé → produit (build_product) ; owner : (marché, clé) → boutique affichée (la moins
    chère) ; existing : produits déjà dans l'index (gardés à valeur égale : pas de va-et-vient).
    Aucune boutique ne dépasse shop_max produits, comparables compris (PCHUB : 29 000 comparables le 18/11).
    0. Un seul produit par titre et par marché : les variantes (couleurs, tailles) publiées avec des EAN
       distincts apparaissaient en dizaines de fiches identiques (Kuishi, 18/11 ; 34 000 lignes en double).
       La variante gardée est la plus comparée, puis la mieux classée.
    1. Comparables (≥ 2 boutiques), les plus comparés d'abord, jusqu'à comparable_max.
    2. Produits d'une seule boutique : les `floor` meilleurs de chaque boutique (variété ; SHOP_FLOORS), puis le plancher de chaque
       rayon (rayon_of, RAYON_FLOOR_*), puis le reste du budget aux plus rentables toutes boutiques confondues (value : product_value, × EXISTING_BONUS s'il est déjà dans
       l'index). Sans value (tests) : prix, ÷ 5 sans photo.
    pinned : (marché, clé) gardés d'office s'ils sont encore vendus (fiches vues, montrées par Google, lues par une IA :
       scripts/demand.py, 28/11) ; la chute de l'exploration de Google du 25/11 suivait des milliers de fiches retirées."""
    def worth(mk):
        r = products[mk[0]][mk[1]]["row"]
        v = value[mk] if value is not None and mk in value else (r.get("min_price") or 0) / (1 if r.get("image_url") else 5)
        return v * (EXISTING_BONUS if mk in existing else 1)

    def rank(mk):
        return (-worth(mk), hashlib.sha1(f"{mk[0]}:{mk[1]}".encode()).hexdigest())

    def order(mk):
        return (-(products[mk[0]][mk[1]]["row"].get("merchants_count") or 0), rank(mk))
    best: dict[tuple, tuple] = {}
    for m, prods in products.items():
        for k, p in prods.items():
            t = (m, " ".join(re.sub(r"[^a-z0-9]+", " ", (p["row"].get("title") or "").lower()).split()) or k)
            if t not in best or order((m, k)) < order(best[t]):
                best[t] = (m, k)
    comparables, groups = [], defaultdict(list)
    seen_variant, seen_photo = set(), set()
    for m, k in sorted(best.values(), key=order):
        row = products[m][k]["row"]
        if (row.get("merchants_count") or 0) >= 2:
            comparables.append((m, k))
            continue
        # Produits d'une seule boutique : une fiche par variante (couleur, taille, teinte) et par photo.
        shop = owner[(m, k)]
        vk, photo = (m, shop, variant_key(row.get("title")) or k), (m, shop, row.get("image_url") or k)
        if vk in seen_variant or photo in seen_photo:
            continue
        seen_variant.add(vk)
        seen_photo.add(photo)
        groups[(m, shop)].append((m, k))
    comparables.sort(key=order)
    kept, per_shop = set(), defaultdict(int)
    for mk in pinned:
        if mk[0] in products and mk[1] in products[mk[0]] and mk not in kept:
            kept.add(mk)
            per_shop[(mk[0], owner.get(mk))] += 1
    for m, k in comparables:
        if len(kept) >= comparable_max:
            break
        if (m, k) in kept:
            continue
        shop = (m, owner.get((m, k)))
        if per_shop[shop] < shop_max:
            kept.add((m, k))
            per_shop[shop] += 1
    rest = []
    for s, g in groups.items():
        g = [mk for mk in g if mk not in kept]
        g.sort(key=rank)
        n = min(SHOP_FLOORS.get(s[1], floor), len(g), max(0, shop_max - per_shop[s]), max(0, budget - len(kept)))
        kept.update(g[:n])
        per_shop[s] += n
        rest.extend((rank(mk), s, mk) for mk in g[n:])
    rest.sort(key=lambda t: t[0])
    # Plancher par rayon (rayon_of : (marché, clé) → rayon) : les meilleurs produits de chaque rayon d'abord.
    if rayon_of:
        cand, have = defaultdict(int), defaultdict(int)
        for mk in rayon_of:
            cand[(mk[0], rayon_of[mk])] += 1
        for mk in kept:
            have[(mk[0], rayon_of.get(mk))] += 1
        need = {key: min(c, max(RAYON_FLOOR_MIN, min(RAYON_FLOOR_MAX, int(RAYON_FLOOR_SHARE * c)))) for key, c in cand.items()}
        later = []
        for t in rest:
            _, s, mk = t
            key = (mk[0], rayon_of.get(mk))
            if have[key] < need.get(key, 0) and len(kept) < budget and per_shop[s] < shop_max:
                kept.add(mk)
                per_shop[s] += 1
                have[key] += 1
            else:
                later.append(t)
        rest = later
    extra = 0
    for _, s, mk in rest:
        if len(kept) >= budget:
            break
        if per_shop[s] < shop_max:
            kept.add(mk)
            per_shop[s] += 1
            extra += 1
    return kept, extra


# Données de la page embarquées dans la fiche R2 (28/11) : ligne d'index (« r »), 8 produits similaires (« s ») et même
# produit sur les autres marchés (« a »). Le Worker sert alors une fiche sans appeler Supabase (0,3-1,1 s par appel ; le
# rapport d'exploration de Google montrait 1 à 1,9 s de réponse et une exploration divisée par 50).
PAGE_FIELDS = ("title", "brand", "category", "image_url", "offers_count", "merchants_count", "min_price", "max_price", "old_price",
               "best_merchant", "prev_price", "price_changed_at", "drop_pct", "lowest_since")
CARD_FIELDS = ("title", "brand", "image_url", "offers_count", "merchants_count", "min_price", "max_price", "old_price", "best_merchant")
SIMILAR_N = 8
SIMILAR_CLOSE = 5                  # les plus proches d'abord (Neighbours) ; les autres suivent la ronde (ring), qui relie toutes les fiches


def page_row(r: dict, fields=PAGE_FIELDS) -> dict:
    """Champs de la ligne d'index pour la page, avec les colonnes calculées par la base (écart, remise)."""
    out = {f: r.get(f) for f in fields}
    lo, hi, old = r.get("min_price"), r.get("max_price"), r.get("old_price")
    out["price_gap"] = round(hi - lo, 2) if lo is not None and hi is not None else None
    out["discount_pct"] = round(100 * (1 - lo / old)) if old and lo and old > lo > 0 else None
    return out


def ring(items: list[tuple], mix: int, n: int, skip: set) -> list:
    """n éléments après `mix` dans la liste triée par rang (mix, clé), en revenant au début : même ordre que la fonction SQL
    product_page (rang supérieur d'abord, puis depuis le début)."""
    import bisect
    if not items:
        return []
    out, start = [], bisect.bisect_right(items, (mix, "\uffff"))
    for i in range(len(items)):
        k = items[(start + i) % len(items)][1]
        if k not in skip:
            out.append(k)
            if len(out) == n:
                break
    return out


class Neighbours:
    """Produits les plus proches d'un autre, dans une liste (22/12) : mots du titre en commun (un mot rare compte plus) et prix
    voisin. Avant, les 8 similaires étaient les voisins de rang : un objectif à 680 € pour un appareil photo instantané à 150 €,
    alors qu'une page ouverte par ChatGPT sur dix est un produit en rupture, où seules ces propositions servent."""
    COMMON = 150                   # mot présent dans plus de titres : ne sert pas à trouver des candidats

    def __init__(self, items: list[tuple[str, dict]]):
        self.words = {k: self.split(r.get("title")) for k, r in items}
        self.price = {k: r.get("min_price") or 0 for k, r in items}
        self.by_word = defaultdict(list)
        for k, ws in self.words.items():
            for w in ws:
                self.by_word[w].append(k)
        self.weight = {w: math.log(len(items) / len(ks)) ** 2 for w, ks in self.by_word.items()}
        self.norm = {k: math.sqrt(sum(self.weight[w] for w in ws)) for k, ws in self.words.items()}

    @staticmethod
    def split(title: str | None) -> set[str]:
        """Mots du titre, et les références sans leur taille : « OLED55C6 » et « OLED65C6 » ont « oled#c6 » en commun."""
        ws = set(brand_key(title).split())
        return ws | {re.sub(r"\d{2}(?=[a-z])", "#", w, count=1) for w in ws if len(w) >= 5}

    def closest(self, title: str | None, price: float | None, n: int, skip: set) -> list[str]:
        ws = self.split(title)
        rough = defaultdict(float)
        for w in ws:
            ks = self.by_word.get(w, ())
            if len(ks) <= self.COMMON:
                for k in ks:
                    rough[k] += self.weight[w]

        def score(k: str) -> float:
            common = sum(self.weight[w] for w in ws & self.words[k])
            gap = abs(math.log(price / self.price[k])) if price and self.price[k] else 1.0
            return common / (self.norm[k] or 1) * math.exp(-0.7 * gap)
        found = sorted(((score(k), k) for k in heapq.nlargest(40, rough, key=rough.get) if k not in skip), reverse=True)
        return [k for sc, k in found[:n] if sc > 0]


def set_aside(dropped: list, products: dict, rank_value: dict) -> dict[str, dict]:
    """Retire de products les produits écartés du catalogue et rend la « réserve » : ceux que plusieurs boutiques vendent. Leur
    fiche reste en ligne, refaite chaque nuit dans les fragments R2, sans ligne d'index : ni rayon, ni recherche, ni plan du site.
    22/12 : la moitié des pages lues par Google étaient des 404, et 8 de ces produits sur 10 étaient encore vendus (la base
    gratuite est limitée à 500 Mo, pas les fragments)."""
    reserve = defaultdict(dict)
    for m, k in dropped:
        prod = products[m].pop(k)
        if (prod["row"].get("merchants_count") or 0) >= 2:
            prod["row"][RANK_COL] = rank_mix(rank_value[(m, k)], m, k)
            reserve[m][k] = prod
    return reserve


def embed_page_data(products: dict, existing: dict, slug_of: dict, rayon_of: dict, run_start: str, reserve: dict | None = None) -> None:
    """Ajoute à chaque fiche (prod["doc"]) les données de sa page : r, s, a (voir PAGE_FIELDS). reserve : voir set_aside."""
    online = {m: {**prods, **(reserve or {}).get(m, {})} for m, prods in products.items()}
    eff = {}                                                   # (marché, clé) → (rayon, sous-rayon) de la base si connus
    for m, prods in online.items():
        for k in prods:
            e = existing.get((m, k)) or {}
            eff[(m, k)] = (e.get("rayon") or rayon_of.get((m, k)), e.get("sous"))
    markets_of = defaultdict(list)
    for m, prods in online.items():
        for k in prods:
            markets_of[k].append(m)
    for m, prods in products.items():
        by_rayon, by_sous = defaultdict(list), defaultdict(list)
        for k, p in prods.items():
            r = p["row"]
            if (r.get("merchants_count") or 0) >= 2 and r.get("image_url") and r.get("offers_count") and r.get(RANK_COL) is not None:
                ray, sous = eff[(m, k)]
                by_rayon[ray].append((r[RANK_COL], k))
                if sous:
                    by_sous[(ray, sous)].append((r[RANK_COL], k))
        for lst in (*by_rayon.values(), *by_sous.values()):
            lst.sort()
        near = {}                                              # (rayon, sous-rayon) → Neighbours, calculé à la demande
        for k, p in online[m].items():
            r = p["row"]
            ray, sous = eff[(m, k)]
            similar = []
            if ray and ray != "autres" and r.get(RANK_COL) is not None:
                if (ray, sous) not in near:
                    near[(ray, sous)] = Neighbours([(x, prods[x]["row"]) for _, x in (by_sous.get((ray, sous), []) if sous else by_rayon.get(ray, []))])
                similar = near[(ray, sous)].closest(r.get("title"), r.get("min_price"), SIMILAR_CLOSE, {k})
                if sous:
                    similar += ring(by_sous.get((ray, sous), []), r[RANK_COL], SIMILAR_N - len(similar), {k, *similar})
                if len(similar) < SIMILAR_N:
                    similar += ring(by_rayon.get(ray, []), r[RANK_COL], SIMILAR_N - len(similar), {k, *similar})
            p["doc"]["r"] = {**page_row(r), "slug": slug_of.get((m, k)) or slugify_title(r.get("title") or ""), "rayon": ray,
                             "sous_rayon": sous, "updated_at": run_start, "mix": r.get(RANK_COL)}
            p["doc"]["s"] = [{**page_row(prods[x]["row"], CARD_FIELDS), "ean": x, "slug": slug_of.get((m, x)) or slugify_title(prods[x]["row"].get("title") or ""),
                              "rayon": ray} for x in similar]
            p["doc"]["a"] = [{"market": m2, "ean": k, "slug": slug_of.get((m2, k)) or slugify_title(online[m2][k]["row"].get("title") or ""),
                              "merchants_count": online[m2][k]["row"].get("merchants_count") or 0}
                             for m2 in markets_of[k] if m2 != m] if re.fullmatch(r"\d{14}", k) else []


# ── Pages éditoriales (28/11) : guides d'achat, marques, prix les plus bas ─────────────────────────────────────────
# Calculées chaque nuit à partir des prix du relevé et écrites dans R2 (pages/…), servies par le Worker
# (worker/src/editorial.ts) sans appel à la base. Réponses chiffrées aux questions posées aux IA et à Google
# (« meilleure TV OLED à moins de 1 000 € », « prix Samsung »).
GUIDE_MIN = 12                     # produits avec photo dans le sous-rayon pour un guide
GUIDE_ITEMS = 10
BAND_MIN = 8                       # produits sous le seuil pour un guide « à moins de … »
BAND_LADDER = (10, 15, 20, 25, 30, 40, 50, 60, 75, 100, 150, 200, 250, 300, 400, 500, 600, 700, 800, 1000, 1200, 1500,
               2000, 2500, 3000, 4000, 5000)
BRAND_MIN, BRAND_MAX, BRAND_ITEMS = 6, 300, 24
LOWS_ITEMS = 60
# Idées cadeaux (03/12, jusqu'à Noël) : par budget, tous les rayons qui s'offrent, à tour de rôle (jamais un rayon qui
# occupe toute la page), les meilleurs produits de chaque rayon d'abord (mix). Rayon de départ décalé chaque jour.
GIFT_BANDS = (20, 30, 50, 100, 200)
GIFT_FLOOR = 0.4                   # « à moins de 50 » : à partir de 20 (pas de cadeau à 3 €)
GIFT_ITEMS = 24
GIFT_RAYONS = ("jouets", "beaute-sante", "mode", "maison", "sport", "audio", "gaming", "objets-connectes", "photo",
               "petit-electromenager", "animaux", "bricolage-jardin", "smartphones", "ordinateurs", "tv-video", "ecrans",
               "peripheriques", "bureau-papeterie")
ITEM_FIELDS = ("title", "brand", "image_url", "min_price", "max_price", "old_price", "merchants_count", "best_merchant",
               "drop_pct", "prev_price", "price_changed_at", "lowest_since")


def price_bands(prices: list[float]) -> list[int]:
    """Seuils « à moins de … » d'un sous-rayon : valeurs rondes proches des 35e et 70e centiles, chacune avec au moins
    BAND_MIN produits en dessous et sous le prix le plus haut."""
    ps = sorted(prices)
    out = []
    for q in (0.35, 0.7):
        target = ps[min(len(ps) - 1, int(q * len(ps)))]
        t = next((v for v in BAND_LADDER if v >= target), None)
        if t and t < ps[-1] and sum(1 for x in ps if x <= t) >= BAND_MIN and t not in out:
            out.append(t)
    return out


FACET_MAX = 40


def rayon_facets(rows: dict, place) -> dict:
    """Filtres « Marque » et « Boutique » des pages de rayon (22/12) : rayon → { sous-rayon ou "" : {"b": marques, "s": boutiques} },
    les FACET_MAX plus fournies avec leur nombre de produits. Calculés ici : aucune requête de plus à la base."""
    count = defaultdict(lambda: defaultdict(lambda: {"b": defaultdict(lambda: defaultdict(int)), "s": defaultdict(lambda: defaultdict(int))}))
    for k, r in rows.items():
        ray, sous = place(k)
        if not ray or ray == "autres":
            continue
        for part in {"", sous or ""}:
            for kind, label in (("b", r.get("brand")), ("s", r.get("best_merchant"))):
                label = (label or "").strip()
                if label and not re.match(r"(?i)(non communiqu|none$|n/?a$|sans marque|unbranded|generic|générique)", label):
                    count[ray][part][kind][label.lower()][label] += 1       # « DELL » et « Dell » comptés ensemble
    top = lambda by: [[max(w, key=lambda x: (w[x], x != x.upper(), x)), sum(w.values())]
                      for w in sorted(by.values(), key=lambda w: (-sum(w.values()), min(w)))[:FACET_MAX]]
    return {ray: {part: {kind: top(by) for kind, by in kinds.items()} for part, kinds in parts.items()} for ray, parts in count.items()}


# ── Baromètre des prix (22/12, worker/src/barometre.ts) ─────────────────────────────────────────────────────
BARO_MARKETS = ("fr",)             # trois grandes enseignes suivies depuis le 14/11 ; ailleurs, trop peu de boutiques pour parler des prix du pays
BARO_START, BARO_DAYS = "2026-11-16", 90         # courbe : pas avant le début du suivi, 90 jours au plus
BARO_MIN = 60                      # prix au moins pour publier le chiffre d'un rayon ou d'une famille de produits


def baro_reference(today: str) -> tuple[str, str]:
    """Jour auquel les prix sont comparés : fin du Black Friday jusqu'aux soldes, veille des soldes pendant, sinon il y a 30 jours."""
    if today < "2027-01-06":
        return "2026-11-30", "black-friday"
    if today <= "2027-02-02":
        return "2027-01-05", "soldes"
    return (datetime.fromisoformat(today) - timedelta(days=30)).date().isoformat(), "30-jours"


def price_on(history: list, day: str) -> float | None:
    """Prix d'une offre un jour donné, d'après ses changements [[date, prix], …] ; None avant le premier relevé."""
    price = None
    for d, p in history:
        if d > day:
            break
        price = p
    return price


def barometer(offers: list, today: str) -> dict | None:
    """Ce qui monte et ce qui baisse, à boutique et produit identiques. offers : (rayon, sous-rayon, boutique, modèle, historique)
    des offres neuves en vente ; un modèle compte une fois par boutique (une bague en 40 tailles faisait la baisse des objets
    connectés). Écartées : variations de plus de ×3,3 (erreurs de flux) et boutiques qui ont bougé plus de 60 % de leurs prix
    dans le même sens (devise, TVA, remise générale) : cela ne dit rien des produits."""
    ref, kind = baro_reference(today)
    day = lambda n: (datetime.fromisoformat(today) - timedelta(days=n)).date().isoformat()

    def since(start):
        rows, shops, seen = [], defaultdict(list), set()
        for ray, sous, shop, model, h in offers:
            base = price_on(h, start)
            if base and 0.3 <= (r := h[-1][1] / base) <= 3.3 and (shop, model) not in seen:
                seen.add((shop, model))
                rows.append((ray, sous, shop, h, r))
                shops[shop].append(r)
        moved = {s for s, rs in shops.items() if len(rs) >= 20
                 and max(sum(r > 1.001 for r in rs), sum(r < 0.999 for r in rs)) > 0.6 * len(rs)}
        return [x for x in rows if x[2] not in moved]

    def stat(rows):
        rs = [x[4] for x in rows]
        up, down = [r for r in rs if r > 1.005], [r for r in rs if r < 0.995]
        pct = lambda r: round(100 * (r - 1), 1)
        return {"n": len(rs), "up": round(100 * len(up) / len(rs)), "down": round(100 * len(down) / len(rs)),
                "up_med": pct(statistics.median(up)) if up else 0, "down_med": pct(statistics.median(down)) if down else 0,
                "avg": pct(math.exp(statistics.fmean(map(math.log, rs))))}

    def by(rows, key):
        groups = defaultdict(list)
        for x in rows:
            if x[0] and x[0] != "autres" and (k := key(x)):
                groups[k].append(x)
        out = {}
        for k, xs in groups.items():
            if len(xs) < BARO_MIN:
                continue
            shops = defaultdict(list)
            for x in xs:
                shops[x[2]].append(math.log(x[4]))
            # Publié si deux boutiques au moins (10 % des prix chacune) vont dans le même sens : sinon, on ne mesurerait que l'une d'elles
            means = [statistics.fmean(v) for v in shops.values() if len(v) >= 0.1 * len(xs)]
            st = stat(xs)
            if len(means) >= 2 and (abs(st["avg"]) < 1 or sum(m * st["avg"] > 0 for m in means) >= 2):
                out[k] = st
        return out

    rows, week = since(ref), since(day(7))
    if len(rows) < BARO_MIN or len(week) < BARO_MIN:
        return None
    sous = by(rows, lambda x: x[1] and not x[1].startswith("autres") and f"{x[0]}/{x[1]}")
    # Courbe (100 le premier jour) : tous les prix, la hausse et la baisse les plus nettes (variation × √nombre, 3 % au moins)
    first = max(BARO_START, day(BARO_DAYS))
    days = [(datetime.fromisoformat(first) + timedelta(days=i)).date().isoformat()
            for i in range((datetime.fromisoformat(today) - datetime.fromisoformat(first)).days + 1)]
    known = since(first)

    def curve(key):
        hs = [x[3] for x in known if key in ("", f"{x[0]}/{x[1]}")]
        total = [0.0] * len(days)
        for h in hs:
            base, i, price = price_on(h, first), 0, None
            for j, d in enumerate(days):
                while i < len(h) and h[i][0] <= d:
                    price, i = h[i][1], i + 1
                total[j] += math.log(min(max(price / base, 0.3), 3.3))
        return [round(100 * math.exp(t / len(hs)), 1) for t in total] if len(hs) >= BARO_MIN else None
    order = sorted(sous, key=lambda k: -abs(sous[k]["avg"]) * sous[k]["n"] ** 0.5)
    curves = lambda keys: next(([k, c] for k in keys if (c := curve(k))), None)
    lines = [x for x in (curves([""]), curves(k for k in order if sous[k]["avg"] >= 3), curves(k for k in order if sous[k]["avg"] <= -3)) if x]
    return {"date": today, "ref": ref, "kind": kind, "shops": len({x[2] for x in rows}), "all": stat(rows), "week": stat(week),
            "rayons": by(rows, lambda x: x[0]), "rayons_week": by(week, lambda x: x[0]), "sous": sous, "from": first, "lines": lines}


def shop_count(rows) -> int:
    """Boutiques les moins chères d'une liste de produits ; une enseigne et ses vendeurs tiers (« Fnac Marketplace ») comptent pour une."""
    return len({r["best_merchant"].removesuffix(" Marketplace") for r in rows if r.get("best_merchant")})


def editorial_pages(products: dict, existing: dict, slug_of: dict, rayon_of: dict, today: str) -> tuple[dict, dict]:
    """R2 (clé → contenu) des guides, marques et prix les plus bas ; et adresses à ajouter au plan du site, par marché.
    Marque aussi les fiches (doc r.guide, r.brand_slug) pour leurs liens vers ces pages."""
    since = (datetime.fromisoformat(today) - timedelta(days=7)).date().isoformat()
    files, urls = {}, defaultdict(list)
    for m, prods in products.items():
        def item(k):
            r = prods[k]["row"]
            return {**{f: r.get(f) for f in ITEM_FIELDS}, "ean": k, "slug": slug_of.get((m, k)) or slugify_title(r.get("title") or "")}
        ok = {k: p for k, p in prods.items() if p["row"].get("image_url") and p["row"].get("offers_count") and (p["row"].get("min_price") or 0) > 0}
        mix = lambda k: ok[k]["row"].get(RANK_COL) if ok[k]["row"].get(RANK_COL) is not None else 2 ** 28
        # Guides et marques : produits comparés d'abord (22/12). 59 % des liens des pages de marque françaises menaient à une
        # fiche à une seule boutique ; ChatGPT ouvre ces pages puis chacun de leurs liens. Accessoires après les vrais produits.
        extra = {k for k, p in ok.items() if is_accessory(p["row"].get("title"), p["row"].get("category"))}
        compared_first = lambda k: ((ok[k]["row"].get("merchants_count") or 0) < 2, k in extra, mix(k))
        n_compared = lambda keys: sum((ok[k]["row"].get("merchants_count") or 0) >= 2 for k in keys)
        groups, brands = defaultdict(list), defaultdict(list)
        for k, p in ok.items():
            e = existing.get((m, k)) or {}
            ray, sous = e.get("rayon") or rayon_of.get((m, k)), e.get("sous")
            if ray and ray != "autres" and sous:
                groups[(ray, sous)].append(k)
            if (b := brand_key(p["row"].get("brand"))) and len(b) >= 2:
                brands[b].append(k)

        def summary(keys, floor=0.1):
            rows = [ok[k]["row"] for k in keys]
            prices = sorted(r["min_price"] for r in rows)
            # « Le moins cher » (22/12) : ni accessoire, ni intrus à moins de 10 % du prix médian (5 % pour une marque). Avant : un
            # thermomètre à 3,99 € chez les réfrigérateurs, un amplificateur de voiture chez les téléviseurs, une coque chez Honor.
            tools = 2 * sum(k in extra for k in keys) > len(keys)                   # sous-rayon d'accessoires : tous gardés
            real = [k for k in keys if ok[k]["row"]["min_price"] >= floor * prices[len(prices) // 2] and (tools or k not in extra)]
            gaps = [k for k in keys if (ok[k]["row"].get("merchants_count") or 0) >= 2 and ok[k]["row"].get("max_price")]
            drops = [k for k in keys if ok[k]["row"].get("drop_pct") and (ok[k]["row"].get("price_changed_at") or "") >= since]
            return {"n": len(keys), "merchants": shop_count(rows),
                    "median": prices[len(prices) // 2], "min": item(min(real or keys, key=lambda k: (ok[k]["row"]["min_price"], mix(k)))),
                    "gap": item(max(gaps, key=lambda k: ok[k]["row"]["max_price"] - ok[k]["row"]["min_price"])) if gaps else None,
                    "drop": item(max(drops, key=lambda k: ok[k]["row"]["drop_pct"])) if drops else None,
                    "lowest": sum(1 for r in rows if r.get("lowest_since"))}

        index, by_rayon = defaultdict(dict), defaultdict(dict)
        for (ray, sous), keys in groups.items():
            if len(keys) < GUIDE_MIN:
                continue
            keys.sort(key=compared_first)
            bands = price_bands([ok[k]["row"]["min_price"] for k in keys])
            g = {**summary(keys), "items": [item(k) for k in keys[:GUIDE_ITEMS]], "bands": {}}
            for t in bands:
                under = [k for k in keys if ok[k]["row"]["min_price"] <= t]
                g["bands"][str(t)] = {**summary(under), "items": [item(k) for k in under[:GUIDE_ITEMS]]}
            by_rayon[ray][sous] = g
            index[ray][sous] = {"n": len(keys), "c": n_compared(keys), "median": g["median"], "bands": bands}
            for k in keys:
                prods[k]["doc"].setdefault("r", {})["guide"] = True
        for ray, sous_map in by_rayon.items():
            files[f"pages/guides/{m}/{ray}.json"] = {"date": today, "sous": sous_map}
        files[f"pages/guides/{m}/index.json"] = {"date": today, "rayons": index}

        # Les marques qui ont le plus de produits comparés (22/12). Avant, les plus fournies : 83 pages françaises sur 300 sans rien
        # à comparer (Omara.es, Fussmattenwelt…), et 327 marques d'au moins 6 produits comparés sans page (Kärcher, Belkin, Kobo…).
        top_brands = sorted(((b, ks) for b, ks in brands.items() if len(ks) >= BRAND_MIN), key=lambda x: (-n_compared(x[1]), -len(x[1])))[:BRAND_MAX]
        bindex, buckets = {}, defaultdict(dict)
        for b, keys in top_brands:
            names = defaultdict(int)
            for k in keys:
                names[ok[k]["row"]["brand"].strip()] += 1
            name = max(names, key=lambda x: (names[x], x != x.upper(), x))
            slug = tp.slugify(name)
            if not slug or slug in bindex:
                continue
            keys.sort(key=compared_first)
            rayons = defaultdict(int)
            for k in keys:
                e = existing.get((m, k)) or {}
                rayons[e.get("rayon") or rayon_of.get((m, k)) or "autres"] += 1
            bindex[slug] = {"name": name, "n": len(keys), "c": n_compared(keys)}
            buckets[hashlib.sha1(slug.encode()).hexdigest()[0]][slug] = {
                "name": name, **summary(keys, 0.05), "items": [item(k) for k in keys[:BRAND_ITEMS]],
                "rayons": sorted(((r, c) for r, c in rayons.items() if r != "autres"), key=lambda x: -x[1])[:6]}
            for k in keys:
                prods[k]["doc"].setdefault("r", {})["brand_slug"] = slug
        for h, data in buckets.items():
            files[f"pages/brands/{m}/{h}.json"] = {"date": today, "brands": data}
        files[f"pages/brands/{m}/index.json"] = {"date": today, "brands": bindex}

        for ray, f in rayon_facets({k: ok[k]["row"] for k in ok}, lambda k: ((e := existing.get((m, k)) or {}).get("rayon") or rayon_of.get((m, k)), e.get("sous"))).items():
            files[f"pages/facets/{m}/{ray}.json"] = f

        baro = None
        try:
            baro = barometer([((e := existing.get((m, k)) or {}).get("rayon") or rayon_of.get((m, k)), e.get("sous"), o["m"],
                               " ".join(variant_key(p["row"].get("title")).split()[:6]), o["h"])
                              for k, p in sorted(ok.items()) for o in p["doc"]["o"] if o["c"] == "new" and o.get("h") and "mp" not in o], today) if m in BARO_MARKETS else None
        except Exception as e:  # noqa: BLE001 — page en plus : elle ne doit jamais arrêter le relevé
            print(f"  ⚠ baromètre des prix non calculé ({m}) : {str(e)[:150]}")
        if baro:
            files[f"pages/barometer/{m}.json"] = baro
            print(f"Baromètre des prix ({m}) : {baro['all']}")

        lows = [k for k in ok if ok[k]["row"].get("lowest_since") and ok[k]["row"].get("drop_pct")]
        lows.sort(key=lambda k: (-(ok[k]["row"]["drop_pct"] or 0), mix(k)))
        files[f"pages/lows/{m}.json"] = {"date": today, "n": len(lows), "items": [item(k) for k in lows[:LOWS_ITEMS]]}

        models = defaultdict(list)
        for k, p in ok.items():
            e = existing.get((m, k)) or {}
            ray = e.get("rayon") or rayon_of.get((m, k))
            if ray in MODEL_SCOPES and MODEL_SCOPES[ray] in (None, e.get("sous")) and (mo := model_of(p["row"].get("title"), p["row"].get("brand"))):
                models[mo[0]].append((k, mo[1], mo[2], mo[3], ray))
        mindex, mbuckets = {}, defaultdict(dict)
        for key, members in models.items():
            if len({x[0] for x in members}) < MODEL_MIN:
                continue
            name = max({x[1] for x in members}, key=lambda nm: (sum(1 for x in members if x[1] == nm), -len(nm)))
            slug = tp.slugify(name)
            if not slug or slug in mindex:
                continue
            keys = sorted({x[0] for x in members}, key=lambda k: (ok[k]["row"]["min_price"], mix(k)))
            # « 256 GB » d'une boutique étrangère = « 256 Go » : une seule ligne dans le comparatif (22/12)
            cap = {x[0]: x[2][:-1] + ("o" if m == "fr" else "B") for x in members}
            screen = {x[0]: x[3] for x in members}
            sized = len({v for v in screen.values() if v}) > 1                 # iPad Air 11" et 13" : la taille distingue
            variants = [{**item(k), "capacity": f"{screen[k]} · {cap[k]}" if sized and screen[k] else cap[k]} for k in keys]
            ray = members[0][4]
            mindex[slug] = {"name": name, "n": len(keys), "min": ok[keys[0]]["row"]["min_price"], "rayon": ray}
            mbuckets[hashlib.sha1(slug.encode()).hexdigest()[0]][slug] = {
                "name": name, "brand": ok[keys[0]]["row"].get("brand"), "rayon": ray, "n": len(keys), "min": item(keys[0]), "variants": variants,
                "merchants": shop_count(ok[k]["row"] for k in keys)}
            for k in keys:
                prods[k]["doc"].setdefault("r", {}).update({"model_slug": slug, "model_name": name})
        for h, data in mbuckets.items():
            files[f"pages/models/{m}/{h}.json"] = {"date": today, "models": data}
        files[f"pages/models/{m}/index.json"] = {"date": today, "models": mindex}

        by_gift = defaultdict(list)
        for k in ok:
            e = existing.get((m, k)) or {}
            ray = e.get("rayon") or rayon_of.get((m, k))
            if ray in GIFT_RAYONS:
                by_gift[ray].append(k)
        for keys in by_gift.values():
            keys.sort(key=mix)
        shift = datetime.fromisoformat(today).toordinal()
        order = [r for r in GIFT_RAYONS if by_gift.get(r)]
        order = order[shift % len(order):] + order[:shift % len(order)] if order else []
        gifts = {}
        for t in GIFT_BANDS:
            pools = {r: [k for k in by_gift[r] if GIFT_FLOOR * t <= ok[k]["row"]["min_price"] <= t] for r in order}
            picked, i = [], 0
            while len(picked) < GIFT_ITEMS and any(len(v) > i for v in pools.values()):
                picked += [pools[r][i] for r in order if len(pools[r]) > i][:GIFT_ITEMS - len(picked)]
                i += 1
            if len(picked) >= 8:
                gifts[str(t)] = {"n": sum(len(v) for v in pools.values()), "rayons": sum(1 for v in pools.values() if v),
                                 "items": [{**item(k), "rayon": next(r for r in order if k in pools[r])} for k in picked]}
        files[f"pages/gifts/{m}.json"] = {"date": today, "bands": gifts}

        for view in [v for v in SITEMAP_VIEWS if v == m]:          # vues indexables : code du marché (« en » exclu)
            base = f"{SITE}/{view}"
            urls[view] += [f"{base}/guides", f"{base}/marques", f"{base}/prix-les-plus-bas"] + ([f"{base}/barometre-prix"] if baro else [])
            for ray, sm in index.items():
                for sous, gi in sm.items():
                    urls[view].append(f"{base}/guide/{ray}/{sous}")
                    urls[view] += [f"{base}/guide/{ray}/{sous}/moins-de-{t}" for t in gi["bands"]]
            urls[view] += [f"{base}/marque/{slug}" for slug in bindex]
            if gifts:
                urls[view] += [f"{base}/idees-cadeaux"] + [f"{base}/idees-cadeaux/moins-de-{t}" for t in gifts]
            urls[view] += [f"{base}/modele/{slug}" for slug in mindex]
            urls[view] += duel_urls(base, m, mindex)
    return files, urls


def order_new_rows(new: list[dict], value: dict) -> list[dict]:
    """Ordre d'entrée des nouveaux produits dans l'index (NEW_ROWS_MAX par nuit) : comparables d'abord (les plus
    comparés en tête), puis les produits d'une seule boutique à tour de rôle entre boutiques, les plus intéressants de
    chacune d'abord (value : product_value). 05/12 : sans ce tour de rôle, l'ordre suivait celui des marchés et le
    plafond, atteint chaque nuit, laissait SharperImage (États-Unis, 2 639 produits retenus) hors de l'index."""
    by_shop = defaultdict(list)
    for r in new:
        by_shop[(r["market"], r.get("best_merchant"))].append(r)
    turn = {}
    for g in by_shop.values():
        g.sort(key=lambda r: -value.get((r["market"], r["ean"]), 0.0))
        for i, r in enumerate(g):
            turn[id(r)] = i
    return sorted(new, key=lambda r: (0 if (r.get("merchants_count") or 0) >= 2 else 1, -(r.get("merchants_count") or 0),
                                      turn[id(r)], -value.get((r["market"], r["ean"]), 0.0)))


RETIRED_OFFER_KEYS = ("id", "m", "n", "a", "p", "op", "c", "f", "h")   # offres sans lien ni description


def retired_record(doc: dict, prev: dict, today: str) -> dict | None:
    """Fiche gardée d'un produit passé en rupture chez toutes les boutiques (05/12) : ce qu'affiche
    worker/src/unavailable.ts (nom, image, dernières offres et historique, liens modèle et marque ; produits similaires
    relus au prix du jour par le Worker). Avant, la page renvoyait 404 : 11 fiches où ChatGPT envoyait des visiteurs
    (Floor One F25 Ace, RTX 5080…, vidées après le Black Friday) avaient disparu en deux semaines. None sans offre, ou
    si seule une boutique écartée (track_prices.SKIP_ADVERTISERS : prix faux, produits pour adultes) le vendait."""
    offers = [{k: o[k] for k in RETIRED_OFFER_KEYS if k in o} for o in doc.get("o") or [] if o.get("a") not in tp.SKIP_ADVERTISERS]
    if not offers or not prev.get("slug"):
        return None
    r = doc.get("r") or {}
    return {"z": today, "t": doc.get("t"), "b": doc.get("b"), "i": doc.get("i"), "cat": doc.get("cat"),
            "slug": prev["slug"], "ry": prev.get("rayon"), "sr": prev.get("sous"), "o": offers[:8],
            "r": {k: r[k] for k in ("brand_slug", "model_slug", "model_name") if r.get(k)},
            "s": [s["ean"] for s in doc.get("s") or [] if s.get("ean")][:8]}


def merge_retired(old: dict, new: dict, live: set, today: str) -> dict:
    """Fragment des fiches en rupture : les anciennes restent RETIRED_DAYS jours, sauf produit de nouveau en stock
    quelque part (live) ; les nouvelles remplacent une fiche plus ancienne du même produit."""
    cut = (datetime.fromisoformat(today) - timedelta(days=RETIRED_DAYS)).date().isoformat()
    out = {k: v for k, v in (old or {}).items() if k not in live and (v.get("z") or "") >= cut}
    out.update(new)
    return out


def write_retired(unavailable: list[tuple[str, str]], existing: dict, live: dict, today: str) -> int:
    """Produits passés cette nuit en rupture partout (dans l'index, sans aucune offre active) : fiche reprise de leur
    fragment avant sa réécriture, dans {PREFIX}/retired/{marché}/{fragment}.json.gz (même découpage que les fiches).
    live : produits en stock par marché. Retourne le nombre de fiches gardées."""
    from concurrent.futures import ThreadPoolExecutor
    groups = defaultdict(list)
    for m, k in unavailable:
        groups[(m, shard_of(k))].append(k)

    def one(ms: tuple[str, str]) -> int:
        m, sid = ms
        docs = r2_get_json(f"{PREFIX}/shards/{m}/{sid}.json.gz") or {}
        new = {k: rec for k in groups[ms] if (rec := retired_record(docs.get(k) or {}, existing.get((m, k)) or {}, today))}
        if new:
            key = f"{PREFIX}/retired/{m}/{sid}.json.gz"
            r2_put_json(key, merge_retired(r2_get_json(key) or {}, new, live.get(m, set()), today))
        return len(new)
    with ThreadPoolExecutor(max_workers=16) as pool:
        return sum(pool.map(one, groups))


def duel_urls(base: str, m: str, models: dict) -> list[str]:
    """Pages « A ou B ? » (scripts/duels.py, écrites après le catalogue : celles de la veille) dont les deux modèles ont
    encore une page."""
    duels = (r2_get_json(f"pages/duels/{m}.json") or {}).get("duels", {})
    return [f"{base}/comparer/{s}" for s, d in duels.items() if d.get("a") in models and d.get("b") in models]


OUTLIER_RATIO = 3
GUARD_DAYS = 3                   # flux effondré : offres de la veille gardées au plus 3 jours, puis réduction acceptée
DROP_MIN_PCT, DROP_MAX_PCT = 5, 70    # baisse constatée affichée : au-delà de 70 %, erreur de flux probable


def price_trend(price: float, history: list) -> dict:
    """Évolution constatée du prix d'une offre, d'après nos relevés (et non le prix barré de la boutique).

    history : [[date, prix], …] (un point par changement). Retourne les champs de l'index :
    prev_price / price_changed_at / drop_pct (dernière baisse constatée) et lowest_since (date du début du
    suivi si le prix actuel est le plus bas jamais relevé, après au moins un changement)."""
    pts: list[tuple[str, float]] = []
    for d, p in history or []:
        if p is not None and (not pts or abs(float(p) - pts[-1][1]) >= 0.005):
            pts.append((d, float(p)))
    out = {"prev_price": None, "price_changed_at": None, "drop_pct": None, "lowest_since": None}
    if len(pts) < 2 or abs(pts[-1][1] - price) >= 0.005:
        return out
    prev = pts[-2][1]
    out["price_changed_at"] = pts[-1][0]
    if prev > price > 0:
        pct = round(100 * (1 - price / prev))
        if DROP_MIN_PCT <= pct <= DROP_MAX_PCT:
            out["prev_price"], out["drop_pct"] = prev, pct
    if price <= min(p for _, p in pts):
        out["lowest_since"] = pts[0][0]
    return out


def title_score(title: str | None, brand: str | None) -> int:
    """Qualité d'un titre d'offre : certaines boutiques omettent le type de produit en tête (Darty : « sans fil
    Dreame Roboticmower… » pour « Tondeuse robot sans fil… ») ; un titre commençant par une majuscule, de
    longueur raisonnable et citant la marque est préféré."""
    t = (title or "").strip()
    return (2 if t[:1].isupper() or t[:1].isdigit() else 0) + (1 if 15 <= len(t) <= 150 else 0) \
        + (1 if brand and brand.lower() in t.lower() else 0)


def tidy_title(title: str, brand: str | None = None) -> str:
    """Titre affiché, nettoyé (26/11, défauts relevés par les visiteurs testeurs) :
    - références en minuscules (« rh8p12bs », « iks 41ve01 ») → majuscules ;
    - ® et ™ retirés (« DualSense® », « PS5™ ») ; espaces doublés, espace avant une virgule, parenthèses vides ;
    - titre tout en majuscules (« DAMASCUS HAIRMIST ») → mots de 4 lettres ou plus en minuscules (sigles gardés) ;
    - marque répétée en tête (« Samsung Samsung Galaxy… ») ;
    - étiquettes internes de Rue du Commerce en fin de titre (« #DEFAULT », « #2POURCENT », 06/12) ;
    - fin coupée par la boutique (« … Wi-Fi 6 ( », « … (802.11 », 22/12) : parenthèse jamais refermée, ponctuation finale."""
    t = re.sub(r"[™®]", " ", title)
    t = re.sub(r"\s#(?:DEFAULT|\d+POURCENT)\s*$", "", t)
    t = re.sub(r"\(\s*\)", " ", t)
    t = re.sub(r"\s+", " ", t).strip()
    t = re.sub(r"\s+([,;])", r"\1", t)
    t = re.sub(r"\s+\.(?=\s|$)", ".", t)
    toks = t.split()
    if (0 < len(toks) <= 3 and all(re.fullmatch(r"[a-z0-9-]+", w) for w in toks)
            and any(re.search(r"\d", w) and re.search(r"[a-z]", w) for w in toks)):
        return " ".join(w if w in _COLOURS else w.upper() for w in toks)
    letters = [c for c in t if c.isalpha()]
    if len(letters) >= 8 and all(c.isupper() for c in letters):
        t = " ".join(w[0] + w[1:].lower() if len(w) >= 4 and w.isalpha() else
                     (w[0] + w[1:].lower() if "-" in w and w.replace("-", "").isalpha() else w) for w in t.split())
    if brand and len(brand) >= 2:
        t = re.sub(rf"^({re.escape(brand)})\s+\1\b", r"\1", t, flags=re.I)
    return re.sub(r"\s*[(\[][^)\]]{0,40}$", "", t).rstrip(" ,;:/&-") or t


# Boutiques qui abîment leurs titres (26/11) : GamingKit (uk) coupe à 70 caractères et met des points à la place des
# virgules (« Nintendo Joy-Con Blue. Red … Digital Ninten »), getgoods (de) coupe à 99. Détecté flux par flux, sans
# liste : une longueur que beaucoup de titres atteignent exactement, que presque aucun ne dépasse, nettement plus
# fréquente que les longueurs voisines = coupure (pas les gammes déclinées par couleur, de même longueur mais suivies
# de titres plus longs) ; beaucoup de « mot. Mot » hors abréviations (« 1 St. », « Gen. ») = virgules remplacées.
TRUNC_SHARE = 0.10          # part des titres à la longueur de coupure exacte
TRUNC_LONGER = 0.05         # part au plus des titres plus longs que la coupure
DOT_COMMA_SHARE = 0.10      # part des titres contenant « mot. Mot » en milieu de titre
_DOT_COMMA = re.compile(r"(?<=[A-Za-z0-9)\]])\. (?=[A-Za-z0-9(])")
_ABBREV = re.compile(r"(?:^|[\s(])(?:[A-Za-z]|Gen|No|Nr|Nos|ca|inkl|St|Dr|Mr|Mrs|Ms|Vol|Bd|Art|Ref|Réf|Mod|vs|Co|Inc|Ltd|Jr|Sr|approx)$", re.I)


def feed_title_fixer(names: list[str]):
    """Fonction de correction des titres d'un flux : (titre) → (titre corrigé, coupé ?)."""
    n = len(names)
    if n < 30:
        return lambda t: (t, False)
    lens = defaultdict(int)
    for t in names:
        lens[len(t)] += 1
    cut = None
    for size, c in lens.items():
        neigh = sum(lens.get(size - i, 0) for i in range(2, 7)) / 5
        if (40 <= size <= 160 and c >= max(8, TRUNC_SHARE * n) and c >= 3 * max(neigh, 1)
                and sum(v for k, v in lens.items() if k > size) <= TRUNC_LONGER * n):
            cut = size
    # Mots entiers connus de la boutique (tous les titres, sauf le dernier mot des titres à la longueur de coupure) :
    # un dernier mot connu (« Gold », « Profile ») est gardé, un mot inconnu (« Ninten », « LC-Displa ») est coupé.
    words = set()
    for t in names:
        toks = t.split()
        words.update(w.strip(",;:()|/").lower() for w in (toks[:-1] if cut is not None and len(t) == cut else toks))
    dots = sum(1 for t in names if any(not _ABBREV.search(t[:m.start()]) for m in _DOT_COMMA.finditer(t))) >= DOT_COMMA_SHARE * n

    def fix(t: str) -> tuple[str, bool]:
        truncated = cut is not None and len(t) == cut
        if cut is not None and len(t) == cut - 1:          # coupé juste après un mot : séparateur final seulement
            t = t.rstrip(" -–—,;:/|+&(")
        if dots:
            t = _DOT_COMMA.sub(lambda m: ". " if _ABBREV.search(t[:m.start()]) else ", ", t)
        if truncated and " " in t and t.rsplit(" ", 1)[1].strip(",;:()|/").lower() not in words:
            t = t.rsplit(" ", 1)[0].rstrip(" -–—,;:/|+&(.")
            if t.count("(") > t.count(")"):                 # parenthèse ouverte coupée : on la retire
                t = t[:t.rfind("(")].rstrip(" -–—,;:/|+&")
        return t.rstrip(" -–—,;:/|+&(") if truncated else t, truncated
    return fix


MP_RANGE = (0.6, 1.3)            # vendeur tiers : prix entre 60 % et 130 % du prix neuf de référence (occasion, import, prix gonflé)
THIRD_MIN_PRICE = 50
_NOT_ALONE = re.compile(r"pi[èe]ces? d[ée]tach|^\s*(vinyles?|musique audio|cd|dvd|blu-?ray)\b", re.IGNORECASE)


def worth_alone(price, title: str | None, category: str | None, image: str | None) -> bool:
    """Produit que seuls des vendeurs tiers proposent (22/12) : gardé à partir de 50 €, avec photo, ni pièce détachée, ni accessoire, ni
    disque. Mesuré en France sur 30 jours : ChatGPT ouvre 0,4 fiche sur 100 à une boutique, 5 à deux et 15 à trois ; 1,5 sous 50 €, 5 à
    13 au-dessus. Sans ce tri, le relevé ajoutait 4 451 CD et vinyles et 3 083 produits à moins de 50 €."""
    return (price or 0) >= THIRD_MIN_PRICE and bool(image) and not _NOT_ALONE.search(category or "") and not is_accessory(title, category)


def seller_key(name: str) -> str:
    """« Atlanpolis FR » (Fnac) et « Atlanpolis France » (Darty) : un seul vendeur, qui ne se confirme pas lui-même."""
    return re.sub(r"(france|fr|com|store|shop|srl|sarl|sas)$", "", re.sub(r"[^a-z0-9]", "", tp.fold(name)))


def trim_marketplace(offers: list[dict]) -> list[dict]:
    """Offres sans celles des vendeurs tiers (« mp », track_prices.MARKETPLACES) dont le prix est invraisemblable (MP_RANGE).
    Référence : l'offre neuve la moins chère d'une boutique ; à défaut (épuisé partout, ou jamais vendu par elles), le deuxième prix
    parmi les places de marché : il en faut deux d'accord, de deux vendeurs différents, pour un produit qui en vaut la peine
    (worth_alone). Un produit vendu seulement reconditionné par les boutiques reste tel quel.
    Vendeur déjà sur la fiche avec sa propre offre (Darty, 1foDiscount vendent aussi sur Fnac) : écarté, c'est la même boutique."""
    shops = [o for o in offers if "mp" not in o]
    own = {seller_key(o["n"]) for o in shops if o["c"] == "new"}
    third = sorted((o for o in offers if "mp" in o and seller_key(o["mp"]) not in own), key=lambda o: o["p"])
    if not third:
        return shops
    fresh = [o["p"] for o in shops if o["c"] == "new"]
    if not fresh and (shops or len(third) < 2):
        return shops
    ref = min(fresh) if fresh else third[1]["p"]
    kept = [o for o in third if MP_RANGE[0] * ref <= o["p"] <= MP_RANGE[1] * ref]
    if not fresh and len({seller_key(o["mp"]) for o in kept if worth_alone(o["p"], o["t"], o["cat"], o["i"])}) < 2:
        return shops
    return shops + kept


def build_product(key: str, offers: list[dict], today: str, market: str = "fr") -> dict | None:
    """Agrège les offres actives d'un produit : fiche (R2) et ligne d'index (Supabase).
    Sans offre neuve, les offres reconditionnées tiennent lieu d'offres (titre suivi de la mention « reconditionné »,
    ni prix barré ni bon plan : le prix barré d'un reconditionné est celui du neuf)."""
    active = [o for o in offers if o["s"] and not o["x"]]
    # Même boutique, même état, deux flux (gammes qui se recoupent) : une seule offre, la moins chère.
    # Historique et alertes hors port. À prix égal, privilégier la livraison
    # la moins chère renseignée, y compris entre deux flux du même marchand.
    def base_order(o):
        shipping = o.get("sh")
        return o["p"], shipping if shipping is not None and shipping >= 0 else float("inf"), o["m"]

    active = trim_marketplace(list({(o["m"], o["c"]): o for o in sorted(active, key=base_order, reverse=True)}.values()))
    new = sorted((o for o in active if o["c"] == "new"), key=base_order)
    refurb_only = not new
    if refurb_only:
        new = sorted((o for o in active if o["c"] == "refurbished"), key=base_order)
    if not new:
        return None
    # Offre aberrante (plus de OUTLIER_RATIO fois la moins chère) : en général un code EAN partagé par deux
    # produits différents ; elle fausserait l'écart affiché (« économisez 100 000 $ »).
    if len(new) > 1:
        cap = new[0]["p"] * OUTLIER_RATIO
        new = [o for o in new if o["p"] <= cap]
        active = [o for o in active if o["c"] != "new" or o["p"] <= cap]
    best = new[0]
    # Titre : le plus complet des offres neuves (à égalité, celui de la moins chère)
    # Offres d'une boutique d'un autre pays (A, « ext ») : leur titre n'est pris qu'à défaut (autre langue).
    # Titre coupé par la boutique (feed_title_fixer) : pris seulement à défaut d'un titre entier.
    # Vendeur tiers (« mp ») : titre, marque, catégorie et photo de l'enseigne d'abord ; sans elle, ceux de l'offre au meilleur titre.
    pick = max(new, key=lambda o: ("mp" not in o, not o.get("ext"), not o.get("tc"), title_score(o["t"], o["b"]), -o["p"]))
    face = next((o for o in new if "mp" not in o), pick)
    title = tidy_title(pick["t"] or best["t"] or "", pick["b"] or face["b"])
    if refurb_only and not _REFURB_WORD.search(title):
        title = f"{title} ({REFURB_LABEL.get(market, REFURB_LABEL['uk'])})"
    # Prix barré gardé seulement s'il est crédible : ni boutique « toujours en promo », ni flux ancien. Avant le 22/12, il
    # n'était écarté que des bons plans : AliExpress s'affichait à -53 % en moyenne, toute l'année.
    stale = (datetime.fromisoformat(today) - timedelta(days=STALE_DAYS)).date().isoformat()

    def crossed(o):
        return o["o"] if o["o"] and not o.get("perpetual") and (o["f"] is None or o["f"] >= stale) else None
    refurb = [o["p"] for o in active if o["c"] == "refurbished"]
    disc = bool(crossed(best) and best["o"] > best["p"] and not refurb_only)
    row = {
        "ean": key, "title": title, "brand": face["b"], "category": face["cat"], "image_url": face["i"],
        # « Darty » et « Darty Marketplace » : une seule boutique
        "offers_count": len(new), "merchants_count": len({o["m"].removesuffix(tp.MP) for o in new}),
        "min_price": best["p"], "max_price": max(o["p"] for o in new), "old_price": best["o"] if disc else None,
        "refurbished_min_price": min(refurb) if refurb else None, "best_merchant": best["n"],
        "deal_ok": disc,
        **price_trend(best["p"], best.get("h")),
    }
    doc = {
        "k": key, "t": title, "b": face["b"], "i": face["i"], "cat": face["cat"],
        "d": next((o["d"] for o in sorted(active, key=lambda o: (bool(o.get("ext")), o["p"])) if o.get("d")), None),
        "o": [{"id": f"{o['m']}-{o['c'][0]}", "m": o["m"], "n": o["n"], "a": o["a"], "p": o["p"], "op": crossed(o),
               "c": o["c"], "u": o["u"], "f": o["f"], "h": o["h"], **({"sh": o["sh"]} if o.get("sh") is not None else {}),
               **({"mp": o["mp"]} if "mp" in o else {})}         # vendeur tiers : son nom, vide s'il est inconnu
              for o in sorted(active, key=lambda o: o["p"])],
        # Vendu seulement par des boutiques d'un autre pays : titre dans leur langue (render.ts, robots de la fiche)
        **({"ext": True} if all(o.get("ext") for o in active) else {}),
    }
    return {"row": row, "doc": doc}


def spare_removals(dropped: list, existing, products: dict, limit: int) -> list:
    """Produits de l'index écartés par la sélection (part de chaque boutique réduite par l'arrivée de boutiques) :
    au plus `limit` retirés par relevé, autant que de nouveaux produits ajoutés, pour que l'index ne rétrécisse pas
    (22/11 : les pays de livraison ajoutaient 164 boutiques par marché, 38 915 fiches seraient sorties d'un coup).
    Les moins utiles sortent d'abord : ni comparées, ni bon plan ou baisse. Renvoie la liste des produits à retirer."""
    out = [mk for mk in dropped if mk not in existing]
    old = [mk for mk in dropped if mk in existing]

    def value(mk):
        r = products[mk[0]][mk[1]]["row"]
        return ((r.get("merchants_count") or 0) >= 2, bool(r.get("deal_ok") or r.get("drop_pct")),
                hashlib.sha1(f"{mk[0]}:{mk[1]}".encode()).hexdigest())
    return out + sorted(old, key=value)[:limit]


def offers_from_doc(doc: dict, merchant_key: str, condition: str) -> list[dict]:
    """Offres d'une boutique reprises d'une fiche R2 (flux en échec : on garde celles de la veille)."""
    # Mêmes filtres qu'à l'import (track_prices.row_to_offer) : les fiches anciennes peuvent contenir des prix
    # « bidon » et des titres encodés (offres de PCHUB reprises pendant la protection d'un flux effondré).
    return [{"m": o["m"], "n": o["n"], "a": o["a"], "p": o["p"], "o": o["op"], "s": True, "c": o["c"], "h": o["h"],
             **({"sh": o["sh"]} if o.get("sh") is not None else {}), **({"ext": True} if doc.get("ext") else {}),
             **({"mp": o["mp"]} if "mp" in o else {}),
             "x": None, "u": o["u"], "f": o["f"], "t": tp.unescape_text(doc["t"] or ""),
             "b": tp.unescape_text(doc["b"]) if doc.get("b") else doc.get("b"), "i": doc["i"], "cat": doc["cat"],
             "d": doc.get("d")}
            for o in doc["o"] if o["m"] == merchant_key and o["c"] == condition and o["p"] < float(tp.PRICE_MAX)
            and not tp.is_adult(doc["t"] or "", doc.get("cat"), doc.get("b"))]


FAILED_SHARE_MAX = 0.05          # au-delà, panne générale : le relevé est signalé en échec
FAILED_DAYS = (3, 14)            # dernière lecture il y a 3 à 14 jours : signalé aussi (ses prix vieillissent) ; plus ancien : flux non retenu
SECOND_TRY_WAIT = 30


def second_try(fn, feed):
    """Panne passagère d'un flux (16/12 : deux sur 324, relus sans problème ensuite) : un nouvel essai après une pause."""
    try:
        return fn(feed)
    except Exception as e:
        print(f"  (flux {feed.feed_id} : {type(e).__name__} {str(e)[:120]} ; nouvel essai)")
        time.sleep(SECOND_TRY_WAIT)
        return fn(feed)


def feeds_alert(failed: list, total: int, late: set) -> bool:
    """Relevé à signaler en échec : panne générale, grande boutique (track_prices.PERIMETER), ou boutique illisible depuis
    plusieurs jours (late, voir FAILED_DAYS). Une petite boutique manquée un soir garde simplement ses prix de la veille."""
    return len(failed) > FAILED_SHARE_MAX * total or any(not (f.synthetic_ok or f.marketplace) or f.feed_id in late for f in failed)


def late_feeds(failed: list) -> set:
    if not failed:
        return set()
    now = datetime.now(timezone.utc)
    to, since = ((now - timedelta(days=d)).date().isoformat() for d in FAILED_DAYS)
    return {r["feed_id"] for r in tp._sb("GET", f"feeds?select=feed_id&updated_at=gte.{since}&updated_at=lt.{to}"
                                                f"&feed_id=in.({','.join(str(f.feed_id) for f in failed)})")}


def carry_over(failed: list, offers_by_key: dict, existing: dict) -> int:
    """Flux en échec (réseau, Awin) : leurs offres de la veille sont reprises des fragments R2, pour qu'une
    panne passagère ne retire ni les produits de l'index ni leurs offres des fragments réécrits."""
    from concurrent.futures import ThreadPoolExecutor
    markets_of = defaultdict(list)
    for market, key in existing:
        markets_of[key].append(market)
    wanted = defaultdict(list)              # (market, shard) → [(key, feed)]
    for feed in failed:
        for v in (r2_get_json(f"{PREFIX}/state/{feed.feed_id}.json.gz") or {}).values():
            if not v.get("x"):
                for market in markets_of.get(v["k"], []):
                    wanted[(market, shard_of(v["k"]))].append((v["k"], feed))
    with ThreadPoolExecutor(max_workers=16) as pool:
        shards = dict(zip(wanted, pool.map(lambda ms: r2_get_json(f"{PREFIX}/shards/{ms[0]}/{ms[1]}.json.gz") or {},
                                           wanted)))
    n = 0
    for (market, sid), items in wanted.items():
        for key, feed in items:
            doc = shards[(market, sid)].get(key)
            have = {(o["m"], o["c"]) for o in offers_by_key.get((market, key), [])}
            if doc and (feed.merchant_key, feed.condition) not in have:
                offs = offers_from_doc(doc, feed.merchant_key, feed.condition)
                offers_by_key[(market, key)].extend(offs)
                n += len(offs)
    return n


def slugify_title(title: str) -> str:
    import unicodedata
    s = unicodedata.normalize("NFKD", title).encode("ascii", "ignore").decode().lower()
    return re.sub(r"[^a-z0-9]+", "-", s).strip("-")[:80]


def compile_rules(rules: list[dict]):
    """Motifs PostgreSQL (\\m \\M = début/fin de mot) → Python."""
    out = []
    for r in sorted(rules, key=lambda r: r["priority"]):
        pat = r["pattern"].replace(r"\m", r"\b").replace(r"\M", r"\b")
        out.append((re.compile(pat), r["rayon"]))
    return out


def rayon_for(text: str | None, rules) -> str | None:
    import unicodedata
    t = unicodedata.normalize("NFKD", text or "").encode("ascii", "ignore").decode().lower()
    for rx, rayon in rules:
        if rx.search(t):
            return rayon
    return None


# ── E/S R2 ──────────────────────────────────────────────────────────────────

def r2_get_json(key: str):
    try:
        obj = s3.get_object(Bucket=R2_BUCKET_NAME, Key=key)
    except s3.exceptions.NoSuchKey:
        return None
    raw = obj["Body"].read()
    try:
        raw = gzip.decompress(raw)
    except OSError:
        pass
    return json.loads(raw)


def r2_put_json(key: str, data, cache_seconds: int = 3600):
    body = gzip.compress(json.dumps(data, separators=(",", ":"), ensure_ascii=False).encode(), compresslevel=6)
    s3.put_object(Bucket=R2_BUCKET_NAME, Key=key, Body=body, ContentType="application/json",
                  ContentEncoding="gzip", CacheControl=f"public, max-age={cache_seconds}")


# ── Programme ───────────────────────────────────────────────────────────────

SITE = "https://mygoodpick.net"
SITEMAP_VIEWS = ("fr", "uk", "us", "de", "it", "es")     # vues indexables (src/lib/markets.ts, SITES ; « en » exclu)
SITEMAP_PREFIX = "sitemaps"


def _xml(s: str) -> str:
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def sitemap_subcategories(base: str, rows: list[dict]) -> list[str]:
    """Même seuil et règle de canonique que worker/src/rayon.ts."""
    totals = defaultdict(int)
    out = []
    for r in rows:
        if r.get("sous_rayon"):
            totals[r["rayon"]] += r["products"]
    for r in rows:
        sub, rayon = r.get("sous_rayon"), r["rayon"]
        if (not re.fullmatch(r"[a-z0-9-]{2,40}", sub or "") or rayon == "autres"
                or r["products"] < 24 or r["products"] >= .9 * totals[rayon]):
            continue
        out.append(f"{base}/rayon/{rayon}/{sub}")
    return out


def sitemap_body(urls: list[tuple[str, str | None]]) -> bytes:
    entries = []
    for url, changed in urls:
        stamp = f"<lastmod>{changed}</lastmod>" if changed else ""
        entries.append(f"<url><loc>{_xml(url)}</loc>{stamp}</url>")
    return ('<?xml version="1.0" encoding="UTF-8"?>'
            '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">' + "".join(entries) + "</urlset>").encode()


def write_sitemaps(extra: dict | None = None) -> dict[str, int]:
    """R2 : publier les fichiers par vue puis, en dernier, leur index. pages.xml (22/12) réunit guides, marques, modèles,
    comparaisons et rayons de toutes les vues ; il est aussi annoncé dans robots.txt (worker/src/api.ts). Perdues parmi 116 000
    fiches et sans date, ces pages avaient été lues 3 fois par Google en 24 jours, contre 32 000 lectures de fiches."""
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    counts, names, pages = {}, ["pages"], {f"{SITE}/": now[:10]}       # racine : page des six pays (worker/src/world.ts)
    if extra is None:                  # --sitemaps-only : pages éditoriales d'après les index écrits dans R2
        extra = defaultdict(list)
        for view in SITEMAP_VIEWS:
            base = f"{SITE}/{view}"
            gi = (r2_get_json(f"pages/guides/{view}/index.json") or {}).get("rayons", {})
            bi = (r2_get_json(f"pages/brands/{view}/index.json") or {}).get("brands", {})
            if gi or bi:
                extra[view] += [f"{base}/guides", f"{base}/marques", f"{base}/prix-les-plus-bas"]
            for ray, sm in gi.items():
                for sous, g in sm.items():
                    extra[view] += [f"{base}/guide/{ray}/{sous}"] + [f"{base}/guide/{ray}/{sous}/moins-de-{t}" for t in g.get("bands", [])]
            extra[view] += [f"{base}/marque/{b}" for b in bi]
            models = (r2_get_json(f"pages/models/{view}/index.json") or {}).get("models", {})
            extra[view] += [f"{base}/modele/{slug}" for slug in models] + duel_urls(base, view, models)
            gb = (r2_get_json(f"pages/gifts/{view}.json") or {}).get("bands", {})
            if gb:
                extra[view] += [f"{base}/idees-cadeaux"] + [f"{base}/idees-cadeaux/moins-de-{t}" for t in gb]
    for view in SITEMAP_VIEWS:
        base = f"{SITE}/{view}"
        # Une URL du sitemap doit être canonique, indexable et répondre sans redirection.
        urls = [(base, None), (f"{base}/bons-plans", None), (f"{base}/codes-promo", None),
                (f"{base}/bons-plans-etranger", None), (f"{base}/a-propos", None)]
        if view == "fr" and now < "2027-02-02T23":      # soldes d'hiver (worker/src/soldes.ts), ensuite redirigée
            urls.append((f"{base}/soldes", None))
        urls += [(u, None) for u in (extra or {}).get(view, [])]
        for r in tp._sb("POST", "rpc/rayon_counts", {"p_market": view}) or []:
            if (r.get("compared") or 0) > 0 and (r.get("products") or 0) >= 24 and r["slug"] != "autres":
                urls.append((f"{base}/rayon/{r['slug']}", None))
        subs = tp._sb("GET", f"sous_rayon_stats?select=rayon,sous_rayon,products&market=eq.{view}") or []
        urls.extend((url, None) for url in sitemap_subcategories(base, subs))
        urls = [(u, None if u.endswith("/a-propos") else now[:10]) for u, _ in urls]      # refaites chaque nuit avec les prix du jour
        pages.update((u, d) for u, d in urls if "/moins-de-" not in u)                     # tranches de prix : trop changeantes
        prods, last = [], ""
        while True:
            rows = tp._sb("GET", f"products_ean?select=ean,slug,updated_at,merchants_count,mix&market=eq.{view}&merchants_count=gte.2&offers_count=gt.0"
                                 f"&ean=gt.{last}&order=ean&limit=1000") or []
            prods += rows
            if len(rows) < 1000:
                break
            last = rows[-1]["ean"]
        # 22/12 : trois boutiques et plus d'abord, puis ordre des rayons (avant, ordre des codes-barres). ChatGPT ouvre en un
        # mois 15 fiches sur 100 à trois boutiques, 5 à deux ; un robot n'en lit que quelques centaines par jour.
        prods.sort(key=lambda r: (-min(r["merchants_count"], 3), r["mix"] is None, r["mix"] or 0))
        urls += [(f"{base}/prix/{(r['slug'] + '-') if r['slug'] else ''}{r['ean']}", (r["updated_at"] or "")[:10] or None) for r in prods]
        unique = list(dict(urls).items())
        for part, offset in enumerate(range(0, len(unique), 50_000), 1):
            name = view if part == 1 else f"{view}-{part}"
            chunk = unique[offset:offset + 50_000]
            body = sitemap_body(chunk)
            s3.put_object(Bucket=R2_BUCKET_NAME, Key=f"{SITEMAP_PREFIX}/{name}.xml", Body=body,
                          ContentType="application/xml; charset=utf-8", CacheControl="public, max-age=3600")
            names.append(name)
        counts[view] = len(unique)
    s3.put_object(Bucket=R2_BUCKET_NAME, Key=f"{SITEMAP_PREFIX}/pages.xml", Body=sitemap_body(list(pages.items())),
                  ContentType="application/xml; charset=utf-8", CacheControl="public, max-age=3600")
    index = ('<?xml version="1.0" encoding="UTF-8"?>\n<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'
             + "".join(f"<sitemap><loc>{SITE}/{SITEMAP_PREFIX}/{v}.xml</loc><lastmod>{now}</lastmod></sitemap>\n" for v in names)
             + "</sitemapindex>\n")
    s3.put_object(Bucket=R2_BUCKET_NAME, Key=f"{SITEMAP_PREFIX}/index.xml", Body=index.encode(),
                  ContentType="application/xml; charset=utf-8", CacheControl="public, max-age=3600")
    return counts


def bootstrap_history() -> dict[tuple[int, str], list]:
    """1re exécution : historique repris de la table price_points, (feed_id, aw_id) → [[date, prix]]."""
    offers, last = {}, 0
    while True:
        rows = tp._sb("GET", f"offers?select=id,feed_id,aw_product_id&id=gt.{last}&order=id&limit=1000")
        for r in rows:
            offers[r["id"]] = (r["feed_id"], r["aw_product_id"])
        if len(rows) < 1000:
            break
        last = rows[-1]["id"]
    hist, top = defaultdict(list), max(offers, default=0)
    for lo in range(0, top + 1, 400):                      # tranches d'identifiants d'offres
        offset = 0
        while True:
            rows = tp._sb("GET", f"price_points?select=offer_id,observed_on,price&offer_id=gte.{lo}&offer_id=lt.{lo + 400}"
                                 f"&order=offer_id,observed_on&limit=1000&offset={offset}")
            for r in rows:
                if r["offer_id"] in offers:
                    hist[offers[r["offer_id"]]].append([r["observed_on"], float(r["price"])])
            if len(rows) < 1000:
                break
            offset += 1000
    print(f"bootstrap : historique de {len(hist)} offres repris de price_points")
    return hist


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--bootstrap", action="store_true")
    ap.add_argument("--feed", type=int)
    ap.add_argument("--new-max", type=int, default=NEW_ROWS_MAX, help="nouveaux produits par relevé (rattrapage surveillé)")
    ap.add_argument("--reindex", action="store_true", help="renvoie tout l'index Supabase (sans réécrire les fragments)")
    ap.add_argument("--all-shards", action="store_true", help="réécrit tous les fragments R2 (index inchangé)")
    ap.add_argument("--full", action="store_true", help="réécrit tous les fragments et tout l'index (après un changement de règle)")
    ap.add_argument("--sitemaps-only", action="store_true", help="réécrit seulement le sitemap (R2), sans relevé")
    args = ap.parse_args()
    if args.sitemaps_only:
        print(f"Sitemap (R2) : {write_sitemaps()}")
        return
    today = datetime.now(timezone.utc).date().isoformat()
    run_start = datetime.now(timezone.utc).isoformat()
    history = bootstrap_history() if args.bootstrap else {}

    feeds = [f for f in tp.build_perimeter() if args.feed in (None, f.feed_id)]
    # Programme fermé, suspendu ou quitté : ses produits sortent tout de suite (un clic ne rapporterait rien).
    # Liste Awin illisible ce soir : aucun tri (mieux vaut garder un marchand que tout retirer).
    active = joined_programmes()
    if active:          # annonceurs Rakuten acceptés (track_prices.rakuten_feeds) : actifs, domaines de leur fiche Rakuten
        active.update(rakuten_programmes([f for f in feeds if rakuten.is_rakuten(f.awin_mid)], args.dry_run))
    link_fixes = defaultdict(int)
    if active:
        closed = sorted({f.merchant_name or f.merchant_key for f in feeds if f.awin_mid not in active})
        feeds = [f for f in feeds if f.awin_mid in active]
        if closed:
            print(f"Programmes inactifs ou quittés, ignorés : {', '.join(closed[:20])}")
    print(f"Relevé {today} — {len(feeds)} flux")
    offers_by_key: dict[tuple[str, str], list[dict]] = defaultdict(list)
    touched: set[tuple[str, str]] = set()
    feeds_rows, reasons, vat_alerts = [], [], []
    failed, guarded, pending_states = [], [], []     # états écrits en dernier : un arrêt en cours de route ne perd aucun changement

    from concurrent.futures import ThreadPoolExecutor

    # Partenaires : marché (devise + langue) puis un seul flux par boutique et par marché.
    def resolve(feed):
        try:
            return second_try(tp.resolve_partner, feed)
        except Exception as e:     # devise illisible : traité comme un flux en échec (offres de la veille gardées)
            print(f"  ✗ flux {feed.feed_id} (devise) : {str(e)[:200]}")
            failed.append(feed)
            reasons.append(f"{feed.merchant_name or feed.merchant_key} ({type(e).__name__} {str(e)[:80]})")
            return None
    partners = [f for f in feeds if f.synthetic_ok]
    with ThreadPoolExecutor(max_workers=8) as rp:
        resolved = [f for f in rp.map(resolve, partners) if f]
    chosen = tp.select_partner_feeds(resolved)
    feeds = [f for f in feeds if not f.synthetic_ok] + chosen
    print(f"Partenaires : {len(partners)} flux, {len(resolved)} dans un marché, {len(chosen)} retenus "
          f"(une langue par boutique et par marché)")
    ships = load_ships()
    home = {(f.awin_mid, f.market) for f in feeds}
    reach = {f.feed_id: [f.market] if f.marketplace else reach_markets(f.market, f.currency, f.awin_mid, ships, home) for f in feeds}
    ext = [(f.merchant_key, m) for f in feeds for m in reach[f.feed_id][1:]]
    print(f"Pays de livraison : {len(ships)} boutiques connues ; {len(ext)} affichages sur un autre marché en euros "
          f"({ {m: sum(1 for _, x in ext if x == m) for m in EUR_MARKETS} })")

    # Produits comparables : codes EAN présents dans au moins deux boutiques d'un même marché (colonne EAN
    # seule, ~20 s pour tous les flux). Les flux plafonnés les gardent en priorité (tp.select_offers).
    def eans_of(feed):
        try:
            return feed, tp.feed_eans(feed)
        except Exception as e:
            print(f"  (EAN du flux {feed.feed_id} indisponibles : {str(e)[:120]})")
            return feed, set()
    with ThreadPoolExecutor(max_workers=6) as ep:
        owners: dict[str, dict[str, set]] = defaultdict(lambda: defaultdict(set))
        for f, eans in ep.map(eans_of, [f for f in feeds if not f.marketplace]):
            for m in reach[f.feed_id]:
                for e in eans:
                    owners[m][e].add(f.merchant_key)
    prefer = {m: frozenset(e for e, who in d.items() if len(who) >= 2) for m, d in owners.items()}
    # Places de marché : codes-barres vendus par une boutique en France, ou relevés depuis moins de 30 jours chez une enseigne ou ses
    # vendeurs tiers (épuisés ou jamais vendus chez elle)…
    sought = frozenset(owners["fr"]) | {v["k"] for f in tp.PERIMETER + tp.MARKETPLACES
                                        for v in (r2_get_json(f"{PREFIX}/state/{f.feed_id}.json.gz") or {}).values()}
    del owners

    # … et produits demandés que deux enseignes au moins ne proposent que par leurs vendeurs tiers.
    demand = load_demand()
    brands = {b for b, w in demand.get("brand", {}).get("fr", {}).items() if w >= 1}

    def thirds_of(feed):
        try:
            return feed, {ean for ean, r in tp.marketplace_rows(feed) if brand_key(r["brand_name"]) in brands
                          and worth_alone(tp.parse_price(r["search_price"]), r["product_name"], r["merchant_category"], r["merchant_image_url"])}
        except Exception as e:  # noqa: BLE001 — les produits déjà trouvés restent (état R2), les nouveaux attendront demain
            print(f"  (vendeurs tiers du flux {feed.feed_id} illisibles : {str(e)[:120]})")
            return feed, set()
    thirds: dict[str, set] = defaultdict(set)
    with ThreadPoolExecutor(max_workers=4) as ep:
        for f, eans in ep.map(thirds_of, [f for f in feeds if f.marketplace]):
            for e in eans:
                thirds[e].add(f.awin_mid)
    found = {e for e, shops in thirds.items() if len(shops) >= 2} - sought
    print(f"Vendeurs tiers : {len(sought)} codes-barres suivis, {len(found)} produits demandés en plus")
    sought |= found
    del thirds, found
    print("Produits comparables (EAN chez ≥ 2 boutiques) :", {m: len(v) for m, v in prefer.items()})

    def fetch(feed):
        """Téléchargement (flux Awin + état R2), en parallèle : la durée de la tâche CI est facturée."""
        prev = r2_get_json(f"{PREFIX}/state/{feed.feed_id}.json.gz") or {}
        keep = frozenset(aw for aw, v in prev.items() if not v.get("x"))     # retenues au relevé précédent
        wanted = frozenset().union(*(prefer.get(m, frozenset()) for m in reach[feed.feed_id]))
        return feed, tp.download_feed(feed, wanted, keep, sought), prev

    pool = ThreadPoolExecutor(max_workers=4)
    futures = [(f, pool.submit(second_try, fetch, f)) for f in feeds]
    for orig, fut in futures:          # traités dans l'ordre du périmètre, au fil des téléchargements
        try:
            got = fut.result()
            if got is None:
                continue
            feed, incoming, prev = got
            if (crash := prices_crashed(prev, incoming)):     # comme un flux en échec : offres de la veille gardées, avec leur date
                raise ValueError(crash)
            if (shift := vat_shift(prev, incoming, feed.market)):
                vat_alerts.append(f"{feed.merchant_name or feed.merchant_key} ({feed.market.upper()}) : {shift}")
                print(f"  ⚠ TVA : {vat_alerts[-1]}")
            state_key = f"{PREFIX}/state/{feed.feed_id}.json.gz"
            if args.bootstrap and not prev:
                prev = {aw: {"k": o["ean"], "p": None, "o": None, "s": None, "c": None,
                             "h": history.get((feed.feed_id, aw), []), "x": None} for aw, o in incoming.items()}
            guard_key = f"{PREFIX}/state/{feed.feed_id}.guard.json.gz"
            shrunk = prev and len(incoming) < tp.REMOVAL_GUARD * sum(1 for v in prev.values() if not v.get("x"))
            since = (r2_get_json(guard_key) or {}).get("since") if shrunk else None
            if shrunk and (since is None or since >= (datetime.fromisoformat(today) - timedelta(days=GUARD_DAYS)).date().isoformat()):
                # Flux effondré d'un coup (Awin en cours d'import, flux tronqué) : on garde l'état et les offres de
                # la veille (reprises des fragments, comme un flux en échec) pendant GUARD_DAYS jours au plus.
                print(f"  ⚠ flux {feed.feed_id} anormalement petit ({len(incoming)}) : offres de la veille gardées"
                      f" (depuis le {since or today})")
                if since is None and not args.dry_run:
                    r2_put_json(guard_key, {"since": today}, cache_seconds=0)
                state, t = update_state({k: v for k, v in prev.items() if k in incoming}, incoming, today)
                state.update({k: v for k, v in prev.items() if k not in incoming})
                guarded.append(feed)
            else:
                if shrunk:
                    print(f"  flux {feed.feed_id} réduit depuis plus de {GUARD_DAYS} jours : réduction acceptée")
                if since is not None or shrunk:
                    if not args.dry_run:
                        s3.delete_object(Bucket=R2_BUCKET_NAME, Key=guard_key)
                state, t = update_state(prev, incoming, today)
            for m in reach[feed.feed_id]:
                touched |= {(m, k) for k in t}
            if t or not prev or args.bootstrap:
                pending_states.append((state_key, state))
            fix_title = feed_title_fixer([o["name"] for o in incoming.values()])
            for aw, o in incoming.items():
                st = state[aw]
                name, cut = fix_title(o["name"])
                url = deep_link(o["merchant_url"], active.get(feed.awin_mid, [])) if active else o["merchant_url"]
                if url != o["merchant_url"]:
                    link_fixes[feed.merchant_name or feed.merchant_key] += 1
                if url is None:
                    continue
                for m in reach[feed.feed_id]:     # marché du flux, puis marchés en euros livrés (offre « ext »)
                    offers_by_key[(m, o["ean"])].append({
                        "m": feed.merchant_key, "n": feed.merchant_name or feed.merchant_key, "a": feed.awin_mid,
                        "p": st["p"], "o": st["o"], "s": st["s"], "c": st["c"], "h": st["h"], "x": None,
                        "u": url, "f": feed.last_imported, "t": name, "b": o["brand"], **({"tc": True} if cut else {}),
                        "i": o["image_url"], "cat": o["merchant_category"], "d": o["description"],
                        **({"ext": True} if m != feed.market else {}), **({"mp": o["seller"]} if feed.marketplace else {}),
                        # Frais de port : seulement sur le marché du flux (ceux d'une boutique étrangère valent pour son pays)
                        **({"sh": st["sh"]} if st.get("sh") is not None and m == feed.market else {}),
                    })
            feeds_rows.append({"feed_id": feed.feed_id, "merchant_key": feed.merchant_key,
                               # Place de marché : comptée avec son enseigne (nombre de boutiques affiché)
                               "merchant_name": (feed.merchant_name or feed.merchant_key).removesuffix(" Marketplace"), "awin_mid": feed.awin_mid,
                               "market": feed.market, "currency": feed.currency, "last_imported": feed.last_imported,
                               "offers": len(incoming), "updated_at": run_start})
            more = f" + {','.join(reach[feed.feed_id][1:])}" if len(reach[feed.feed_id]) > 1 else ""
            print(f"  flux {feed.feed_id} ({feed.merchant_key}, {feed.market}{more}) : {len(incoming)} offres, {len(t)} produits touchés")
        except Exception as e:  # un flux en échec n'empêche pas les autres
            print(f"  ✗ flux {orig.feed_id} : {str(e)[:200]}")
            failed.append(orig)
            reasons.append(f"{orig.merchant_name or orig.merchant_key} ({type(e).__name__} {str(e)[:80]})")
    pool.shutdown()

    if link_fixes:
        print(f"Liens profonds corrigés ou écartés (domaines Awin) : {dict(sorted(link_fixes.items(), key=lambda x: -x[1])[:15])}")
    existing = fetch_existing_index()
    if failed or guarded:
        print(f"Flux en échec : {len(failed)}, anormalement petits : {len(guarded)} ; offres de la veille reprises : "
              f"{carry_over(failed + guarded, offers_by_key, existing)} ; {', '.join(reasons[:10])}")

    # Boutiques « toujours en promo » (> 80 % des offres avec prix barré) : pas de bon plan.
    share = defaultdict(lambda: [0, 0])
    for (market, _), offs in offers_by_key.items():
        for o in offs:
            share[(market, o["m"])][0] += 1
            share[(market, o["m"])][1] += 1 if o["o"] else 0
    perpetual = {k for k, (n, d) in share.items() if n >= 50 and d / n > PERPETUAL_SHARE}
    for (market, _), offs in offers_by_key.items():
        for o in offs:
            o["perpetual"] = (market, o["m"]) in perpetual

    # Produits, fragments, index.
    rules = tp_rules()
    products: dict[str, dict[str, dict]] = defaultdict(dict)
    for (market, key), offs in offers_by_key.items():
        prod = build_product(key, offs, today, market)
        if prod:
            products[market][key] = prod
    total = sum(len(v) for v in products.values())
    print(f"Produits actifs : {total} ({ {m: len(v) for m, v in products.items()} })")
    in_stock = {m: set(prods) for m, prods in products.items()}       # avant la sélection du catalogue (fiches en rupture)

    # Catalogue de taille fixe (CATALOG_MAX) : les produits écartés quittent l'index (liste « gone » plus bas).
    # Boutique affichée (la moins chère) : la première offre pouvait être une offre retirée d'une autre boutique
    # (PCHUB gardait 3 946 produits seuls pour un plafond de 2 029, le 18/11).
    owner = {(m, k): p["row"]["best_merchant"] for m, prods in products.items() for k, p in prods.items()}
    # Valeur de chaque produit (commission attendue × demande du rayon) : taux de la boutique la moins chère pour le
    # rayon du produit (merchant_rayon_rates, scripts/awin_commissions.py), prix converti en euros.
    rates_by_rayon, rates_default = load_rates()
    eur = {m: 1 / (fx.get(MARKET_CURRENCY[m]) or 1) for m in products} if (fx := ecb_rates()) else {m: 1.0 for m in products}
    value, rank_value, rayon_of, mid_of, div_keys = {}, {}, {}, {}, {}
    stale_cut = (datetime.fromisoformat(today) - timedelta(days=tp.STALE_FEED_DAYS)).date().isoformat()
    for m, prods in products.items():
        for k, p in prods.items():
            best = next((o for o in offers_by_key[(m, k)] if o["n"] == p["row"]["best_merchant"]), None)
            prev = existing.get((m, k))
            rayon = rayon_of[(m, k)] = guess_rayon(p["row"], prev["rayon"] if prev else None, rules, best["m"] if best else None)
            mid = mid_of[(m, k)] = best["a"] if best else None
            own_pct = rates_default.get((mid, "mp")) if best and "mp" in best else None
            args_v = (p["row"], own_pct or rates_by_rayon.get((mid, rayon), rates_default.get(mid)), rayon, eur[m], m,
                      demand, prev.get("sous") if prev else None, mid)
            stale = STALE_FEED_FACTOR if best and best.get("f") and best["f"] < stale_cut else 1.0
            value[(m, k)] = product_value(*args_v) * stale
            r = p["row"]
            rank_value[(m, k)] = product_value(*args_v, display=True) * stale \
                * (ACCESSORY_FACTOR if is_accessory(r.get("title"), r.get("category")) else 1.0) \
                * (FOREIGN_SHOP_FACTOR if best and best.get("ext") else 1.0)
            # modèle : 6 premiers mots sans couleur ni taille (« iPad Air 13 Puce M4 » en Minuit, Mauve, Lumière stellaire…)
            div_keys[(m, k)] = (rayon, brand_key(r.get("brand")), " ".join(variant_key(r.get("title")).split()[:6]), prev.get("sous") if prev else None,
                                r.get("best_merchant"))
    rank_value = diversify(adjust_display(rank_value, products, div_keys), div_keys)
    pinned = {(m, k) for m, keys in (demand.get("pinned") or {}).items() for k in keys}
    kept, extra = select_catalog(products, owner, existing, value=value, rayon_of=rayon_of, pinned=pinned)
    print(f"Fiches gardées d'office (vues, Google, IA, clics) : {len(pinned & kept)} sur {len(pinned)}")
    dropped = [(m, k) for m, prods in products.items() for k in prods if (m, k) not in kept]
    n_old = sum(1 for mk in dropped if mk in existing)
    dropped = spare_removals(dropped, existing, products, args.new_max)
    if n_old > args.new_max:
        print(f"Retraits de l'index plafonnés : {args.new_max} sur {n_old} (le reste aux prochains relevés)")
    reserve = set_aside(dropped, products, rank_value)
    by_rayon = defaultdict(int)
    for mk in kept:
        by_rayon[rayon_of[mk]] += 1
    mix_summary = catalog_mix(products, kept, owner, rayon_of, value)
    print(f"Catalogue : {len(kept)} produits gardés sur {total} ({SHOP_FLOOR} par boutique au moins, puis {extra} "
          f"choisis par valeur) ; {sum(1 for mk in dropped if mk in existing)} retirés de l'index, "
          f"fiches comparées gardées hors index : { {m: len(v) for m, v in reserve.items()} } ; "
          f"par rayon : {dict(sorted(by_rayon.items(), key=lambda x: -x[1]))}")

    # Index Supabase : produits nouveaux ou modifiés, et produits disparus (remis à zéro).
    rows = []
    for market, prods in products.items():
        for key, prod in prods.items():
            prev = existing.get((market, key))
            # Écrite seulement si elle diffère de l'index (et non « si le flux a changé ») : un relevé interrompu,
            # un flux en échec ou une nouvelle règle se rattrapent seuls, sans réécriture massive.
            prod["row"][RANK_COL] = rank_mix(rank_value[(market, key)], market, key)
            same = prev and prev["sig"] == row_sig(prod["row"])
            if same and abs((prev.get("mix") or 0) - prod["row"][RANK_COL]) <= RANK_SLACK and not (args.bootstrap or args.reindex or args.full):
                continue
            row = {**prod["row"], "market": market, "updated_at": run_start}
            row["slug"] = prev["slug"] if prev else slugify_title(row["title"])
            row["rayon"] = rayon_of[(market, key)]           # guess_rayon, calculé pour la sélection
            # Seul le rang d'intérêt change : la date de mise à jour (sitemap, IndexNow) reste celle du dernier vrai changement
            row["_rank_only"] = bool(same) and prev["rayon"] == row["rayon"] and not (args.bootstrap or args.reindex or args.full)
            rows.append(row)
    dirty_shards = defaultdict(set)
    for market, key in touched:
        dirty_shards[market].add(shard_of(key))
    # Fiche modifiée sans changement d'état du flux (offre aberrante écartée, titre décodé…) : son fragment aussi.
    for r in rows:
        dirty_shards[r["market"]].add(shard_of(r["ean"]))
    for m, k in dropped:               # fiche retirée de l'index : retirée aussi de son fragment, ou refaite (réserve)
        if (m, k) in existing:
            dirty_shards[m].add(shard_of(k))
    if args.bootstrap or args.full:
        for market, prods in products.items():
            dirty_shards[market] |= {shard_of(k) for k in prods}
    # Tous les fragments réécrits d'après le catalogue (sans toucher à l'index) : sur demande, et chaque dimanche.
    # 20/11 : un passage interrompu avait laissé 11 % des fiches UK dans l'index mais absentes de leur fragment
    # (404). Avec les nuits ordinaires : ~26 000 écritures R2 par jour, soit 80 % du million gratuit par mois (mesuré le 21/12).
    if args.all_shards or datetime.now(timezone.utc).weekday() == 6:
        every = {f"{i:03x}" for i in range(16 ** SHARD_HEX)}
        for market in products:
            dirty_shards[market] |= every
    if args.reindex:
        dirty_shards.clear()
    slugs = {mk: v["slug"] for mk, v in existing.items()}
    # En rupture chez toutes les boutiques (pas écarté par la sélection) : fiche gardée en ligne (lue avant réécriture)
    unavailable = [(m, k) for (m, k), prev in existing.items() if prev["offers_count"] > 0 and k not in in_stock.get(m, ())]
    if args.dry_run:
        print(f"[dry-run] produits passés en rupture partout : {len(unavailable)}")
        slugs.update({(r["market"], r["ean"]): r["slug"] for r in rows})
        fd = foreign_deals(products, slugs, ships, ecb_rates() or {"EUR": 1.0, "USD": 1.1, "GBP": 0.85}, today)
        print(f"[dry-run] bons plans de l'étranger : { {m: len(v['items']) for m, v in fd.items()} }")
        print(f"[dry-run] fragments à écrire : { {m: len(s) for m, s in dirty_shards.items()} }")
        print(f"[dry-run] lignes d'index à écrire : {len(rows)} (dont {sum(1 for r in rows if (r['market'], r['ean']) not in existing)} nouvelles)")
        rows_all = [p["row"] for m in products.values() for p in m.values()]
        print(f"[dry-run] prix ayant changé : {sum(1 for r in rows_all if r['price_changed_at'])} ; baisses constatées : "
              f"{sum(1 for r in rows_all if r['drop_pct'])} ; au plus bas relevé : {sum(1 for r in rows_all if r['lowest_since'])}")
        return
    try:
        print(f"Fiches en rupture gardées en ligne ({RETIRED_DAYS} jours) : {write_retired(unavailable, existing, in_stock, today)}"
              f" sur {len(unavailable)} produits passés en rupture")
    except Exception as e:  # noqa: BLE001 — sans elles, ces fiches renvoient 404 comme avant
        print(f"  ⚠ fiches en rupture non écrites : {str(e)[:150]}")
    slug_of = {mk: v["slug"] for mk, v in existing.items()}
    slug_of.update({(r["market"], r["ean"]): r["slug"] for r in rows})
    embed_page_data(products, existing, slug_of, rayon_of, run_start, reserve)
    editorial, extra_urls = editorial_pages(products, existing, slug_of, rayon_of, today)
    shard_members = defaultdict(lambda: defaultdict(dict))
    for market, prods in (*products.items(), *reserve.items()):
        for key, prod in prods.items():
            sid = shard_of(key)
            if sid in dirty_shards[market]:
                shard_members[market][sid][key] = prod["doc"]
    jobs =[(f"{PREFIX}/shards/{market}/{sid}.json.gz", shard_members[market].get(sid, {}))
            for market, sids in dirty_shards.items() for sid in sids]
    with ThreadPoolExecutor(max_workers=16) as pool:          # envois en parallèle (milliers de fragments)
        list(pool.map(lambda j: r2_put_json(*j), jobs))
    print(f"R2 : {len(jobs)} fragments écrits")
    with ThreadPoolExecutor(max_workers=16) as pool:
        list(pool.map(lambda kv: r2_put_json(*kv), editorial.items()))
    print(f"Pages éditoriales (R2) : {len(editorial)} fichiers ; adresses : { {v: len(u) for v, u in extra_urls.items()} }")

    gone = [(m, k) for (m, k), prev in existing.items() if prev["offers_count"] > 0 and k not in products.get(m, {})]
    new = [r for r in rows if (r["market"], r["ean"]) not in existing]
    changed = [r for r in rows if (r["market"], r["ean"]) in existing]
    if not args.bootstrap:
        new = order_new_rows(new, value)                                     # comparables d'abord, puis chaque boutique à tour de rôle
        # Marché français d'abord (22/12 : une boutique britannique peut changer 46 000 prix en une nuit), puis les baisses ;
        # changements du seul rang d'intérêt en dernier (rattrapés les nuits suivantes)
        changed.sort(key=lambda r: (r["_rank_only"], r["market"] != "fr", r.get("drop_pct") is None, -(r.get("merchants_count") or 0)))
        if len(new) > args.new_max or len(changed) > CHANGED_ROWS_MAX:
            print(f"Écritures plafonnées : {min(len(new), args.new_max)} nouveaux sur {len(new)}, "
                  f"{min(len(changed), CHANGED_ROWS_MAX)} modifiés sur {len(changed)} ; le reste aux prochains relevés")
        rows = changed[:CHANGED_ROWS_MAX] + new[:args.new_max]
    # Garde-fou : base gratuite plafonnée à 500 Mo. Au-delà de DB_GUARD_MB, plus de nouveaux produits
    # (les existants restent à jour) ; le rapport Telegram signale la taille.
    mb = int(tp._sb("POST", "rpc/db_usage", {})["bytes"]) / 1048576
    if mb > DB_GUARD_MB:
        before = len(rows)
        rows = [r for r in rows if (r["market"], r["ean"]) in existing]
        print(f"⚠ base à {mb:.0f} Mo (> {DB_GUARD_MB}) : {before - len(rows)} nouveaux produits non ajoutés")
    upsert_index(rows)
    zero_out(gone, run_start)
    with ThreadPoolExecutor(max_workers=16) as pool:
        list(pool.map(lambda s: r2_put_json(*s, cache_seconds=0), pending_states))
    print(f"R2 : {len(pending_states)} états de flux écrits")
    tp._sb("POST", "feeds?on_conflict=feed_id", feeds_rows, prefer="resolution=merge-duplicates,return=minimal")
    publish_mix(mix_summary, today, vat_alerts)
    tp._sb("POST", "rpc/refresh_brand_index", {})
    try:   # vocabulaire de la recherche (fautes de frappe corrigées sur les mots du catalogue, 06/12)
        tp._sb("POST", "rpc/refresh_search_words", {})
    except RuntimeError as e:
        print(f"  (vocabulaire de la recherche : {str(e)[:120]})")
    if os.environ.get("SKIP_STATS_REFRESH") != "1":      # relevé de nuit : une fois à la fin (jobs/nightly.yml)
        tp._sb("POST", "rpc/refresh_site_stats", {})    # compteurs des pages (rayons, comparés, bons plans)
    try:   # chiffres du tableau de bord /stats (lecture instantanée ; ~30 s de calcul, une fois par nuit)
        tp._sb("POST", "rpc/refresh_dashboard_cache", {})
    except RuntimeError as e:
        print(f"  (tableau de bord : {str(e)[:120]})")
    try:   # index de recherche : liste d'attente vidée en fin de relevé (recherche rapide ensuite)
        tp._sb("POST", "rpc/clean_search_index", {})
    except RuntimeError as e:
        print(f"  (nettoyage de l'index de recherche : {str(e)[:120]})")
    print(f"Supabase : {len(rows)} produits écrits, {len(gone)} remis à zéro")
    try:   # B : bons plans livrés depuis l'étranger (page du Worker), fiches présentes dans l'index seulement
        rates = ecb_rates()
        if rates:
            slugs.update({(r["market"], r["ean"]): r["slug"] for r in rows})
            fd = foreign_deals(products, slugs, ships, rates, today)
            prev = {m: r2_get_json(f"foreign/{m}.json.gz") or {} for m in MARKET_CURRENCY}
            print(f"Bons plans de l'étranger : {translate_foreign(fd, products, prev)} traductions demandées à Gemini")
            for m in MARKET_CURRENCY:
                r2_put_json(f"foreign/{m}.json.gz", fd.get(m, {"date": today, "items": []}), cache_seconds=0)
            print(f"Bons plans de l'étranger (R2) : { {m: len(v['items']) for m, v in fd.items()} }")
    except Exception as e:  # noqa: BLE001 — la sélection de la veille reste en place
        print(f"  ⚠ bons plans de l'étranger non écrits : {str(e)[:150]}")
    tp.notify_indexnow(run_start, extra_urls)
    try:   # sitemap servi par le Worker (après l'index : il reprend les fiches du jour)
        print(f"Sitemap (R2) : {write_sitemaps(extra_urls)}")
    except Exception as e:  # noqa: BLE001 — le sitemap de la veille reste en place
        print(f"  ⚠ sitemap non écrit : {str(e)[:150]}")
    sys.exit(1 if feeds_alert(failed, len(feeds), late_feeds(failed)) else 0)


def load_ships() -> dict[int, set]:
    """Pays de livraison par boutique (merchant_ships) ; table illisible : chaque boutique reste sur son marché."""
    try:
        return {r["awin_mid"]: set(r["countries"]) for r in tp._sb("GET", "merchant_ships?select=awin_mid,countries&limit=5000")}
    except RuntimeError as e:
        print(f"  (pays de livraison illisibles : {str(e)[:120]})")
        return {}


ecb_rates = tp.ecb_rates          # cours BCE (track_prices : sans boto3, aussi utilisé par scripts/forecast.py)


def rakuten_programmes(feeds: list, dry_run: bool) -> dict[int, list[str]]:
    """Programmes Rakuten du relevé → domaines autorisés ; taux de base enregistré avec les commissions Awin
    (merchant_commissions, groupe DEFAULT : valeur des produits, tableau de bord)."""
    out = {}
    for f in feeds:
        mid = f.awin_mid - rakuten.RK_BASE
        try:
            p = next((x for x in rakuten.partners() if x["mid"] == mid), None)
            out[f.awin_mid] = p["domains"] if p else []
            pct = rakuten.base_commission(mid)
        except Exception as e:  # noqa: BLE001
            print(f"  (Rakuten {f.merchant_name} : {str(e)[:120]})")
            out[f.awin_mid] = []
            continue
        if pct is not None and not dry_run:
            tp._sb("DELETE", f"merchant_commissions?awin_mid=eq.{f.awin_mid}")
            tp._sb("POST", "merchant_commissions", [{"awin_mid": f.awin_mid, "group_code": "DEFAULT", "group_name": "DEFAULT",
                                                     "kind": "percentage", "pct": pct, "amount": None, "currency": None}])
        print(f"  Rakuten {f.merchant_name} : commission de base {pct} %")
    return out


def joined_programmes() -> dict[int, list[str]]:
    """Programmes Awin rejoints et actifs (API Awin) → domaines autorisés pour les liens profonds ; vide si illisible."""
    if not (AWIN_API_TOKEN and AWIN_PUBLISHER_ID):
        return {}
    try:
        req = urllib.request.Request(f"https://api.awin.com/publishers/{AWIN_PUBLISHER_ID}/programmes?relationship=joined",
                                     headers={"Authorization": f"Bearer {AWIN_API_TOKEN}"})
        with urllib.request.urlopen(req, timeout=120) as r:
            rows = json.loads(r.read())
        return {int(p["id"]): [d["domain"].lower() for d in (p.get("validDomains") or []) if d.get("domain")]
                for p in rows if (p.get("status") or "").lower() == "active"}
    except Exception as e:  # noqa: BLE001
        print(f"  (programmes Awin illisibles : {str(e)[:120]})")
        return {}


# Liens d'un autre réseau d'affiliation dans un flux Awin (25/11 : Mintion → shareasale.com) : la vente ne serait pas
# attribuée par Awin, l'offre est écartée.
OTHER_NETWORKS = re.compile(r"(^|\.)(shareasale\.com|linksynergy\.com|anrdoezrs\.net|jdoqocy\.com|tkqlhce\.com|dpbolvw\.net|"
                            r"kqzyfj\.com|tradedoubler\.com|impact\.com|sjv\.io|pxf\.io|skimresources\.com|sovrn\.com|"
                            r"go2cloud\.org|prf\.hn|partnerize\.com|awin1\.com)$")


def deep_link(url: str, domains: list[str]) -> str | None:
    """Lien profond accepté par Awin : domaine dans la liste du programme (sinon Awin envoie le visiteur sur la page
    d'accueil). Corrigé quand l'écart est sûr : « x.com » / « www.x.com », boutique Shopify (*.myshopify.com, même
    chemin sur le vrai domaine). None : lien d'un autre réseau, offre écartée."""
    try:
        parts = urllib.parse.urlsplit(url)
    except ValueError:
        return url
    host = (parts.hostname or "").lower()
    if OTHER_NETWORKS.search(host):
        return None
    concrete = [d.lstrip("*.") for d in domains if d]
    # Domaine exact, ou sous-domaine d'une entrée « *.x.com » (règle des domaines autorisés d'Awin)
    if not concrete or any(host == d.lstrip("*.") or (d.startswith("*.") and host.endswith(d[1:])) for d in domains):
        return url
    bare = host.removeprefix("www.")
    target = next((d for d in concrete if d.removeprefix("www.") == bare), None)
    if not target and host.endswith(".myshopify.com"):
        target = next((d for d in domains if not d.startswith("*.") and not d.endswith("myshopify.com")), None)
    return urllib.parse.urlunsplit(parts._replace(netloc=target)) if target else url


def catalog_mix(products: dict, kept: set, owner: dict, rayon_of: dict, value: dict) -> dict:
    """Composition du catalogue gardé, par marché : produits et intérêt par rayon, produits par marchand, marques
    (≥ 3 produits). Lue par scripts/demand.py (part de chaque marque) et par l'onglet Pilotage du tableau de bord."""
    out = {"rayon": defaultdict(lambda: defaultdict(int)), "value": defaultdict(lambda: defaultdict(float)),
           "merchants": defaultdict(lambda: defaultdict(int)), "brand": defaultdict(lambda: defaultdict(int))}
    for m, k in kept:
        r = rayon_of[(m, k)]
        out["rayon"][m][r] += 1
        out["value"][m][r] += value[(m, k)]
        out["merchants"][m][owner.get((m, k)) or "?"] += 1
        if (b := brand_key(products[m][k]["row"].get("brand"))):
            out["brand"][m][b] += 1
    res = {key: {m: dict(d) for m, d in v.items()} for key, v in out.items()}
    res["value"] = {m: {r: round(x, 1) for r, x in d.items()} for m, d in res["value"].items()}
    res["brand"] = {m: dict(sorted(((b, n) for b, n in d.items() if n >= 3), key=lambda x: -x[1])[:3000]) for m, d in res["brand"].items()}
    return res


def publish_mix(summary: dict, today: str, alerts: list = ()) -> None:
    """Écrit la composition du catalogue et signale (Telegram) les marchands entrés ou sortis depuis la veille, et ceux dont
    les prix ont changé du montant de la TVA (alerts, voir vat_shift)."""
    try:
        prev = (tp._sb("GET", "dashboard_cache?select=value&key=eq.catalog_mix") or [{}])[0].get("value") or {}
    except RuntimeError:
        prev = {}
    pm = prev.get("merchants") or {}
    # Seuil de 20 produits : un petit marchand qui n'est le moins cher nulle part un soir ne fait pas d'alerte.
    entered = {m: sorted(n for n, c in d.items() if c >= 20 and n not in pm.get(m, {})) for m, d in summary["merchants"].items()} if pm else {}
    left = {m: sorted(n for n, c in d.items() if c >= 20 and n not in summary["merchants"].get(m, {})) for m, d in pm.items()}
    summary["changes"] = {"date": today, "entered": {m: v for m, v in entered.items() if v}, "left": {m: v for m, v in left.items() if v}}
    if prev.get("changes") and prev["changes"].get("date") == today:      # relevé relancé le même jour : on cumule
        for kind in ("entered", "left"):
            for m, v in prev["changes"].get(kind, {}).items():
                summary["changes"][kind][m] = sorted(set(v) | set(summary["changes"][kind].get(m, [])))
    tp._sb("POST", "dashboard_cache?on_conflict=key", [{"key": "catalog_mix", "value": summary,
            "updated_at": datetime.now(timezone.utc).isoformat()}], prefer="resolution=merge-duplicates,return=minimal")
    lines = [f"➕ {m.upper()} : {', '.join(v[:12])}{'…' if len(v) > 12 else ''}" for m, v in summary["changes"]["entered"].items()]
    lines += [f"➖ {m.upper()} : {', '.join(v[:12])}{'…' if len(v) > 12 else ''}" for m, v in summary["changes"]["left"].items()]
    lines += [f"⚠️ {a}. À vérifier sur son site : prix hors taxes, ou opération « TVA offerte » ?" for a in alerts]
    tok, chat = os.environ.get("TELEGRAM_BOT_TOKEN"), os.environ.get("TELEGRAM_CHAT_ID")
    if lines and tok and chat and pm:
        data = urllib.parse.urlencode({"chat_id": chat, "text": "🛒 Marchands du catalogue (relevé de la nuit)\n\n" + "\n".join(lines)}).encode()
        try:
            urllib.request.urlopen(f"https://api.telegram.org/bot{tok}/sendMessage", data=data, timeout=30)
        except OSError:
            pass


def load_demand() -> dict:
    """Demande mesurée la veille par scripts/demand.py (dashboard_cache « demand ») ; vide si absente."""
    try:
        rows = tp._sb("GET", "dashboard_cache?select=value&key=eq.demand")
        return (rows[0]["value"] or {}) if rows else {}
    except RuntimeError:
        return {}


def load_rates() -> tuple[dict, dict]:
    """Taux de commission (%) par (boutique Awin, rayon) et taux par défaut de chaque boutique (groupe DEFAULT) ; ceux de ses
    vendeurs tiers sous la clé (boutique, "mp") quand ils ont leur groupe (Darty, Fnac)."""
    by_rayon, default = {}, {}
    for offset in range(0, 100_000, 1000):
        page = tp._sb("GET", f"merchant_rayon_rates?select=awin_mid,rayon,pct&order=awin_mid,rayon&limit=1000&offset={offset}")
        by_rayon.update({(r["awin_mid"], r["rayon"]): float(r["pct"]) for r in page if r["pct"] is not None})
        if len(page) < 1000:
            break
    for r in tp._sb("GET", "merchant_commissions?select=awin_mid,group_code,pct&group_code=in.(DEFAULT,MARKETPLACE,NON_ADH_MARKETPLACE)"
                           "&kind=eq.percentage&limit=5000"):
        if r["pct"] is not None:
            default[r["awin_mid"] if r["group_code"] == "DEFAULT" else (r["awin_mid"], "mp")] = float(r["pct"])
    return by_rayon, default


def tp_rules() -> dict:
    rr = tp._sb("GET", "rayon_rules?select=rayon,pattern,priority&limit=1000")
    mr = tp._sb("GET", "merchant_rayons?select=merchant_key,rayon&limit=1000")
    category = {}
    for offset in range(0, 1_000_000, 1000):          # ~5 000 catégories, 1 000 par requête
        page = tp._sb("GET", f"category_rayons?select=category,rayon&order=category&limit=1000&offset={offset}")
        category.update({r["category"]: r["rayon"] for r in page})
        if len(page) < 1000:
            break
    return {"cat": compile_rules(rr), "merchant": {r["merchant_key"]: r["rayon"] for r in mr}, "category": category}


def fetch_existing_index() -> dict[tuple[str, str], dict]:
    out = {}
    for market in ("fr", "uk", "us", "de", "es", "it", "nl"):
        last = ""
        while True:
            for attempt in range(4):      # base lente ou en redémarrage : on réessaie plutôt que d'abandonner le relevé
                try:
                    rows = tp._sb("GET", f"products_ean?select=market,ean,slug,rayon,sous_rayon,{RANK_COL},{','.join(SIG_COLS)}&market=eq.{market}"
                                         f"&ean=gt.{last}&order=ean&limit=1000")
                    break
                except RuntimeError:
                    if attempt == 3:
                        raise
                    time.sleep(20 * (attempt + 1))
            for r in rows:     # seule l'empreinte est gardée en mémoire (300 000 lignes)
                out[(r["market"], r["ean"])] = {"slug": r["slug"], "rayon": r["rayon"], "sous": r.get("sous_rayon"),
                                                "offers_count": r["offers_count"], "sig": row_sig(r), "mix": r.get(RANK_COL)}
            if len(rows) < 1000:
                break
            last = rows[-1]["ean"]
    return out


def upsert_index(rows: list[dict]):
    cols = ["market", "ean", "slug", "title", "brand", "category", "rayon", "image_url", "offers_count", "merchants_count",
            "min_price", "max_price", "old_price", "refurbished_min_price", "best_merchant", "deal_ok", "updated_at",
            "prev_price", "price_changed_at", "drop_pct", "lowest_since", RANK_COL]
    real, ranks = [r for r in rows if not r["_rank_only"]], [r for r in rows if r["_rank_only"]]
    # Un envoi à la fois : en parallèle, les écritures ont saturé la base gratuite (incident du 15/11).
    # Lots de 200 et nouvelles tentatives : chaque ligne met à jour les index de recherche (fastupdate = off),
    # un lot de 500 a dépassé le délai de la passerelle (504) pendant la reconstruction du 16/11.
    calls = [("products_ean?on_conflict=market,ean", [{c: r.get(c) for c in cols} for r in real[i:i + 200]],
              "resolution=merge-duplicates,return=minimal") for i in range(0, len(real), 200)]
    calls += [("rpc/set_mix", {"p_rows": [{c: r[c] for c in ("market", "ean", RANK_COL)} for r in ranks[i:i + 200]]}, "")
              for i in range(0, len(ranks), 200)]
    pause = 0.3
    for i, (path, body, prefer) in enumerate(calls):
        if i:
            time.sleep(pause)             # laisse respirer l'instance gratuite (incidents du 16/11)
        for attempt in range(4):
            try:
                t0 = time.monotonic()
                tp._sb("POST", path, body, prefer=prefer)
                # Frein automatique : pause égale à la durée du dernier lot (au plus 30 s). Base lente → relevé plus lent.
                pause = min(30.0, max(0.3, time.monotonic() - t0))
                break
            except RuntimeError as e:
                if attempt == 3 or not any(f"→ {c}" in str(e) for c in (500, 502, 503, 504)):
                    raise
                time.sleep(15 * (attempt + 1))
    print(f"  index : {len(rows)} lignes envoyées, dont {len(ranks)} pour leur seul rang d'intérêt")


def zero_out(keys: list[tuple[str, str]], now: str):
    """Produits disparus de tous les flux : supprimés de l'index (leur page renvoyait déjà 404). Ils étaient
    gardés vides auparavant et occupaient 16 % de la base gratuite (17/11). S'il revient, un produit est
    simplement réinséré (même adresse : elle dérive du titre)."""
    by_market = defaultdict(list)
    for m, k in keys:
        by_market[m].append(k)
    for m, ks in by_market.items():
        for i in range(0, len(ks), 200):
            if i:
                time.sleep(0.3)
            tp._sb("DELETE", f"products_ean?market=eq.{m}&ean=in.({','.join(ks[i:i + 200])})", prefer="return=minimal")


if __name__ == "__main__":
    main()
