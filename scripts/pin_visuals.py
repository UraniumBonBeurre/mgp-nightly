#!/usr/bin/env python3
"""
scripts/pin_visuals.py — Visuels Pinterest des 24 prochaines heures (chaque nuit après le relevé, jobs/nightly.yml)
=================================================================================================================

Une épingle toutes les 2 heures (worker/src/pinterest.ts) : pour chacun des 12 prochains créneaux, un produit choisi et
un visuel vertical 1000 × 1500 (bandeau « idée cadeau · moins de 50 € » ou « prix en baisse · −17 % », titre, photo sur
carte blanche, pastille prix, boutiques comparées, mygoodpick.net), déposés dans R2 : pins/queue/{créneau}.jpg et .json
(vue, type, produit). Le Worker publie celui du créneau, avec le titre, la description et le lien qu'il calcule.

Choix des produits (jamais un produit déjà épinglé dans la vue depuis 90 jours, table pin_posts) :
  - idée cadeau (jusqu'à Noël) : pages idées cadeaux du relevé (R2 pages/gifts/{marché}.json, rayons à tour de rôle),
    budget de départ décalé chaque jour ; à défaut, index des produits (rayons qui s'offrent, 20 à 100) ;
  - prix en baisse : rayons grand public, baisse d'au moins 10 %, prix entre 20 et 500, produits comparés d'abord
    (03/12 : la liste « prix les plus bas » mêlait câbles à 0,79 £ et disques de serveur à 3 089 £).
Photo illisible ou trop petite : produit suivant.

Usage :
    python3 scripts/pin_visuals.py            # prépare et dépose
    python3 scripts/pin_visuals.py --dry-run  # compose dans /tmp/mgp-pins, ne dépose rien
"""

import argparse
import io
import json
import re
import sys
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from PIL import Image, ImageDraw, ImageFilter, ImageFont  # noqa: E402

import catalog_sync as cs  # noqa: E402
import track_prices as tp  # noqa: E402

FONTS = Path(__file__).parent.parent / "assets" / "fonts"
VIEWS = ("fr", "uk", "us", "de", "it", "es")                  # même ordre que worker/src/pinterest.ts PIN_VIEWS
SLOT_MS = 7_200_000
GIFTS_END = datetime(2026, 12, 25, 23, tzinfo=timezone.utc)    # render.ts GIFTS_END
GIFT_BANDS = (20, 30, 50, 100, 200)
GIFT_RAYONS = ("jouets", "beaute-sante", "mode", "maison", "sport", "audio", "gaming", "objets-connectes", "photo",
               "petit-electromenager", "animaux", "bricolage-jardin")
DEAL_RAYONS = GIFT_RAYONS + ("smartphones", "tv-video", "ecrans", "ordinateurs", "gros-electromenager")
DEAL_MIN, DEAL_MAX, DEAL_DROP = 20, 500, 10
# Pas une idée cadeau de Noël (03/12 : panier « Sympathy… Grief » proposé aux États-Unis)
NOT_GIFT = re.compile(r"sympath|condolen|funeral|bereave|grief|memorial|in loving memory|prayer|remembrance|loss of|deuil|obs[eè]ques|fun[eé]rai|"
                      r"trauer|beileid|lutto|condoglian|funer|p[eé]same|luto", re.IGNORECASE)
MIN_PHOTO = 300                                                # côté le plus court, en pixels
ITEM_COLS = "ean,slug,title,brand,image_url,min_price,max_price,old_price,merchants_count,best_merchant,drop_pct,prev_price,price_changed_at,lowest_since,rayon"

W, H = 1000, 1500
BG = {"gift": ((74, 58, 209), (46, 34, 150)), "deal": ((13, 122, 110), (6, 80, 72))}
CORAL, WHITE = (255, 106, 77), (255, 255, 255)
TXT = {
    "fr": {"gift": "IDÉE CADEAU · MOINS DE {b}", "deal": "PRIX EN BAISSE · −{d} %", "at": "chez {m}",
           "cmp": "Prix comparé chez {n} boutiques", "foot": "Prix du jour et historique des prix"},
    "uk": {"gift": "GIFT IDEA · UNDER {b}", "deal": "PRICE DROP · −{d}%", "at": "at {m}",
           "cmp": "Compared across {n} UK stores", "foot": "Today's prices and price history"},
    "us": {"gift": "GIFT IDEA · UNDER {b}", "deal": "PRICE DROP · −{d}%", "at": "at {m}",
           "cmp": "Compared across {n} US stores", "foot": "Today's prices and price history"},
    "de": {"gift": "GESCHENKIDEE · UNTER {b}", "deal": "PREIS GESENKT · −{d} %", "at": "bei {m}",
           "cmp": "Bei {n} Shops verglichen", "foot": "Tagespreise und Preisverlauf"},
    "it": {"gift": "IDEA REGALO · SOTTO {b}", "deal": "PREZZO IN CALO · −{d}%", "at": "da {m}",
           "cmp": "Confrontato in {n} negozi", "foot": "Prezzi del giorno e storico"},
    "es": {"gift": "IDEA DE REGALO · MENOS DE {b}", "deal": "BAJADA DE PRECIO · −{d} %", "at": "en {m}",
           "cmp": "Comparado en {n} tiendas", "foot": "Precios del día e historial"},
}


# ── Fonctions pures (tests/test_pin_visuals.py) ─────────────────────────────

def slot_plan(now: datetime, n: int = 12) -> list[tuple[int, str, str]]:
    """Les n prochains créneaux de 2 heures : (numéro, vue, type) — même règle que pinterest.ts pinSlot."""
    first = int(now.timestamp() * 1000) // SLOT_MS + 1
    out = []
    for slot in range(first, first + n):
        t = datetime.fromtimestamp(slot * SLOT_MS / 1000, tz=timezone.utc)
        gift = t < GIFTS_END and (slot // len(VIEWS)) % 2 == 0
        out.append((slot, VIEWS[slot % len(VIEWS)], "gift" if gift else "deal"))
    return out


def money(v: float, view: str, cents: bool = True) -> str:
    s = f"{v:,.2f}" if cents else f"{v:,.0f}"
    if view == "uk":
        return "£" + s
    if view == "us":
        return "$" + s
    return s.replace(",", " ").replace(".", ",") + " €"


def label(view: str, kind: str, budget: int | None, drop: float | None) -> str:
    t = TXT[view]
    return t["gift"].format(b=money(budget or 0, view, cents=False)) if kind == "gift" else t["deal"].format(d=round(drop or 0))


def budget_for(price: float) -> int:
    return next((b for b in GIFT_BANDS if price <= b), GIFT_BANDS[-1])


def merchant_line(view: str, n: int, shop: str | None) -> str:
    t = TXT[view]
    shop = (shop or "").rstrip(".")
    if n >= 2:
        return t["cmp"].format(n=n) + (" · " + t["at"].format(m=shop) if shop else "")
    return t["at"].format(m=shop) if shop else ""


def _font(name: str, size: int, weight: bytes):
    f = ImageFont.truetype(str(FONTS / f"{name}.ttf"), size)
    f.set_variation_by_name(weight)
    return f


def _wrap(draw, text: str, font, width: int, lines: int) -> list[str]:
    words, out, cur = text.split(), [], ""
    for w in words:
        t = f"{cur} {w}".strip()
        if draw.textlength(t, font=font) <= width:
            cur = t
        else:
            out.append(cur)
            cur = w
            if len(out) == lines:
                break
    if len(out) < lines and cur:
        out.append(cur)
    if " ".join(out) != " ".join(words) and out:
        while out[-1] and draw.textlength(out[-1] + " …", font=font) > width:
            out[-1] = out[-1].rsplit(" ", 1)[0] if " " in out[-1] else out[-1][:-1]
        out[-1] += " …"
    return out


def compose(item: dict, view: str, kind: str, budget: int | None, photo: Image.Image) -> Image.Image:
    """Visuel 1000 × 1500 de l'épingle."""
    top, bottom = BG[kind]
    img = Image.composite(Image.new("RGB", (W, H), bottom), Image.new("RGB", (W, H), top),
                          Image.linear_gradient("L").resize((W, H)).rotate(35))
    d = ImageDraw.Draw(img)
    text = label(view, kind, budget, item.get("drop_pct"))
    fl = _font("Inter", 30, b"Bold")
    d.rounded_rectangle((60, 64, 60 + d.textlength(text, font=fl) + 48, 122), radius=29, fill=WHITE)
    d.text((84, 93), text, font=fl, fill=bottom, anchor="lm")
    ft = _font("SpaceGrotesk", 64, b"Bold")
    y = 160
    for ln in _wrap(d, item["title"], ft, 880, 2):
        d.text((60, y), ln, font=ft, fill=WHITE)
        y += 76
    card_top, card_bot = y + 36, 1180
    shadow = Image.new("L", (W, H), 0)
    ImageDraw.Draw(shadow).rounded_rectangle((70, card_top + 18, 930, card_bot + 18), radius=48, fill=110)
    img.paste((0, 0, 0), mask=shadow.filter(ImageFilter.GaussianBlur(22)))
    d = ImageDraw.Draw(img)
    d.rounded_rectangle((60, card_top, 940, card_bot), radius=48, fill=WHITE)
    p = photo.convert("RGBA")
    box_h = card_bot - card_top - 140
    p.thumbnail((740, box_h), Image.LANCZOS)
    img.paste(p, (60 + (880 - p.width) // 2, card_top + 60 + (box_h - p.height) // 2), p)
    d = ImageDraw.Draw(img)
    fp = _font("SpaceGrotesk", 78, b"Bold")
    price = money(item["min_price"], view)
    x1, y1 = 940 - d.textlength(price, font=fp) - 64, card_bot - 70
    d.rounded_rectangle((x1, y1, 940, y1 + 120), radius=34, fill=CORAL)
    d.text((x1 + 32, y1 + 60), price, font=fp, fill=WHITE, anchor="lm")
    line = merchant_line(view, item.get("merchants_count") or 1, item.get("best_merchant"))
    fm = _font("Inter", 34, b"SemiBold")
    while line and d.textlength(line, font=fm) > 880:
        line = line[:-2].rstrip() + "…"
    d.text((60, 1290), line, font=fm, fill=WHITE)
    d.line((60, 1372, 940, 1372), fill=WHITE, width=2)
    d.text((60, 1420), "mygoodpick.net", font=_font("SpaceGrotesk", 44, b"Bold"), fill=WHITE, anchor="lm")
    d.text((940, 1420), TXT[view]["foot"], font=_font("Inter", 28, b"Medium"), fill=WHITE, anchor="rm")
    return img


# ── Choix des produits ──────────────────────────────────────────────────────

def market_of(view: str) -> str:
    return view                                               # vues indexables = codes de marché (« en » exclu)


def gift_candidates(view: str, day: int) -> list[tuple[dict, int]]:
    g = cs.r2_get_json(f"pages/gifts/{market_of(view)}.json") or {}
    bands = sorted(g.get("bands", {}), key=int)
    if bands:
        start = day % len(bands)
        return [(it, int(b)) for b in bands[start:] + bands[:start] for it in g["bands"][b]["items"] if not NOT_GIFT.search(it["title"])]
    rows = tp._sb("GET", f"products_ean?select={ITEM_COLS}&market=eq.{market_of(view)}&rayon=in.({','.join(GIFT_RAYONS)})"
                          f"&min_price=gte.20&min_price=lte.100&image_url=not.is.null&order=mix.asc&limit=300") or []
    by, out = {}, []
    for r in rows:
        if not NOT_GIFT.search(r["title"]):
            by.setdefault(r["rayon"], []).append(r)
    for i in range(max((len(v) for v in by.values()), default=0)):
        out += [(by[r][i], budget_for(by[r][i]["min_price"])) for r in GIFT_RAYONS if r in by and len(by[r]) > i]
    return out


def deal_candidates(view: str) -> list[tuple[dict, None]]:
    rows = tp._sb("GET", f"products_ean?select={ITEM_COLS}&market=eq.{market_of(view)}&rayon=in.({','.join(DEAL_RAYONS)})"
                          f"&drop_pct=gte.{DEAL_DROP}&min_price=gte.{DEAL_MIN}&min_price=lte.{DEAL_MAX}&image_url=not.is.null"
                          f"&order=mix.asc&limit=300") or []
    rows.sort(key=lambda r: (r.get("merchants_count") or 1) < 2)          # comparés d'abord (tri stable : ordre mix gardé)
    return [(r, None) for r in rows]


def photo_of(url: str) -> Image.Image | None:
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (compatible; MyGoodPick pins)"})
        im = Image.open(io.BytesIO(urllib.request.urlopen(req, timeout=20).read()))
        im.load()
        return im if min(im.size) >= MIN_PHOTO else None
    except Exception:  # noqa: BLE001
        return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    now = datetime.now(timezone.utc)
    since = (now - timedelta(days=90)).strftime("%Y-%m-%dT%H:%M:%SZ")
    plan = slot_plan(now)
    done = {(r["market"], r["ean"]) for r in tp._sb("GET", f"pin_posts?select=market,ean&created_at=gte.{since}&limit=20000") or []}
    out_dir = Path("/tmp/mgp-pins")
    out_dir.mkdir(exist_ok=True)
    cache: dict = {}
    made = 0
    for slot, view, kind in plan:
        key = (view, kind)
        if key not in cache:
            cache[key] = gift_candidates(view, now.toordinal()) if kind == "gift" else deal_candidates(view)
            if kind == "gift" and not cache[key]:
                cache[key] = deal_candidates(view)
        for item, budget in cache[key]:
            if (view, item["ean"]) in done or not item.get("image_url"):
                continue
            done.add((view, item["ean"]))
            photo = photo_of(item["image_url"])
            if photo is None:
                continue
            k = "gift" if budget else "deal"
            buf = io.BytesIO()
            compose(item, view, k, budget, photo).convert("RGB").save(buf, "JPEG", quality=88, optimize=True)
            meta = {"view": view, "kind": k, "item": {f: item.get(f) for f in ITEM_COLS.split(",")}, "budget": budget}
            if args.dry_run:
                (out_dir / f"{slot}-{view}-{k}.jpg").write_bytes(buf.getvalue())
            else:
                cs.s3.put_object(Bucket=cs.R2_BUCKET_NAME, Key=f"pins/queue/{slot}.jpg", Body=buf.getvalue(), ContentType="image/jpeg")
                cs.s3.put_object(Bucket=cs.R2_BUCKET_NAME, Key=f"pins/queue/{slot}.json", Body=json.dumps(meta, ensure_ascii=False).encode(),
                                 ContentType="application/json")
            made += 1
            print(f"  créneau {slot} ({datetime.fromtimestamp(slot * SLOT_MS / 1000, tz=timezone.utc):%d/%m %H:%M} UTC) {view} {k} : "
                  f"{item['title'][:60]} · {item['min_price']} · {item.get('merchants_count') or 1} boutique(s)")
            break
        else:
            print(f"  créneau {slot} {view} {kind} : aucun produit disponible")
    if not args.dry_run:                                          # visuels des créneaux passés (publication manquée)
        first = plan[0][0]
        old = cs.s3.list_objects_v2(Bucket=cs.R2_BUCKET_NAME, Prefix="pins/queue/").get("Contents", [])
        stale = [o["Key"] for o in old if o["Key"].split("/")[-1].split(".")[0].isdigit() and int(o["Key"].split("/")[-1].split(".")[0]) < first - 1]
        for k in stale:
            cs.s3.delete_object(Bucket=cs.R2_BUCKET_NAME, Key=k)
    print(f"Visuels Pinterest : {made} sur {len(plan)} créneaux" + (" (essai, rien déposé)" if args.dry_run else ""))


if __name__ == "__main__":
    main()
