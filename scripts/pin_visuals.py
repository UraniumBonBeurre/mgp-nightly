#!/usr/bin/env python3
"""
scripts/pin_visuals.py — Visuels Pinterest des 24 prochaines heures (chaque nuit après le relevé, jobs/nightly.yml)
=================================================================================================================

Une épingle toutes les 2 heures (worker/src/pinterest.ts) : pour chacun des 12 prochains créneaux, un produit choisi et
un visuel vertical 1000 × 1500, peu de texte mais gros (03/12, choix du propriétaire) : nom court et complet, produit
détouré en grand, prix énorme, pastille de réduction, mygoodpick.net. Style « Vitrine de Noël » (nuit étoilée, ruban rouge)
jusqu'au 25 décembre, puis « Sticker » (style du site : contours noirs, ombres pleines, pastille prix). Déposés dans R2 :
pins/queue/{créneau}.jpg et .json (vue, type, produit). Le Worker publie celui du créneau, avec le titre, la description et le lien qu'il calcule.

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
import random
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
ASSETS = Path(__file__).parent.parent / "assets"
INK, WHITE = (17, 17, 17), (255, 255, 255)
RED, PINK, PEACH, TEAL, YELLOW = (255, 62, 53), (255, 120, 179), (255, 200, 108), (65, 198, 193), (247, 174, 61)
PINK_BG, TEAL_BG = (255, 221, 236), (207, 240, 238)
# Mots de liaison : un nom trop long est coupé juste avant (« LEGO Marvel Groot en Tenue de Ravageur » → « LEGO Marvel Groot »)
STOP = {"en", "de", "du", "des", "la", "le", "les", "et", "avec", "pour", "à", "a", "au", "of", "the", "and", "with", "for",
        "mit", "und", "für", "der", "die", "das", "con", "per", "di", "da", "y", "para", "el"}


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


def budget_for(price: float) -> int:
    return next((b for b in GIFT_BANDS if price <= b), GIFT_BANDS[-1])


def style_for(t: datetime) -> str:
    """Vitrine de Noël jusqu'au 25 décembre, puis Sticker (choix du propriétaire, 03/12)."""
    return "noel" if t < GIFTS_END else "sticker"


def name_of(title: str) -> str:
    """Nom d'accroche : avant « - », « ( », « , » ; sans tailles (« 17 cm »…) ni références numériques longues (« 76341 »)."""
    t = re.sub(r"\[[^\]]*\]", " ", title or "").strip()                       # « [Officiel] Friteuse… »
    for sep in (" - ", " – ", " | ", "|", "("):
        if sep in t and t.index(sep) > 8:
            t = t[:t.index(sep)]
    m = re.search(r",(?!\d)", t)                                                # virgule, sauf « 6,5 L »
    if m and m.start() > 8:
        t = t[:m.start()]
    t = re.sub(r"\s\d+([.,]\d+)?\s?(cm|mm|pouces|zoll|\"|”|l|kg|w|ml)(\s|$).*$", "", t, flags=re.IGNORECASE)
    return " ".join(w for w in t.split() if not re.fullmatch(r"\d{4,}", w)).strip()


def discount(item: dict) -> int | None:
    """Pastille de réduction : baisse constatée, sinon écart avec la boutique la plus chère (au moins 5 %)."""
    if item.get("drop_pct") and item["drop_pct"] >= 5:
        return round(item["drop_pct"])
    lo, hi = item.get("min_price"), item.get("max_price")
    if (item.get("merchants_count") or 1) >= 2 and lo and hi and hi > lo:
        pct = round(100 * (1 - lo / hi))
        return pct if pct >= 5 else None
    return None


def _font(name: str, size: int, weight: bytes):
    f = ImageFont.truetype(str(FONTS / f"{name}.ttf"), size)
    f.set_variation_by_name(weight)
    return f


def _fits(d, words, fname, weight, width, lines, big, small):
    for size in range(big, small - 1, -4):
        f = _font(fname, size, weight)
        out, cur = [], ""
        for w in words:
            t = f"{cur} {w}".strip()
            if d.textlength(t, font=f) <= width:
                cur = t
            else:
                out.append(cur)
                cur = w
        out.append(cur)
        if len(out) <= lines and all(d.textlength(x, font=f) <= width for x in out):
            return out, f, size
    return None


def fit_title(d, text, fname, weight, width, lines=2, big=118, small=80, upper=False):
    """Plus grande taille où le nom tient (une ligne si elle tient en grand, sinon deux) ; trop long : coupé avant le premier
    mot de liaison, à défaut mot par mot. Jamais de « … » (demande du propriétaire, 03/12)."""
    words = (text.upper() if upper else text).split()
    got = _fits(d, words, fname, weight, width, 1, big, max(small, 90)) or _fits(d, words, fname, weight, width, lines, big, small)
    if got:
        return got
    for cut in range(2, len(words)):
        if words[cut].lower() in STOP and (got := _fits(d, words[:cut], fname, weight, width, lines, big, small)):
            return got
    while len(words) > 1:
        words = words[:-1]
        while len(words) > 1 and words[-1].lower() in STOP:
            words = words[:-1]
        if got := _fits(d, words, fname, weight, width, lines, big, small):
            return got
    return [" ".join(words)], _font(fname, small, weight), small


def cutout(photo: Image.Image) -> tuple[Image.Image, bool]:
    """Produit détouré si la photo est sur fond blanc (fond relié aux bords rendu transparent) ; sinon la photo telle quelle."""
    im = photo.convert("RGB")
    im.thumbnail((900, 900), Image.LANCZOS)
    w, h = im.size
    corners = [im.getpixel(p) for p in ((1, 1), (w - 2, 1), (1, h - 2), (w - 2, h - 2))]
    if not all(min(c) > 228 for c in corners):
        return im.convert("RGBA"), False
    marker = (255, 0, 254)
    work = im.copy()
    seeds = [(i, 0) for i in range(0, w, 30)] + [(i, h - 1) for i in range(0, w, 30)] + [(0, j) for j in range(0, h, 30)] + [(w - 1, j) for j in range(0, h, 30)]
    for x, y in seeds:
        px = work.getpixel((x, y))
        if px != marker and min(px) > 228:
            ImageDraw.floodfill(work, (x, y), marker, thresh=26)
    r, g, b = work.split()
    hit = Image.eval(r, lambda v: 255 if v == 255 else 0)
    hit = Image.composite(hit, Image.new("L", (w, h), 0), Image.eval(g, lambda v: 255 if v == 0 else 0))
    hit = Image.composite(hit, Image.new("L", (w, h), 0), Image.eval(b, lambda v: 255 if v == 254 else 0))
    mask = Image.eval(hit, lambda v: 255 - v).filter(ImageFilter.MinFilter(3)).filter(ImageFilter.GaussianBlur(1.2))
    out = im.convert("RGBA")
    out.putalpha(mask)
    box = mask.getbbox()
    return (out.crop(box), True) if box else (im.convert("RGBA"), False)


def _fit(img, bw, bh):
    r = min(bw / img.width, bh / img.height)
    return img.resize((max(1, int(img.width * r)), max(1, int(img.height * r))), Image.LANCZOS)


def _card(img: Image.Image, cut: bool) -> Image.Image:
    """Photo non détourée : posée sur une carte blanche arrondie."""
    if cut:
        return img
    pad = 36
    c = Image.new("RGBA", (img.width + 2 * pad, img.height + 2 * pad), (0, 0, 0, 0))
    ImageDraw.Draw(c).rounded_rectangle((0, 0, c.width - 1, c.height - 1), radius=40, fill=WHITE)
    c.alpha_composite(img, (pad, pad))
    return c


def _shadow(canvas, im, x, y, blur=24, op=90, dy=20):
    a = im.split()[-1].point(lambda v: v * op // 255)
    sh = Image.new("RGBA", im.size, (0, 0, 0, 0))
    sh.putalpha(a)
    layer = Image.new("RGBA", canvas.size, (0, 0, 0, 0))
    layer.alpha_composite(sh, (x, y + dy))
    canvas.alpha_composite(layer.filter(ImageFilter.GaussianBlur(blur)))


def _badge(text, diam, fill, fg, rot):
    b = Image.new("RGBA", (diam + 24, diam + 24), (0, 0, 0, 0))
    bd = ImageDraw.Draw(b)
    bd.ellipse((12, 12, diam + 12, diam + 12), fill=INK)
    bd.ellipse((0, 0, diam, diam), fill=fill, outline=INK, width=7)
    size = int(diam * 0.34)
    f = _font("LeagueSpartan", size, b"Black")
    while bd.textlength(text, font=f) > diam * 0.82:
        size -= 4
        f = _font("LeagueSpartan", size, b"Black")
    bd.text((diam / 2, diam / 2 + size * 0.06), text, font=f, fill=fg, anchor="mm")
    return b.rotate(rot, resample=Image.BICUBIC, expand=True)


def _site(img, y, color, size, logo_size, x=None):
    d = ImageDraw.Draw(img)
    f = _font("LeagueSpartan", size, b"ExtraBold")
    lg = Image.open(ASSETS / "logo.png").convert("RGBA").resize((logo_size, logo_size), Image.LANCZOS)
    tw = logo_size + 18 + d.textlength("mygoodpick.net", font=f)
    x0 = int((W - tw) / 2) if x is None else x
    img.alpha_composite(lg, (x0, y))
    d.text((x0 + logo_size + 18, y + logo_size / 2 + 4), "mygoodpick.net", font=f, fill=color, anchor="lm")


def _sparkle(d, x, y, r, col):
    d.polygon([(x, y - r), (x + r * 0.22, y - r * 0.22), (x + r, y), (x + r * 0.22, y + r * 0.22), (x, y + r),
               (x - r * 0.22, y + r * 0.22), (x - r, y), (x - r * 0.22, y - r * 0.22)], fill=col)


def compose_noel(item: dict, view: str, prod: Image.Image, cut: bool) -> Image.Image:
    """Vitrine de Noël : nuit étoilée, nom en très grand (League Spartan), produit sur podium lumineux, prix énorme sur ruban rouge."""
    img = Image.new("RGBA", (W, H), (17, 17, 17, 255))
    grad = Image.radial_gradient("L").resize((1600, 1600)).crop((300, 100, 1300, 1600))
    img.paste((48, 40, 40), mask=Image.eval(grad, lambda v: 255 - v).point(lambda v: int(v * 0.75)))
    d = ImageDraw.Draw(img)
    rnd = random.Random(item.get("ean") or "x")
    for _ in range(80):
        x, y = rnd.randint(0, W), rnd.randint(0, H)
        d.ellipse((x, y, x + 3, y + 3), fill=(255, 255, 255, rnd.randint(60, 160)))
    # Police du prix et du site (League Spartan, très grasse, droite) : plus lisible que l'italique fin (03/12)
    lines, f, size = fit_title(d, name_of(item["title"]), "LeagueSpartan", b"Black", 900, big=118, small=80)
    y = 70
    for ln in lines:
        d.text((W / 2, y + size / 2), ln, font=f, fill=WHITE, anchor="mm")
        y += int(size * 1.08)
    for _ in range(10):
        _sparkle(d, rnd.randint(40, W - 40), rnd.randint(y + 20, y + 260), rnd.randint(10, 22), rnd.choice([PEACH, PINK, YELLOW]) + (255,))
    glow = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    ImageDraw.Draw(glow).ellipse((120, y + 40, 880, y + 800), fill=PEACH + (120,))
    img.alpha_composite(glow.filter(ImageFilter.GaussianBlur(90)))
    d = ImageDraw.Draw(img)
    floor = 1090
    d.ellipse((200, floor - 40, 800, floor + 40), fill=(255, 200, 108, 100))
    pi = _fit(_card(prod, cut), 720, floor - y - 40)
    px, py = (W - pi.width) // 2, floor - pi.height
    _shadow(img, pi, px, py, blur=20, op=120, dy=10)
    img.alpha_composite(pi, (px, py))
    d = ImageDraw.Draw(img)
    d.polygon([(0, 1150), (W, 1110), (W, 1330), (0, 1370)], fill=RED + (255,))
    pct = discount(item)
    d.text((60 if pct else W / 2, 1245), money(item["min_price"], view), font=_font("LeagueSpartan", 150, b"Black"), fill=WHITE,
           anchor="lm" if pct else "mm")
    if pct:
        dc = _badge(f"−{pct} %", 250, YELLOW, INK, rot=12)
        img.alpha_composite(dc, (W - dc.width - 10, 1020))
    _site(img, 1392, WHITE, 54, 84)
    return img


def compose_sticker(item: dict, view: str, kind: str, prod: Image.Image, cut: bool) -> Image.Image:
    """Sticker (style du site) : nom en capitales, produit sur carte à contour noir et ombre pleine, prix en pastille."""
    bg = PINK_BG if kind == "gift" else TEAL_BG
    img = Image.new("RGBA", (W, H), bg + (255,))
    d = ImageDraw.Draw(img)
    d.ellipse((640, -180, 1200, 380), fill=(PINK if kind == "gift" else TEAL) + (255,))
    lines, f, size = fit_title(d, name_of(item["title"]), "LeagueSpartan", b"Black", 880, upper=True)
    y = 64
    for ln in lines:
        d.text((56, y), ln, font=f, fill=INK)
        y += int(size * 0.98)
    card = (56, y + 34, 930, 1210)
    d.rounded_rectangle((card[0] + 18, card[1] + 18, card[2] + 18, card[3] + 18), radius=48, fill=INK)
    d.rounded_rectangle(card, radius=48, fill=WHITE, outline=INK, width=7)
    pi = _fit(prod, 760, card[3] - card[1] - 120)
    px, py = card[0] + (card[2] - card[0] - pi.width) // 2, card[1] + (card[3] - card[1] - pi.height) // 2 - 10
    if cut:
        _shadow(img, pi, px, py, blur=18, op=60, dy=16)
    img.alpha_composite(pi, (px, py))
    pr = _badge(money(item["min_price"], view), 400, RED, WHITE, rot=-8)
    img.alpha_composite(pr, (W - pr.width + 10, card[3] - pr.height + 120))
    if pct := discount(item):
        img.alpha_composite(_badge(f"−{pct} %", 230, YELLOW, INK, rot=10), (20, card[1] - 30))
    _site(img, 1372, INK, 58, 96, x=56)
    return img


def compose(item: dict, view: str, kind: str, budget: int | None, photo: Image.Image, style: str = "noel") -> Image.Image:
    """Visuel 1000 × 1500 de l'épingle (style : « noel » jusqu'au 25/12, puis « sticker »)."""
    prod, cut = cutout(photo)
    return compose_noel(item, view, prod, cut) if style == "noel" else compose_sticker(item, view, kind, prod, cut)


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
            style = style_for(datetime.fromtimestamp(slot * SLOT_MS / 1000, tz=timezone.utc))
            compose(item, view, k, budget, photo, style).convert("RGB").save(buf, "JPEG", quality=88, optimize=True)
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
