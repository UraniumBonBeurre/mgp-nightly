"""
rakuten.py — Annonceurs Rakuten Advertising dans le relevé de nuit (01/12, premier annonceur : SharperImage.com)

Chaque partenariat Rakuten actif dont l'annonceur publie un catalogue devient un flux comme ceux d'Awin :
  - identifiants décalés de RK_BASE (feed_id = awin_mid = RK_BASE + mid Rakuten) : aucune collision avec Awin,
    et le Worker reconnaît une offre Rakuten à son identifiant (worker/src/rakuten.ts, redirection /go/) ;
  - produits lus par l'API Product Search (100 par page, 5 000 résultats au plus par requête : au-delà, autres
    lectures en ordre inverse puis par prix, SORTS), convertis en lignes aux noms de colonnes Awin (track_prices.row_to_offer) ;
  - clé boutique suffixée « -rk » (une marque présente sur les deux réseaux reste deux boutiques distinctes).
Accès : RAKUTEN_CLIENT_ID, RAKUTEN_CLIENT_SECRET, RAKUTEN_SID (.env.local, secrets GitHub). Bibliothèque standard.
Ventes : relevées toutes les 15 minutes par le Worker (worker/src/rakuten.ts).
"""

import base64
import json
import os
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

RK_BASE = 1_000_000_000
API = "https://api.linksynergy.com"
PAGE = 100
MAX_RESULTS = 5000
# Réseaux Rakuten → langue demandée (marché fixé ensuite par la devise, track_prices.partner_market)
NETWORK_LANG = {1: "en", 3: "en", 5: "fr", 7: "fr", 9: "de", 41: "en"}
# Lectures successives d'un catalogue de plus de 5 000 produits. Les plus chers en deuxième (15/12, Decathlon : 20 843
# produits ; par nom seulement, la moitié des articles à plus de 100 € manquaient) : ~15 000 produits lus en 2 minutes.
SORTS = (("productname", "asc"), ("retailprice", "dsc"), ("productname", "dsc"), ("retailprice", "asc"))

# Decathlon (15/12). Ses catégories sont des sélections commerciales (« Homme », « Nouveautés », « Pièces détachées »)
# dont le nom désigne autre chose dans une autre boutique : préfixées, elles ne servent que d'indice au classement par
# titre (scripts/classify_sous_titles.py).
DECATHLON = 44806
DECATHLON_PREFIX = "Decathlon > "
NAMES = {DECATHLON: "Decathlon"}                         # nom affiché, au lieu de « Decathlon National »
# Acceptés mais tenus hors du catalogue. Sam's Club (17/12) : son contrat interdit son nom dans les adresses, les
# métadonnées et le code des pages, ses produits dans les e-mails, l'alcool ; prix réservés aux membres.
SKIP_MIDS = {38733}
# Pièces de SAV (« SAV CARPOVER-500 BOUCHONS HAUT ET BAS ELT 6 ») et munitions (interdites par les règles de Google Shopping)
_DECATHLON_SKIP = re.compile(
    r"\bSAV\b|pi[eè]ces? d[ée]tach|\bcalibre\s?\d|\bautres calibres\b|\bmunitions?\b|long rifle|\b22 ?lr\b"
    r"|cartouches? (de chasse|ball.?trap|sans plomb)|balles? (de )?(chasse|carabine)"
    r"|\bballes? .*\b(win(chester)?|norma|rws|geco|sako|brenneke|sauvestre|grains|grs)\b", re.IGNORECASE)
# Le flux ne donne pas la marque : lue dans le titre, sinon dans la catégorie si elle porte le nom d'une marque maison.
_DECATHLON_HOUSE = ("Quechua", "Domyos", "Kipsta", "Btwin", "B'Twin", "Rockrider", "Van Rysel", "Triban", "Elops", "Kiprun",
                    "Kalenji", "Evadict", "Nabaiji", "Wedze", "Wedz'e", "Forclaz", "Simond", "Tribord", "Itiwit", "Subea",
                    "Olaian", "Caperlan", "Solognac", "Fouganza", "Inesis", "Artengo", "Kuikma", "Perfly", "Pongori",
                    "Tarmak", "Allsix", "Atorka", "Offload", "Kimjaly", "Nyamba", "Corength", "Outshock", "Geologic",
                    "Canaveral", "Oxelo", "Aptonia", "Dreamscape", "Starever", "Riverside")
_DECATHLON_OTHERS = ("Adidas", "Puma", "Nike", "Asics", "Brooks", "Hoka", "New Balance", "Saucony", "Salomon", "Garmin",
                     "Polar", "Suunto", "Coros", "Head", "Wilson", "Babolat", "Yonex", "Tecnifibre", "Dunlop", "Rossignol",
                     "Atomic", "Fischer", "Columbia", "Millet", "Lafuma", "Merrell", "Skechers", "Speedo", "Arena",
                     "Beuchat", "Cressi", "Aqualung", "Titleist", "Callaway", "TaylorMade", "Srixon", "Shimano", "SRAM",
                     "Continental", "Michelin", "Schwalbe", "Hutchinson", "Amazfit", "Under Armour", "Reebok", "Umbro",
                     "Spalding", "Molten", "Mikasa", "Wahoo", "Bowflex", "Everlast", "Camelbak", "Petzl", "Osprey")
_DECATHLON_BRAND = re.compile(r"(?<![\w'])(" + "|".join(map(re.escape, _DECATHLON_HOUSE + _DECATHLON_OTHERS)) + r")(?![\w'])", re.IGNORECASE)
_BRAND_NAME = {b.lower(): b for b in _DECATHLON_HOUSE + _DECATHLON_OTHERS} | {"b'twin": "Btwin", "wedz'e": "Wedze"}
_KEEP_UPPER = {"VTT", "VTC", "BMX", "GPS", "LED", "USB", "PVC", "SUP", "EVA", "UV", "XS", "XL", "XXL", "NBA", "PSG", "BCD"}

_lock = threading.Lock()
_token: tuple[str, float] | None = None
_rows: dict[int, list[dict]] = {}
_partners: list[dict] | None = None


def configured() -> bool:
    return all(os.environ.get(k) for k in ("RAKUTEN_CLIENT_ID", "RAKUTEN_CLIENT_SECRET", "RAKUTEN_SID"))


def is_rakuten(awin_mid: int | None) -> bool:
    return (awin_mid or 0) >= RK_BASE


def _access_token() -> str:
    global _token
    with _lock:
        if _token and _token[1] > time.time() + 60:
            return _token[0]
        basic = base64.b64encode(f"{os.environ['RAKUTEN_CLIENT_ID']}:{os.environ['RAKUTEN_CLIENT_SECRET']}".encode()).decode()
        req = urllib.request.Request(f"{API}/token", data=urllib.parse.urlencode({"scope": os.environ["RAKUTEN_SID"]}).encode(),
                                     headers={"Authorization": f"Bearer {basic}", "Content-Type": "application/x-www-form-urlencoded"})
        with urllib.request.urlopen(req, timeout=60) as r:
            d = json.loads(r.read())
        _token = (d["access_token"], time.time() + int(d.get("expires_in") or 3600))
        return _token[0]


def _get(path: str, tries: int = 4) -> str:
    for i in range(tries):
        req = urllib.request.Request(API + path, headers={"Authorization": f"Bearer {_access_token()}", "Accept": "*/*"})
        try:
            with urllib.request.urlopen(req, timeout=120) as r:
                return r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            if e.code == 429 and i < tries - 1:          # limite d'appels par minute : on patiente
                time.sleep(20 * (i + 1))
                continue
            raise
    raise RuntimeError("Rakuten : trop d'essais")


def domains_of(url: str | None) -> list[str]:
    """Domaines autorisés d'un annonceur (URL de sa fiche Rakuten) : « x.com » et ses sous-domaines."""
    host = (urllib.parse.urlsplit(url or "").hostname or "").lower().removeprefix("www.")
    return [host, f"*.{host}"] if host else []


def partners() -> list[dict]:
    """Partenariats actifs dont l'annonceur publie un catalogue : {mid, name, lang, domains} (lus une fois par relevé)."""
    global _partners
    if _partners is None:
        _partners = _read_partners()
    return _partners


def _read_partners() -> list[dict]:
    out, page = [], 1
    while True:
        d = json.loads(_get(f"/v1/partnerships?partner_status=active&limit=200&page={page}"))
        rows = d.get("partnerships") or []
        for p in rows:
            adv = p.get("advertiser") or {}
            if (p.get("status") or "").lower() != "active" or not adv.get("id") or int(adv["id"]) in SKIP_MIDS:
                continue
            det = json.loads(_get(f"/v2/advertisers/{int(adv['id'])}")).get("advertiser") or {}
            if not (det.get("features") or {}).get("product_feed"):
                continue
            out.append({"mid": int(adv["id"]), "name": NAMES.get(int(adv["id"])) or (adv.get("name") or det.get("name") or "").strip(),
                        "lang": NETWORK_LANG.get(int(adv.get("network") or 1), "en"), "domains": domains_of(det.get("url"))})
        if len(rows) < 200:
            return out
        page += 1


def base_commission(mid: int) -> float | None:
    """Taux de base (%) de l'offre active de l'annonceur (règle « is_base_commission »)."""
    d = json.loads(_get(f"/v1/offers?offer_status=active&advertiser={mid}"))
    for offer in d.get("offers") or []:
        for rule in offer.get("offer_rules") or []:
            if rule.get("is_base_commission"):
                for c in rule.get("commissions") or []:
                    tiers = c.get("tiers") or []
                    if c.get("commission_type") == "sale" and tiers and tiers[0].get("commission") is not None:
                        return float(tiers[0]["commission"])
    return None


def item_to_row(it: ET.Element) -> dict:
    """Produit Product Search → ligne aux colonnes du flux Awin (track_prices.FEED_COLUMNS)."""
    price_el, sale_el = it.find("price"), it.find("saleprice")
    price = (price_el.text or "").strip() if price_el is not None else ""
    sale = (sale_el.text or "").strip() if sale_el is not None else ""
    try:
        on_sale = bool(sale) and 0 < float(sale) < float(price or 0)        # Miele (03/12) : « 0 » = pas de promotion
    except ValueError:
        on_sale = False
    cat = it.find("category")
    primary = (cat.findtext("primary") or "").strip() if cat is not None else ""
    secondary = (cat.findtext("secondary") or "").strip() if cat is not None else ""
    murl = urllib.parse.parse_qs(urllib.parse.urlsplit(it.findtext("linkurl") or "").query).get("murl", [""])[0]
    desc = it.find("description")
    return {
        "aw_product_id": (it.findtext("linkid") or it.findtext("sku") or "").strip(),
        "product_name": (it.findtext("productname") or "").strip(),
        "brand_name": "",
        "ean": (it.findtext("upccode") or "").strip(),
        "search_price": sale if on_sale else price,
        "product_price_old": price if on_sale else "",
        "currency": (price_el.get("currency") or "") if price_el is not None else "",
        "in_stock": "1",
        "merchant_category": " > ".join(x for x in [primary, *secondary.split("~~")] if x),
        "merchant_deep_link": murl,
        "merchant_image_url": (it.findtext("imageurl") or "").strip().replace("http://", "https://", 1),
        "description": ((desc.findtext("short") or desc.findtext("long") or "") if desc is not None else "").strip(),
    }


def decathlon_row(r: dict) -> dict | None:
    """Ligne Decathlon prête pour le catalogue ; None : pièce de SAV ou munition."""
    title = re.sub(r"[\u200b-\u200f\ufeff]", "", r["product_name"]).replace("İ", "I").replace("ı", "i").strip(' "')   # « GARMİN »
    category = r["merchant_category"]
    if _DECATHLON_SKIP.search(f"{title} | {category}"):
        return None
    letters = [c for c in title if c.isalpha()]
    if sum(c.isupper() for c in letters) > 0.6 * len(letters):   # « CHAUSSURES TREKKING CUIR - MT500 noir » → « Chaussures trekking cuir - MT500 noir »
        title = " ".join(w.lower() if w.isupper() and not re.search(r"\d", w) and w.strip("(),.-/") not in _KEEP_UPPER else w
                         for w in title.split())
        title = _DECATHLON_BRAND.sub(lambda m: _BRAND_NAME[m.group(1).lower()], title[:1].upper() + title[1:])
    m = _DECATHLON_BRAND.search(title)
    brand = _BRAND_NAME[m.group(1).lower()] if m else next((b for b in _DECATHLON_HOUSE if b.lower() == category.lower()), "")
    return {**r, "product_name": title, "brand_name": brand, "merchant_category": f"{DECATHLON_PREFIX}{category}"}


def rows(mid: int) -> list[dict]:
    """Catalogue d'un annonceur (lu une fois par relevé : EAN, devise et offres le réutilisent)."""
    with _lock:
        if mid in _rows:
            return _rows[mid]
    seen: dict[str, dict] = {}
    total = None
    for key, way in SORTS:
        for page in range(1, MAX_RESULTS // PAGE + 1):
            q = urllib.parse.urlencode({"mid": mid, "max": PAGE, "pagenumber": page, "sort": key, "sorttype": way})
            root = ET.fromstring(_get(f"/productsearch/1.0?{q}"))
            total = int(root.findtext("TotalMatches") or 0)
            items = root.findall("item")
            for it in items:
                r = item_to_row(it)
                if r["aw_product_id"]:
                    seen.setdefault(r["aw_product_id"], r)
            if len(items) < PAGE or page >= int(root.findtext("TotalPages") or 0):
                break
        if (total or 0) <= MAX_RESULTS or len(seen) >= (total or 0):
            break
    out = list(seen.values())
    if mid == DECATHLON:
        out = [x for r in out if (x := decathlon_row(r))]
    with _lock:
        _rows[mid] = out
    return out
