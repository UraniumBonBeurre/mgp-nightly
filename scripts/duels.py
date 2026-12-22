"""
scripts/duels.py — Pages « X ou Y ? » entre deux modèles (04/12), choisies d'après les recherches réelles

Pour chaque modèle d'un marché (pages modèle, catalog_sync.editorial_pages → pages/models/{m}/index.json), demande
aux suggestions de recherche de Google « {modèle} vs » dans la langue du marché, et garde les suggestions dont
l'adversaire est aussi un de nos modèles (« iphone 17 vs samsung s26 » → Apple iPhone 17 / Samsung Galaxy S26).
Seules les comparaisons que les gens cherchent deviennent des pages (pas de combinaisons fabriquées).

Écrit pages/duels/{m}.json : { date, duels: { slug: {a, b, score, first, last} } } — a, b : adresses des pages modèle,
dans l'ordre de la recherche. Une paire reste 30 jours après sa dernière suggestion (pas de pages qui vont et viennent),
tant que ses deux modèles existent. Servi par le Worker (worker/src/editorial.ts, duelPage) à /{vue}/comparer/{slug}.

Appels : un par modèle (au plus MAX_QUERIES par marché), espacés ; suggestions refusées (blocage, format inattendu) :
le marché garde ses paires de la veille. Lancé chaque nuit après le catalogue (jobs/nightly.yml).

    python3 scripts/duels.py            # tous les marchés
    python3 scripts/duels.py --dry-run  # affiche les paires sans écrire
"""

import argparse
import json
import re
import sys
import time
import unicodedata
import urllib.parse
import urllib.request
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
import catalog_sync as cs  # noqa: E402

MARKETS = {"fr": ("fr", "fr"), "uk": ("en", "gb"), "us": ("en", "us"), "de": ("de", "de"), "it": ("it", "it"), "es": ("es", "es")}
MAX_QUERIES = 120           # modèles interrogés par marché (les plus fournis d'abord)
# Garde-fou. 40 jusqu'au 22/12 : la France a 232 paires cherchées ; chaque nuit, les moins suggérées sortaient et leur adresse
# répondait « introuvable » (« iPhone 18 Pro Max ou Galaxy S26 Ultra », ouverte par ChatGPT le 20/12, absente le 21).
MAX_DUELS = 400
KEEP_DAYS = 30              # une paire reste 30 jours après sa dernière suggestion
PAUSE_S = 1.2
# Noms de gamme assez connus pour être cherchés sans la marque (« iphone 17 », « galaxy s26 », « pixel 11 »)
LINE_BRANDS = {"apple", "samsung", "google"}
# Mots ajoutés après l'adversaire dans les suggestions (« … vs 17e difference ») : retirés avant de chercher le modèle
TRAILING = {"difference", "differences", "comparatif", "comparaison", "comparison", "vergleich", "confronto", "comparativa",
            "taille", "size", "camera", "photo", "batterie", "battery", "reddit", "test", "avis", "review", "prix", "price",
            "specs", "ecran", "screen", "dimensions", "poids", "weight", "unterschied", "differenza", "diferencia"}


def nk(s: str) -> str:
    """Clé de comparaison : minuscules, sans accents, « + » → plus, sans espaces ni ponctuation (« S26 FE » = « s26fe »)."""
    t = unicodedata.normalize("NFKD", (s or "").lower().replace("+", " plus"))
    return re.sub(r"[^a-z0-9]", "", "".join(c for c in t if not unicodedata.combining(c)))


def query_name(name: str) -> str:
    """Nom tel qu'on le cherche : « Apple iPhone 17 » → « iphone 17 », « Xiaomi Redmi Note 17 » → « redmi note 17 »,
    sinon le nom complet (« nothing phone 3 », « xiaomi 17 ultra »)."""
    words = name.split()
    if len(words) > 2 and (words[0].lower() in LINE_BRANDS or (words[0].lower() == "xiaomi" and words[1].lower() in ("redmi", "poco"))):
        words = words[1:]
    return " ".join(words).lower()


def aliases(name: str) -> set[str]:
    """Façons d'écrire un modèle dans une suggestion : nom complet, sans la marque, « samsung s26 » pour « Samsung Galaxy S26 »."""
    words = name.split()
    out = {nk(name), nk(query_name(name))}
    if len(words) > 2:
        out.add(nk(" ".join(words[1:])))
        if words[1].lower() == "galaxy":                      # « samsung s26 », « s26 »
            out |= {nk(words[0] + " " + " ".join(words[2:])), nk(" ".join(words[2:]))}
    return {a for a in out if len(a) >= 3}


def match(opponent: str, left_query: str, table: dict[str, str]) -> str | None:
    """Modèle (adresse) désigné par l'adversaire d'une suggestion, ou None. Sans gamme (« 17 pro » après « iphone 17 vs »),
    la gamme du modèle cherché est ajoutée ; mots de fin génériques (« difference ») retirés."""
    words = opponent.lower().split()
    while words and nk(words[-1]) in TRAILING:
        words = words[:-1]
    if not words:
        return None
    o = " ".join(words)
    for cand in (o, left_query.split()[0] + " " + o):
        if (slug := table.get(nk(cand))):
            return slug
    return None


def suggestions(q: str, hl: str, gl: str) -> list[str]:
    url = "https://suggestqueries.google.com/complete/search?" + urllib.parse.urlencode({"client": "firefox", "hl": hl, "gl": gl, "q": q})
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"})
    with urllib.request.urlopen(req, timeout=20) as r:
        data = json.loads(r.read().decode("utf-8", "replace"))
    if not (isinstance(data, list) and len(data) > 1 and isinstance(data[1], list)):
        raise ValueError("format inattendu")
    return [s for s in data[1] if isinstance(s, str)]


def pairs_from(models: dict[str, dict], ask) -> dict[frozenset, dict]:
    """Paires trouvées : {frozenset(a, b): {a, b, score}} ; score : somme, sur les suggestions, de 10 − rang (une paire
    suggérée des deux côtés et en tête compte plus). ask(q) → suggestions ; exception (blocage) : arrêt, paires déjà trouvées gardées."""
    table: dict[str, str] = {}
    for slug, m in sorted(models.items(), key=lambda x: -x[1].get("n", 0)):
        for a in aliases(m["name"]):
            table.setdefault(a, slug)                         # le modèle le plus fourni garde l'alias en cas de doublon
    found: dict[frozenset, dict] = {}
    order = sorted(models.items(), key=lambda x: (-x[1].get("n", 0), x[0]))[:MAX_QUERIES]
    for slug, m in order:
        q = query_name(m["name"])
        try:
            sugg = ask(f"{q} vs")
        except Exception as e:                                # blocage : on garde ce qui a été trouvé
            print(f"   suggestions interrompues ({str(e)[:120]})")
            break
        for rank, s in enumerate(sugg):
            parts = re.split(r"\s+vs\.?\s+", s.lower(), maxsplit=1)
            if len(parts) != 2 or nk(parts[0]) != nk(q):
                continue
            other = match(parts[1], q, table)
            if not other or other == slug:
                continue
            key = frozenset((slug, other))
            p = found.setdefault(key, {"a": slug, "b": other, "score": 0})
            p["score"] += 10 - min(rank, 9)
    return found


def merge(old: dict, found: dict[frozenset, dict], models: dict, today: str) -> dict:
    """Paires de la veille + nouvelles ; adresse figée à la première apparition ; retirées 30 jours après la dernière
    suggestion ou dès qu'un des deux modèles n'a plus de page ; MAX_DUELS au plus (les plus suggérées)."""
    by_pair = {frozenset((d["a"], d["b"])): (slug, d) for slug, d in (old or {}).items()}
    out = {}
    for key, p in found.items():
        slug, d = by_pair.pop(key, (f"{p['a']}-vs-{p['b']}", {"a": p["a"], "b": p["b"], "first": today}))
        out[slug] = {**d, "score": p["score"], "last": today}
    limit = (date.fromisoformat(today) - timedelta(days=KEEP_DAYS)).isoformat()
    for slug, d in by_pair.values():
        if d.get("last", today) >= limit:
            out[slug] = {**d, "score": 0}
    out = {s: d for s, d in out.items() if d["a"] in models and d["b"] in models}
    keep = sorted(out, key=lambda s: (-out[s]["score"], out[s]["first"], s))[:MAX_DUELS]
    return {s: out[s] for s in keep}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--market", default=None)
    args = ap.parse_args()
    today = date.today().isoformat()
    for m, (hl, gl) in MARKETS.items():
        if args.market and m != args.market:
            continue
        models = (cs.r2_get_json(f"pages/models/{m}/index.json") or {}).get("models", {})
        old = (cs.r2_get_json(f"pages/duels/{m}.json") or {}).get("duels", {})
        if len(models) < 2:
            continue

        def ask(q):
            time.sleep(PAUSE_S)
            return suggestions(q, hl, gl)
        try:
            found = pairs_from(models, ask)
        except Exception as e:                                # blocage ou format changé : paires de la veille gardées
            print(f"{m} : suggestions indisponibles ({str(e)[:120]}), paires de la veille gardées")
            found = {}
        duels = merge(old, found, models, today)
        print(f"{m} : {len(models)} modèles, {len(found)} paires suggérées, {len(duels)} pages")
        for s, d in list(duels.items())[:12]:
            print(f"   {s} ({d['score']})")
        if not args.dry_run:
            cs.r2_put_json(f"pages/duels/{m}.json", {"date": today, "duels": duels})


if __name__ == "__main__":
    main()
