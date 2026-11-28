"""
settings.py — Accès du relevé et des scripts de suivi (charge .env.local en local ; secrets GitHub en CI)
"""

import gzip
import io
import os
import urllib.request
import urllib.response
from pathlib import Path

ROOT = Path(__file__).parent
for _env in (ROOT / ".env.local", ROOT / ".env"):
    if _env.exists():
        for _line in _env.read_text(encoding="utf-8").splitlines():
            _line = _line.strip()
            if _line and not _line.startswith("#") and "=" in _line:
                _k, _, _v = _line.partition("=")
                os.environ.setdefault(_k.strip(), _v.strip())

# Supabase
SUPABASE_URL: str = os.environ.get("NEXT_PUBLIC_SUPABASE_URL", "")
SUPABASE_KEY: str = os.environ.get("SUPABASE_SERVICE_ROLE_KEY", "")

# Awin
AWIN_API_TOKEN: str = os.environ.get("AWIN_API_TOKEN", "")
AWIN_PUBLISHER_ID: str = os.environ.get("AWIN_PUBLISHER_ID", "")
AWIN_PRODUCTDATA_KEY: str = os.environ.get("AWIN_PRODUCTDATA_KEY", "") or AWIN_API_TOKEN

# Google AI (classement des produits en rayons)
GOOGLE_AI_API_KEY: str = os.environ.get("GOOGLE_AI_API_KEY", "")

# Cloudflare R2
R2_ACCOUNT_ID: str = os.environ.get("R2_ACCOUNT_ID", "")
R2_ACCESS_KEY_ID: str = os.environ.get("R2_ACCESS_KEY_ID", "")
R2_SECRET_ACCESS_KEY: str = os.environ.get("R2_SECRET_ACCESS_KEY", "")
R2_BUCKET_NAME: str = os.environ.get("R2_BUCKET_NAME", "")


# Réponses de Supabase compressées (28/11) : la quantité de données sortant de Supabase est plafonnée à 5 Go par mois
# (offre gratuite, quota dépassé en novembre). Le relevé relisait chaque nuit tout l'index sans compression : 680 octets
# par ligne, ~110 Mo par nuit ; compressé, 7 fois moins. urllib ne compresse pas de lui-même : ce gestionnaire, installé
# pour tous les scripts (ils importent settings), demande gzip à Supabase et décompresse la réponse, erreurs comprises.
class _GzipSupabase(urllib.request.BaseHandler):
    handler_order = 400                      # avant HTTPErrorProcessor : les erreurs aussi sont décompressées

    def https_request(self, req):
        if req.host.endswith(".supabase.co") and not req.has_header("Accept-encoding"):
            req.add_unredirected_header("Accept-Encoding", "gzip")
        return req

    def https_response(self, req, resp):
        if (resp.headers.get("Content-Encoding") or "").lower() == "gzip":
            data = gzip.decompress(resp.read())
            del resp.headers["Content-Encoding"]
            del resp.headers["Content-Length"]
            out = urllib.response.addinfourl(io.BytesIO(data), resp.headers, resp.url, resp.code)
            out.msg = resp.msg
            return out
        return resp


urllib.request.install_opener(urllib.request.build_opener(_GzipSupabase()))
