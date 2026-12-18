"""Génère .env à partir de .env.example avec des secrets aléatoires (portable Mac / Linux, sans sed)."""
import re
import secrets

text = open(".env.example").read()
text = re.sub(r"=change-me[^\n]*", lambda m: "=" + secrets.token_urlsafe(18), text)
text = re.sub(r"(?m)^MINIO_ROOT_USER=.*$", "MINIO_ROOT_USER=market", text)
text = re.sub(r"(?m)^DEMO_USER_PASSWORD=.*$", "DEMO_USER_PASSWORD=Demo-2026!", text)   # mot de passe de démo lisible, jamais utilisé hors démo
open(".env", "w").write(text)
