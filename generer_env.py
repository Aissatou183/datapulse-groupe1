"""Crée le fichier .env avec des mots de passe aléatoires (sans écraser un .env existant)."""
import base64, os, secrets, sys
from pathlib import Path

ici = Path(__file__).parent
cible = ici / ".env"
if cible.exists():
    sys.exit(".env existe déjà : rien n'a été modifié.")
A_LAISSER_VIDE = {"DOMAINE=", "CLOUDFLARE_TUNNEL_TOKEN="}
lignes = []
for ligne in (ici / ".env.example").read_text(encoding="utf-8").splitlines():
    if ligne.endswith("=") and not ligne.startswith("#") and ligne not in A_LAISSER_VIDE:
        if ligne == "AIRFLOW_FERNET_KEY=":
            ligne += base64.urlsafe_b64encode(os.urandom(32)).decode()
        else:
            ligne += secrets.token_hex(16)
    lignes.append(ligne)
cible.write_text("\n".join(lignes) + "\n", encoding="utf-8", newline="\n")
print(".env créé.")
