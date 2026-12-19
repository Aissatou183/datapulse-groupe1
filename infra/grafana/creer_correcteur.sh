#!/usr/bin/env bash
# Crée (ou vérifie) le compte "correcteur" de Grafana, en lecture seule (rôle Viewer).
# À lancer une fois Grafana démarré : bash infra/grafana/creer_correcteur.sh
# Le mot de passe vient de CORRECTEUR_PASSWORD dans .env (jamais écrit dans le dépôt).
cd "$(dirname "$0")/../.." || exit 1
[ -f .env ] && { set -a; . ./.env; set +a; }
: "${GRAFANA_ADMIN_PASSWORD:?manquant dans .env}"
: "${CORRECTEUR_PASSWORD:?manquant dans .env}"

URL="http://127.0.0.1:3000"
code=$(curl -s -o /tmp/grafana_user.json -w '%{http_code}' -u "admin:${GRAFANA_ADMIN_PASSWORD}" \
  -H 'Content-Type: application/json' -X POST "$URL/api/admin/users" \
  -d "{\"name\":\"Correcteur\",\"email\":\"correcteur@example.org\",\"login\":\"correcteur\",\"password\":\"${CORRECTEUR_PASSWORD}\"}")

case "$code" in
  200) echo "Compte correcteur créé." ;;
  412) echo "Le compte correcteur existe déjà." ;;
  *)   echo "Échec (HTTP $code) :"; cat /tmp/grafana_user.json; exit 1 ;;
esac

# Garantit le rôle Viewer dans l'organisation principale
uid=$(curl -s -u "admin:${GRAFANA_ADMIN_PASSWORD}" "$URL/api/users/lookup?loginOrEmail=correcteur" | grep -o '"id":[0-9]*' | head -1 | grep -o '[0-9]*')
[ -n "$uid" ] || { echo "Échec : compte correcteur introuvable dans Grafana"; exit 1; }
code=$(curl -s -o /dev/null -w '%{http_code}' -u "admin:${GRAFANA_ADMIN_PASSWORD}" -H 'Content-Type: application/json' \
  -X PATCH "$URL/api/orgs/1/users/${uid}" -d '{"role":"Viewer"}')
[ "$code" = "200" ] || { echo "Échec du passage en Viewer (HTTP $code)"; exit 1; }
echo "Rôle Viewer (lecture seule) appliqué à l'utilisateur ${uid}."
