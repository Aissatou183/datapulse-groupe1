#!/usr/bin/env bash
# verify.sh - état de la plateforme DataPulse (Groupe 1, T2), cible : moins de 2 minutes.
# Usage : ./verify.sh              affiche le rapport
#         ./verify.sh --publish    l'affiche et l'écrit aussi dans infra/proxy/status/verify.txt
#                                  (servi par Caddy sur https://status.<domaine>/verify.txt)
# Sous Windows : à lancer depuis Git Bash ou WSL.

cd "$(dirname "$0")" || exit 1
export MSYS_NO_PATHCONV=1            # Git Bash ne doit pas réécrire les chemins /opt/...
[ -f .env ] && { set -a; . ./.env; set +a; }

KO=0
ok()      { echo "  [OK] $*"; }
ko()      { echo "  [KO] $*"; KO=$((KO+1)); }
section() { echo; echo "== $* =="; }

# fraicheur <index> <champ_temps> <seuil_secondes>
fraicheur() {
  local idx=$1 champ=$2 seuil=$3 r n t age
  r=$(curl -s -m 10 -u "elastic:${ELASTIC_PASSWORD}" -H 'Content-Type: application/json' \
      "http://127.0.0.1:9200/${idx}/_search" \
      -d "{\"size\":0,\"track_total_hits\":true,\"aggs\":{\"m\":{\"max\":{\"field\":\"${champ}\"}}}}")
  n=$(echo "$r" | grep -o '"total":{"value":[0-9]*' | grep -o '[0-9]*$')
  t=$(echo "$r" | grep -o '"value_as_string":"[^"]*"' | cut -d'"' -f4)
  if [ -z "$t" ]; then ko "$idx : index vide ou illisible"; return; fi
  age=$(( $(date +%s) - $(date -d "$t" +%s) ))
  [ "$age" -lt 0 ] && age=$(( -age ))
  if [ "$age" -le "$seuil" ]; then ok "$idx : ${n} docs, dernier ${champ}=${t} (écart ${age}s, seuil ${seuil}s)"
  else ko "$idx : ${n} docs, dernier ${champ}=${t} (écart ${age}s > seuil ${seuil}s)"; fi
}

# non_vide <index> : un index batch doit exister et contenir des documents
non_vide() {
  local n
  n=$(curl -s -m 10 -u "elastic:${ELASTIC_PASSWORD}" "http://127.0.0.1:9200/$1/_count" | grep -o '"count":[0-9]*' | grep -o '[0-9]*$')
  if [ -n "$n" ] && [ "$n" -gt 0 ]; then ok "$1 : ${n} docs (batch)"; else ko "$1 : index vide ou illisible"; fi
}

main() {
  local debut; debut=$(date +%s)
  echo "DataPulse verify.sh - $(date -u +%Y-%m-%dT%H:%M:%SZ)"

  # Comptage Iceberg en arriere-plan (objectif : moins de 2 minutes)
  local zf; zf=$(mktemp)
  docker compose exec -T spark-master bash -c 'cat > /tmp/zones.py' <<'PY'
from pyspark.sql import SparkSession
s = SparkSession.builder.getOrCreate()
for ns in ["bronze", "silver", "gold"]:
    try:
        tabs = [r.tableName for r in s.sql("SHOW TABLES IN lake." + ns).collect()]
    except Exception:
        print("ZONE %s ILLISIBLE" % ns); continue
    if not tabs:
        print("ZONE %s VIDE" % ns)
    for t in tabs:
        r = s.sql("SELECT summary['total-records'] AS n FROM lake.%s.%s.snapshots ORDER BY committed_at DESC LIMIT 1" % (ns, t)).collect()
        n = int(r[0]["n"]) if r and r[0]["n"] is not None else 0
        print("ZONE %s %s %d" % (ns, t, n))
PY
  timeout 100 docker compose exec -T spark-master /opt/spark/bin/spark-submit \
      --master 'local[1]' --driver-memory 512m --conf spark.ui.enabled=false /tmp/zones.py 2>/dev/null </dev/null | grep '^ZONE' > "$zf" &
  local pid_z=$!

  section "1. Services Docker"
  local attendus="namenode datanode kafka kafdrop spark-master spark-worker spark-streaming producteur postgres airflow elasticsearch grafana"
  case ",${COMPOSE_PROFILES:-}," in *,public,*) attendus="$attendus caddy cloudflared";; esac
  local actifs; actifs=$(docker compose ps --status running --format '{{.Service}}' 2>/dev/null)
  for s in $attendus; do
    echo "$actifs" | grep -qx "$s" && ok "$s" || ko "$s arrêté"
  done

  section "2. Kafka (offsets de fin cumulés et dernier message d'une partition)"
  for t in capteurs-parcelles previsions-meteo; do
    local offs total p part off msg
    offs=$(timeout 30 docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh \
           --bootstrap-server kafka:19092 --topic "$t" --time -1 2>/dev/null | tr -d '\r')
    total=$(echo "$offs" | awk -F: '{s+=$3} END{print s+0}')
    p=$(echo "$offs" | awk -F: '$3>0{print $2":"$3; exit}')
    if [ -z "$p" ]; then ko "$t : aucun message"; continue; fi
    part=${p%%:*}; off=${p##*:}
    msg=$(timeout 30 docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
          --bootstrap-server kafka:19092 --topic "$t" --partition "$part" --offset $((off-1)) \
          --max-messages 1 --timeout-ms 8000 2>/dev/null | tr -d '\r' | head -c 300)
    ok "$t : ${total} messages produits au total"
    echo "       dernier message (partition ${part}) : ${msg}"
  done

  section "3. Lignes par zone Iceberg (catalogue lake)"
  wait "$pid_z"; local z; z=$(cat "$zf"); rm -f "$zf"
  if [ -z "$z" ]; then ko "impossible de lire le catalogue Iceberg"; else
    echo "$z" | while read -r _ zone table n; do
      case "$table" in ILLISIBLE|VIDE) echo "  [KO] zone $zone : $table";; *) printf '  [OK] %-7s %-40s %s lignes\n' "$zone" "$table" "$n";; esac
    done
    echo "$z" | grep -qE 'ILLISIBLE|VIDE' && KO=$((KO+1))
  fi

  section "4. Airflow (dernier run par DAG)"
  local runs; runs=$(docker compose exec -T postgres psql -U postgres -d airflow -At -F ' | ' -c \
    "SELECT dag_id, state, COALESCE(to_char(end_date,'YYYY-MM-DD HH24:MI:SS'),'en cours') FROM (SELECT DISTINCT ON (dag_id) * FROM dag_run ORDER BY dag_id, start_date DESC) d ORDER BY dag_id;" 2>/dev/null | tr -d '\r')
  if [ -z "$runs" ]; then ko "aucun run Airflow trouvé"; else
    echo "$runs" | while IFS= read -r l; do echo "  $l"; done
    echo "$runs" | grep -q '| failed |' && ko "au moins un dernier run en échec" || ok "aucun dernier run en échec"
  fi

  section "5. Fraîcheur de la restitution (Elasticsearch)"
  fraicheur datapulse-temperature-1h  debut         4200
  fraicheur datapulse-humidite-region debut         1200
  fraicheur datapulse-parcelles       debut         1200
  fraicheur datapulse-ecart-temperature heure_prevue 4500
  fraicheur datapulse-pluie-hivernage collecte      1800

  non_vide datapulse-batch-temperature-mensuelle
  non_vide datapulse-batch-pluie-hivernage
  non_vide datapulse-batch-forte-chaleur

  section "6. Grafana et accès public"
  [ "$(curl -s -m 8 -o /dev/null -w '%{http_code}' http://127.0.0.1:3000/api/health)" = "200" ] && ok "Grafana répond (local)" || ko "Grafana ne répond pas"
  if [ -n "${DOMAINE:-}" ]; then
    code=$(curl -s -m 10 "https://dashboard.${DOMAINE}/api/health" | grep -c '"database"' || true)
    [ "$code" = "1" ] && ok "https://dashboard.${DOMAINE} répond comme Grafana" || ko "https://dashboard.${DOMAINE} ne répond pas comme Grafana"
  fi

  echo
  echo "Durée : $(( $(date +%s) - debut )) s - anomalies : ${KO}"
  [ "$KO" -eq 0 ] && echo "RÉSULTAT : PLATEFORME OK" || echo "RÉSULTAT : ${KO} POINT(S) À CORRIGER"
  [ "$KO" -eq 0 ]
}

if [ "${1:-}" = "--publish" ]; then
  mkdir -p infra/proxy/status
  main | tee infra/proxy/status/verify.txt
  exit "${PIPESTATUS[0]}"
fi
main
