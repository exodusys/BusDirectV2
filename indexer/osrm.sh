#!/usr/bin/env bash
# Prépare et démarre deux serveurs OSRM locaux (routes pour les bus, voies ferrées pour trains et trams)
# usage : osrm.sh <CC> <nom-geofabrik> <port-route> <port-rail>
set -euo pipefail
CC=$1; NAME=$2; PCAR=$3; PRAIL=$4; PBF=${5:-}; PFREE=${6:-$((PCAR+2))}
D=/tmp/osrm-$CC; IMG=ghcr.io/project-osrm/osrm-backend:v5.27.1
mkdir -p "$D/car" "$D/rail" "$D/free"
[ -n "$PBF" ] && [ -f "$PBF" ] && [ ! -f "$D/map.osm.pbf" ] && ln -f "$PBF" "$D/map.osm.pbf" 2>/dev/null || cp "$PBF" "$D/map.osm.pbf" 2>/dev/null || true
[ -f "$D/map.osm.pbf" ] || curl -sSfL --retry 3 -o "$D/map.osm.pbf" "https://download.geofabrik.de/europe/$NAME-latest.osm.pbf"
# v488 : gros pays (France) — osrm-extract sur l'extrait complet (bâtiments,
# adresses, POI : 21 M d'éléments) sature les 16 Go du runner malgré la série
# v487, tué SIGTERM exit 143 pendant « Parse ways and nodes ». On filtre
# d'abord les seules voies utiles aux profils (routes, rails, téléphériques,
# ferries, restrictions), nœuds référencés gardés (jamais -R) : l'extraction
# ne voit plus qu'une fraction du fichier.
SZ0=$(stat -c%s "$D/map.osm.pbf" 2>/dev/null || echo 0)
SRC="$D/map.osm.pbf"
# v502 : seuil 600 Mo -> 50 Mo. La Suisse (550 Mo) extrayait 3 profils OSRM sur
# l'extrait complet (bâtiments/adresses/POI parsés 3 fois pour rien). Le filtre
# garde tout ce que les profils lisent : voies, rails, téléphériques, ferries,
# restrictions, barrières et quais (nœuds référencés gardés avec leurs tags,
# jamais -R) ; même filtre déjà utilisé pour les gros pays depuis v488.
# v505 : extrait voies déjà filtré par geo.mjs (partagé tracés + marche), ne pas refiltrer
case "$PBF" in *-routes.osm.pbf) echo "OSRM $CC : extrait voies partagé ($SZ0 octets), filtrage déjà fait" ;; *)
if [ "$SZ0" -gt 50000000 ] && command -v osmium >/dev/null 2>&1; then
  if osmium tags-filter -o "$D/map-routes.osm.pbf" --overwrite "$D/map.osm.pbf" \
      nwr/highway nwr/railway nwr/aerialway nwr/route=ferry nwr/barrier \
      nwr/man_made=pier nwr/public_transport=platform \
      r/type=restriction r/type=route 2>/dev/null && [ -s "$D/map-routes.osm.pbf" ]; then
    SRC="$D/map-routes.osm.pbf"; echo "OSRM $CC : extrait filtré voies seules ($(stat -c%s "$SRC") octets contre $SZ0)"
  else echo "OSRM $CC : filtrage voies impossible, extrait complet utilisé" >&2; fi
fi
;; esac
ln -f "$SRC" "$D/car/map.osm.pbf"; ln -f "$SRC" "$D/rail/map.osm.pbf"; ln -f "$SRC" "$D/free/map.osm.pbf"
cp "$(dirname "$0")/rail.lua" "$D/rail/rail.lua"
# profil « bus » : profil voiture d'OSRM + voies réservées aux bus (access=bus/psv, highway=busway, sens unique levé pour les bus)
docker image inspect "$IMG" >/dev/null 2>&1 || docker pull -q "$IMG" >/dev/null
docker run --rm -v "$D/car:/out" "$IMG" sh -c 'rm -rf /out/prof && cp -r /opt /out/prof && chmod -R a+rwX /out/prof'
B="$D/car/prof/car.lua"; CARP=/data/prof/bus.lua; cp "$(dirname "$0")/bus.lua" "$D/car/prof/bus.lua"
if [ -f "$B" ]; then
sed -i "s/access_tag_whitelist = Set {/access_tag_whitelist = Set { 'psv', 'bus',/" "$B"
sed -i "s/access_tags_hierarchy = Sequence {/access_tags_hierarchy = Sequence { 'bus', 'psv',/" "$B"
sed -i "s/restrictions = Sequence {/restrictions = Sequence { 'bus', 'psv',/" "$B"
sed -i "0,/motorway *= *90,/s//busway = 30, motorway = 90,/" "$B"
if grep -q "'bus', 'psv'" "$B"; then echo "profil bus prêt"; else echo "ERREUR : profil bus impossible à préparer" >&2; exit 1; fi
else echo "ERREUR : profil bus introuvable" >&2; exit 1; fi
docker image inspect "$IMG" >/dev/null 2>&1 || docker pull -q "$IMG" >/dev/null
# v489 : gros extrait = extraction OSRM à 2 fils (chaque fil duplique des
# tampons de parsing ; à 4 fils la France saturait encore le runner).
# v515 : tous pays — le profil bus refusé code 1 (France 27.12, DE idem dans
# l'index publié : shapes/walk à 0) venait d'une extraction trop lourde pour
# le runner (Node garde la collecte, extrait complet + voies + 3 graphes sur
# le disque). Fils selon la taille de l'extrait voies réellement parsé :
# 1 fil au-delà de 600 Mo, 2 au-delà de 250 Mo. Le nouvel essai n'est plus
# identique : il repart à 1 fil, graphe partiel nettoyé.
SRCSZ=$(stat -c%s "$SRC" 2>/dev/null || echo 0)
THR=4; [ "$SRCSZ" -gt 250000000 ] && THR=2; [ "$SRCSZ" -gt 600000000 ] && THR=1
echo "OSRM $CC : extraction $THR fil(s), extrait voies $SRCSZ octets"
df -h /tmp 2>/dev/null | tail -1 || true; free -m 2>/dev/null | head -2 || true
build() { # $1 dossier, $2 profil, $3 option d'environnement, $4 fils
  [ -f "$D/$1/map.osrm.mldgr" ] && return 0
  local log="$D/$1-build.log"; : > "$log"
  { docker run --rm ${3:+-e "$3"} -v "$D/$1:/data" "$IMG" osrm-extract -t "${4:-$THR}" -p "$2" /data/map.osm.pbf &&
    docker run --rm -v "$D/$1:/data" "$IMG" osrm-partition /data/map.osrm &&
    docker run --rm -v "$D/$1:/data" "$IMG" osrm-customize /data/map.osrm; } 2>&1 | tee -a "$log"
  [ "${PIPESTATUS[0]}" = 0 ]
}
# v450 : un échec transitoire (docker, mémoire, petit extrait) est retenté une fois, graphe partiel nettoyé.
build_retry() { # $1 dossier, $2 profil, $3 option d'environnement, $4 libellé
  if build "$1" "$2" "${3:-}"; then return 0; fi
  echo "OSRM $CC : profil $4 en échec, nouvel essai à 1 fil après nettoyage du graphe partiel" >&2
  tail -5 "$D/$1-build.log" 2>/dev/null | sed 's/^/ERREUR OSRM : /' >&2 || true
  rm -f "$D/$1"/map.osrm "$D/$1"/map.osrm.* 2>/dev/null || true
  sleep 2
  if build "$1" "$2" "${3:-}" 1; then return 0; fi
  tail -5 "$D/$1-build.log" 2>/dev/null | sed 's/^/ERREUR OSRM : /' >&2 || true
  return 1
}
# copie « libre » du profil bus : sens uniques ignorés (pour repérer les voies de bus à contresens absentes d'OpenStreetMap)
rm -rf "$D/free/prof" && cp -r "$D/car/prof" "$D/free/prof"
# v425 : les 3 profils (bus, libre, rail) se construisent en parallèle au lieu d'en série
# (extract+partition+customize chacun) ; gros extraits en série pour la mémoire du runner
# v487 : seuil abaissé 1,5 Go -> 600 Mo. Run #623 (25.12) tué SIGTERM (exit 143)
# pendant « Parse ways and nodes » : 3 osrm-extract en parallèle + marche osmium
# + Node (tas 12 Go) dépassaient la mémoire du runner GitHub (16 Go).
# v450 : bus essentiel ; libre et rail optionnels. Un petit pays sans voies ferrées (Andorre,
# Malte, Chypre, Islande...) ne doit pas perdre ses tracés bus parce que le graphe rail est vide.
SZ=$SRCSZ
rm -f "$D/free.unavailable" "$D/rail.unavailable"
# v515 : série dès 250 Mo de voies (avant : 600 Mo de l'extrait complet, seuil
# faussé depuis l'extrait voies partagé v505) ; profil libre (repli optionnel,
# un graphe complet de plus sur le disque) sauté au-delà de 600 Mo de voies.
if [ "$SZ" -gt 250000000 ]; then
  CAR_OK=0; build_retry car "$CARP" "" bus || CAR_OK=$?
  if [ "$SZ" -gt 600000000 ]; then FREE_OK=1; echo "OSRM $CC : profil libre sauté (gros pays, disque/mémoire), tracés bus sans repli libre" >&2
  else FREE_OK=0; build_retry free /data/prof/bus.lua BD_FREE=1 libre || FREE_OK=$?; fi
  RAIL_OK=0; build_retry rail /data/rail.lua "" rail || RAIL_OK=$?
else
  build_retry car "$CARP" "" bus & P1=$!
  build_retry free /data/prof/bus.lua BD_FREE=1 libre & P2=$!
  build_retry rail /data/rail.lua "" rail & P3=$!
  CAR_OK=0; FREE_OK=0; RAIL_OK=0
  wait $P1 || CAR_OK=$?; wait $P2 || FREE_OK=$?; wait $P3 || RAIL_OK=$?
fi
[ "$CAR_OK" = 0 ] || { echo "ERREUR : profil bus refusé par OSRM après nouvel essai" >&2; exit 1; }
[ "$FREE_OK" = 0 ] || { echo "OSRM $CC : profil libre indisponible après nouvel essai, tracés bus sans repli libre" >&2; touch "$D/free.unavailable"; }
[ "$RAIL_OK" = 0 ] || { echo "OSRM $CC : profil rail indisponible après nouvel essai (aucune voie ferrée dans l'extrait ?), tracés bus seuls" >&2; touch "$D/rail.unavailable"; }
docker rm -f "osrm-car-$CC" "osrm-rail-$CC" "osrm-free-$CC" >/dev/null 2>&1 || true
docker run -d --name "osrm-car-$CC" -p "$PCAR:5000" -v "$D/car:/data" "$IMG" osrm-routed --algorithm mld --threads "$(nproc)" --max-viaroute-size 2000 /data/map.osrm >/dev/null || { echo "ERREUR : serveur OSRM bus impossible à démarrer" >&2; exit 1; }
[ -f "$D/rail.unavailable" ] || docker run -d --name "osrm-rail-$CC" -p "$PRAIL:5000" -v "$D/rail:/data" "$IMG" osrm-routed --algorithm mld --threads "$(nproc)" --max-viaroute-size 2000 /data/map.osrm >/dev/null || { echo "OSRM $CC : serveur rail impossible à démarrer, tracés bus seuls" >&2; touch "$D/rail.unavailable"; }
[ -f "$D/free.unavailable" ] || docker run -d --name "osrm-free-$CC" -p "$PFREE:5000" -v "$D/free:/data" "$IMG" osrm-routed --algorithm mld --threads "$(nproc)" --max-viaroute-size 2000 /data/map.osrm >/dev/null || { echo "OSRM $CC : serveur libre impossible à démarrer, tracés bus sans repli libre" >&2; touch "$D/free.unavailable"; }
# Santé : conteneur mort = échec immédiat (avant : 120 s d'attente par port, puis « prêt » quand même).
check_server() { # $1 nom conteneur, $2 port, $3 libellé
  for i in $(seq 120); do
    [ "$(docker inspect -f '{{.State.Running}}' "$1" 2>/dev/null || echo false)" = "true" ] || { echo "OSRM $CC : serveur $3 arrêté au démarrage" >&2; docker logs --tail 20 "$1" >&2 2>/dev/null || true; return 1; }
    c=$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:$2/route/v1/driving/7.0,46.0;7.001,46.001" || true)
    [ "$c" != "000" ] && return 0; sleep 1
  done
  echo "OSRM $CC : serveur $3 sans réponse après 120 s" >&2; return 1
}
# v502 : contrôles de santé des 3 serveurs en parallèle
check_server "osrm-car-$CC" "$PCAR" bus & HC=$!
HR=""; HF=""
if [ ! -f "$D/rail.unavailable" ]; then check_server "osrm-rail-$CC" "$PRAIL" rail & HR=$!; fi
if [ ! -f "$D/free.unavailable" ]; then check_server "osrm-free-$CC" "$PFREE" libre & HF=$!; fi
wait $HC || exit 1
[ -z "$HR" ] || wait $HR || touch "$D/rail.unavailable"
[ -z "$HF" ] || wait $HF || touch "$D/free.unavailable"
echo "OSRM $CC prêt (bus :$PCAR$([ -f "$D/rail.unavailable" ] && echo ', rail indisponible' || echo ", rail :$PRAIL")$([ -f "$D/free.unavailable" ] && echo ', libre indisponible'))"
