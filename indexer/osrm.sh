#!/usr/bin/env bash
# Prépare et démarre deux serveurs OSRM locaux (routes pour les bus, voies ferrées pour trains et trams)
# usage : osrm.sh <CC> <nom-geofabrik> <port-route> <port-rail>
set -euo pipefail
CC=$1; NAME=$2; PCAR=$3; PRAIL=$4; PBF=${5:-}
D=/tmp/osrm-$CC; IMG=ghcr.io/project-osrm/osrm-backend:v5.27.1
mkdir -p "$D/car" "$D/rail"
[ -n "$PBF" ] && [ -f "$PBF" ] && [ ! -f "$D/map.osm.pbf" ] && ln -f "$PBF" "$D/map.osm.pbf" 2>/dev/null || cp "$PBF" "$D/map.osm.pbf" 2>/dev/null || true
[ -f "$D/map.osm.pbf" ] || curl -sSfL --retry 3 -o "$D/map.osm.pbf" "https://download.geofabrik.de/europe/$NAME-latest.osm.pbf"
ln -f "$D/map.osm.pbf" "$D/car/map.osm.pbf"; ln -f "$D/map.osm.pbf" "$D/rail/map.osm.pbf"
cp "$(dirname "$0")/rail.lua" "$D/rail/rail.lua"
# profil « bus » : profil voiture d'OSRM + voies réservées aux bus (access=bus/psv, highway=busway, sens unique levé pour les bus)
docker image inspect "$IMG" >/dev/null 2>&1 || docker pull -q "$IMG" >/dev/null
docker run --rm -v "$D/car:/out" "$IMG" sh -c 'rm -rf /out/prof && cp -r /opt /out/prof && chmod -R a+rwX /out/prof' || true
B="$D/car/prof/car.lua"; CARP=/data/prof/car.lua
if [ -f "$B" ]; then
sed -i "s/access_tag_whitelist = Set {/access_tag_whitelist = Set { 'psv', 'bus',/" "$B" || true
sed -i "s/access_tags_hierarchy = Sequence {/access_tags_hierarchy = Sequence { 'bus', 'psv',/" "$B" || true
sed -i "s/restrictions = Sequence {/restrictions = Sequence { 'bus', 'psv',/" "$B" || true
sed -i "0,/motorway *= *90,/s//busway = 30, motorway = 90,/" "$B" || true
if grep -q "'bus', 'psv'" "$B"; then echo "profil bus prêt"; else CARP=/opt/car.lua; echo "profil bus impossible : profil voiture utilisé"; fi
else CARP=/opt/car.lua; echo "profil bus indisponible : profil voiture utilisé"; fi
docker image inspect "$IMG" >/dev/null 2>&1 || docker pull -q "$IMG" >/dev/null
build() { # $1 dossier, $2 profil
  [ -f "$D/$1/map.osrm.mldgr" ] && return 0
  docker run --rm -v "$D/$1:/data" "$IMG" osrm-extract -p "$2" /data/map.osm.pbf &&
  docker run --rm -v "$D/$1:/data" "$IMG" osrm-partition /data/map.osrm &&
  docker run --rm -v "$D/$1:/data" "$IMG" osrm-customize /data/map.osrm
}
build car "$CARP" || { echo "profil bus refusé par OSRM : profil voiture utilisé"; docker run --rm -v "$D/car:/data" "$IMG" sh -c 'rm -f /data/map.osrm*'; build car /opt/car.lua; }
build rail /data/rail.lua
docker rm -f "osrm-car-$CC" "osrm-rail-$CC" >/dev/null 2>&1 || true
docker run -d --name "osrm-car-$CC" -p "$PCAR:5000" -v "$D/car:/data" "$IMG" osrm-routed --algorithm mld --threads "$(nproc)" --max-viaroute-size 2000 /data/map.osrm >/dev/null
docker run -d --name "osrm-rail-$CC" -p "$PRAIL:5000" -v "$D/rail:/data" "$IMG" osrm-routed --algorithm mld --threads "$(nproc)" --max-viaroute-size 2000 /data/map.osrm >/dev/null
for p in "$PCAR" "$PRAIL"; do
  for i in $(seq 120); do
    c=$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:$p/route/v1/driving/7.0,46.0;7.001,46.001" || true)
    [ "$c" != "000" ] && break; sleep 1
  done
done
echo "OSRM $CC prêt (routes :$PCAR, rail :$PRAIL)"
