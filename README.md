# BusDirect sur Cloudflare (sans Transitous)

L'app parle uniquement à ton Worker Cloudflare. Celui-ci calcule les horaires et les trajets à partir des fichiers GTFS et GTFS-RT que tu choisis dans `sources.html`.

## Fichiers

- `index.html` : l'app. `API` pointe vers `<worker>/api`.
- `sources.html` : choix des sources européennes (CC BY 4.0 par défaut) et synchronisation.
- `worker.js` : stockage dans R2, cron nocturne, routes `/feeds`, `/gtfs`, `/rt`, `/api`.
- `gtfs.js` : lit les zip GTFS dans R2 et construit un index (arrêts, départs par zone, courses).
- `api.js` : répond dans le format attendu par l'app (`plan`, `stoptimes`, `trip`, `map/stops`, `geocode`, `reverse-geocode`).
- `rt.js` : décodeur GTFS-Realtime (retards, suppressions).

## Déploiement

```bash
npm i -g wrangler
wrangler login
wrangler r2 bucket create busdirect-gtfs
wrangler kv namespace create CFG      # copie l'id dans wrangler.toml
wrangler secret put ADMIN_TOKEN
wrangler deploy
```

1. Dans `index.html`, remplace `busdirect-gtfs.REMPLACE.workers.dev` par l'URL de ton Worker. Tu peux aussi définir `localStorage.bd_cf_worker`.
2. Ouvre `sources.html`, renseigne l'URL du Worker et le jeton, coche les sources puis clique sur « Mettre à jour sur Cloudflare ».
3. Le Worker télécharge et indexe chaque source, puis recommence chaque nuit si le fichier a changé.

## Limites de cette version légère

- **Correspondances** : une au maximum, y compris entre deux fichiers GTFS différents (par exemple un bus régional puis un train). Le changement se fait au même arrêt ou à moins de 200 m (avec 2 min minimum et 45 min d'attente au plus). Une correspondance n'est pas proposée si un trajet direct fait mieux.
- **Rayon de marche** : environ 1 km au départ et à l'arrivée.
- **Marche à pied** : estimée à vol d'oiseau +30 %, sans tracé réel des rues.
- **« Où suis-je ? »** : la détection du véhicule dans lequel tu te trouves (`map/trips`) ne renvoie rien.
- **Forfait** : il faut Workers Paid (5 $/mois) pour la limite CPU.
- **Gros flux** : un flux national comme les CFF ou la SNCF peut dépasser la mémoire d'un Worker (128 Mo). Préfère des flux régionaux, ou indexe les gros flux ailleurs (par exemple avec GitHub Actions).
- **Adresses** : la recherche passe par Nominatim (OpenStreetMap), avec un cache de 24 h.
- **Flux RT protégés** : ajoute un champ `headers` (par exemple `{"Authorization":"..."}`) à la source dans la configuration.

## Licence CC BY 4.0

Elle impose d'afficher la source et la licence. Chaque trajet porte le champ `source`, et `/feeds` renvoie `attribution`.
