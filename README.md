# BusDirect sur Cloudflare – installation automatique

Worker : https://busdirectv2.zdhmch4gnb-2ab.workers.dev

## Mise en place

1. Remplace dans ton dépôt GitHub les fichiers `worker.js`, `api.js`, `auth.js`, `gtfs.js`, `rt.js` et `wrangler.toml`, puis fais un commit. Cloudflare redéploie tout seul.
2. Mets `index.html` et `sources.html` sur ton hébergement (GitHub Pages, par exemple).
3. Ouvre `sources.html`, charge un catalogue, coche des sources et clique sur « Mettre à jour sur Cloudflare ».

Rien d'autre à configurer :
- La configuration est rangée dans le bucket R2 `busdirect-gtfs` : aucun espace KV à créer.
- Le jeton d'administration est créé par `sources.html` et enregistré par le Worker à la première synchronisation. Pour le changer : supprime l'objet `cfg/admin_token` dans R2, ou définis un secret `ADMIN_TOKEN`.
- L'URL du Worker est déjà inscrite dans `index.html` et `sources.html`.

## Limites

- Une correspondance au maximum, y compris entre deux fichiers GTFS différents.
- Marche à pied estimée à vol d'oiseau +30 %.
- La détection du véhicule (« Où suis-je ? ») ne renvoie rien.
- Les gros flux nationaux demandent le forfait Workers Paid : décommente `[limits]` dans `wrangler.toml`.

## Licence CC BY 4.0

Elle impose d'afficher la source et la licence. Chaque trajet porte le champ `source`, et `/feeds` renvoie `attribution`.
