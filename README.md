# BusDirect sur Cloudflare – installation automatique

Worker : https://busdirectv2.zdhmch4gnb-2ab.workers.dev

## Mise en place

1. Remplace dans ton dépôt GitHub les fichiers `worker.js`, `refresh.js`, `api.js`, `auth.js`, `gtfs.js`, `rt.js`, `wrangler.toml`, ainsi que les dossiers `indexer/` et `.github/workflows/`, puis fais un commit. Cloudflare redéploie tout seul.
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

## Important depuis un iPhone

iOS n'envoie pas les dossiers dont le nom commence par un point, comme `.github`. Une copie du workflow est donc fournie sous le nom `workflow-busdirect-index.yml`. Sur GitHub, ouvre **Add file → Create new file**, nomme le fichier `.github/workflows/busdirect-index.yml` et colle son contenu.

## Indexation par GitHub Actions (forfait Workers gratuit)

Le forfait gratuit de Cloudflare ne laisse pas assez de calcul au Worker pour indexer les GTFS. C'est donc GitHub Actions qui télécharge et indexe les sources, puis range le résultat dans R2. Le Worker se contente de répondre à l'app.

1. **Clé d'accès R2** : dans Cloudflare, ouvre **R2 → Manage API tokens → Create API token**, avec la permission *Object Read & Write* sur le bucket `busdirect-gtfs`. Note l'*Access Key ID*, le *Secret Access Key* et ton *Account ID* (affiché sur la page R2).
2. **Secrets GitHub** : dans ton dépôt, ouvre **Settings → Secrets and variables → Actions → New repository secret** et ajoute `R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID` et `R2_SECRET_ACCESS_KEY`.
3. **Lancement** : le workflow « BusDirect – indexation GTFS » tourne chaque heure. Pour démarrer tout de suite : **Actions → BusDirect – indexation GTFS → Run workflow**.
4. **Facultatif, démarrage immédiat** : crée un *fine-grained token* GitHub avec la permission *Contents: Read and write* sur ton dépôt, et ajoute-le comme secret `GH_TOKEN` du Worker dans Cloudflare. Le Worker lancera alors le workflow dès que tu installes une source.

Avec le forfait Workers Paid, mets `INDEXER = "worker"` dans `wrangler.toml` pour indexer directement dans le Worker.

## Index des horaires (format 3)

Chaque requête de l'app ne lit que quelques petits fichiers dans R2, au lieu de l'index complet d'une source :

- `idx/<source>/meta.json` : informations générales (quelques Ko) ;
- `t/<dalle>.json` : arrêts et départs d'une zone d'environ 11 × 7 km ;
- `b/<n>.json` : 64 courses avec leurs arrêts (détail d'un trajet) ;
- `c/<mois>.json` : calendrier des services, en bits.

Les sources indexées dans un ancien format sont réindexées automatiquement au prochain passage de l'indexeur, sans nouveau téléchargement.


## Lectures groupées, rien par le Worker (2026-12-15)

**Aucune demande de l'app ne passe par le Worker** : l'adresse du compartiment public est en dur dans `index.html`, le calcul des trajets se fait dans le téléphone (`api.js`), et il n'y a plus aucun repli vers le Worker (ni `/public`, ni `/pubcfg`, ni `/search`, ni `/feeds`, ni API serveur). Le regroupement se fait par des **fichiers préfabriqués dans le compartiment public**, lus directement sur R2 :

1. **Démarrage groupé** — `pub/start.json` réunit en un seul fichier (gzip) tous les petits fichiers lus à l'ouverture : liste des sources, liste et fichiers de recherche d'arrêts, `meta.json` de chaque source, index des pays, manifestes adresses & lieux, couleurs Europe. Une seule demande au lieu d'une dizaine ; l'app sert ensuite ces fichiers depuis la mémoire. Il est réécrit par la même tâche de fond qui publiait déjà `pub/feeds.json` et `pub/search.json`, seulement quand quelque chose a changé. S'il n'existe pas encore, l'app lit chaque fichier directement sur R2 comme avant.
2. **Moteur combiné par période** — l'indexeur écrit en plus du fichier unique un fichier par période (`idx/<source>/o/<empreinte>.json`, annoncé dans `meta.rtPacks[].one`) qui concatène base + courses communes + calendrier + période. Le téléphone le télécharge en **une demande** au lieu de 4 lectures par plages, et le garde dans son cache (nom = empreinte). Le fichier unique reste en secours (ancien index, déploiement étalé). Contrepartie : base/communes/calendrier sont dupliqués dans chaque période sur R2 (écrits une seule fois, seulement si l'empreinte est nouvelle).
3. **Temps réel groupé** — `rt/all.pb` réunit toutes les copies GTFS-RT en un seul fichier, réécrit quand un flux change. L'app le lit directement sur R2 : **une demande par cycle** au lieu d'une par flux. Les copies individuelles `rt/<id>.pb` restent en secours.
4. **Adresses & lieux** — les manifestes sont dans le fichier de démarrage ; les moteurs géographiques (base + région par pays) restent des fichiers immuables directs, gardés dans le téléphone.

Résultat typique pour la visite de la capture (23 lectures) : **1 demande de démarrage + 1 demande moteur + les moteurs adresses non encore en cache + 1 demande temps réel par cycle**, toutes directes sur R2. Une seule demande pour toute la visite n'est pas possible sans télécharger d'un coup toutes les sources, tous les pays et un temps réel qui périme en 10 secondes.

Le Worker ne garde que ses tâches de fond actuelles (copie des flux temps réel, publication des listes, page Sources) : aucune demande de l'app ne lui arrive, donc la limite de 100 000 requêtes par jour n'est pas consommée par l'usage. Supprimer aussi ces tâches de fond demanderait de déplacer la copie temps réel (GitHub Actions : 5 minutes minimum, clés à y stocker) et l'administration des sources.

Déploiement, dans n'importe quel ordre (chaque regroupement s'active quand son producteur est à jour, sinon repli direct fichier par fichier) : `index.html` + `api.js` ensemble ; `worker.js` + `rtpoll.js` pour le démarrage et le temps réel groupés ; `gtfs.js` + réindexation pour le moteur combiné.

## Cache R2 à deux niveaux (2026-12-14, adapté le 2026-12-15)

1. **Téléphone (Cache Storage)** : les fichiers d'index immuables (`idx/.../o/<hash>.json`, moteur combiné compris) et les blocs géographiques immuables (`geo/.../o/<hash>.bin`) sont conservés localement. Le fichier de démarrage groupé et les listes/manifestes restent soumis à leur fenêtre de rafraîchissement locale (au moins 6 h, selon le réglage de conservation).
2. **Compartiment public** : les lectures de données (`idx/`, `geo/`, `rt/`, `pub/`) se font directement sur le compartiment public, sans passer par le Worker. L'index temps réel est aussi gardé 10 secondes en mémoire. La fréquence d'interrogation de chaque fournisseur suit le réglage global des sources (de 10 secondes à 24 heures).
3. **R2** : source de vérité, sollicitée quand le téléphone n'a pas de copie valide. L'adresse `r2.dev` limite le débit (d'où les nouvelles tentatives espacées côté app). La règle CORS du compartiment public doit autoriser l'origine de la page, sans quoi les lectures échouent avec une erreur visible.

Après déploiement, vérifier que les fichiers publics `idx/`, `geo/`, `rt/` et `pub/` sont bien présents dans le bucket lié au binding `PUB`. Le Worker doit être redéployé avec le `wrangler.toml` existant.


## Durée du cache persistant sur le téléphone
Le Cache Storage local (listes, manifestes, fichiers immuables et morceaux HTTP Range du fichier horaire unique) utilise maintenant exactement la durée du réglage Sources « Durée téléchargée par téléphone (morceau du fichier unique) ». La valeur est lue depuis `meta.rtb` (en jours) et mémorisée localement. À expiration, le téléphone recharge le fichier ; en cas d'échec réseau, l'ancienne copie reste disponible comme secours. La valeur minimale du réglage est de 2 jours.
