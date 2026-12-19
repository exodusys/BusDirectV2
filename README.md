# BusDirect — R2 + Worker temps réel + GitHub Actions

- **App** (`index.html` + `api.js`) : lit les données directement sur le compartiment R2 public, calcule les trajets dans le téléphone. À l'ouverture, seul le moteur des **parcours des dalles** est préchargé (aucune dalle = aucun moteur), et seul le fichier temps réel du pays de ces parcours est téléchargé.
- **Worker** (`worker.js` + `wrangler.toml`) : relève les flux temps réel GTFS-RT et écrit chaque copie dans R2 (`rt/<id>.pb`), seulement si le contenu a changé. Le téléphone lit ensuite R2 en direct, sans passer par le Worker. Le réveil du Worker suit le réglage Sources « Temps réel (GTFS-RT) » : quand ce réglage change, le job « cron » du workflow d'indexation met à jour le cron Cloudflare (secret GitHub `CF_API_TOKEN`, permission *Workers Scripts : Edit* ; sans lui, régler le cron à la main dans Cloudflare → Worker → Settings → Triggers).
- **GitHub Actions** (un seul workflow, `workflow-busdirect-index.yml`, quatre jobs exclusifs) : indexation GTFS (vérification chaque heure, selon le réglage Sources « Mise à jour des sources installées » et la validité du moteur), adresses & lieux (chaque semaine), consommation (uniquement quand on appuie sur **Actualiser** dans l'écran Consommation de Sources), cron du Worker (uniquement quand le réglage temps réel change).
- **Page Sources** (`sources.html` + `admin.js`) : parle directement à R2 avec des requêtes signées (clés saisies dans les réglages, gardées sur l'appareil) et déclenche les jobs GitHub avec un jeton GitHub (*fine-grained*, **Actions : Read and write**).
- **R2** : compartiment privé `busdirect-gtfs` (configuration `cfg/`, GTFS `gtfs/`) et compartiment public `busdirect-public` (`idx/`, `geo/`, `rt/`, `pub/`, lus par l'app).

## Installation

1. Déploie les fichiers du zip dans le dépôt. Le workflow doit exister dans `.github/workflows/` (depuis un iPhone, les dossiers commençant par un point ne partent pas : crée-le à la main sur GitHub, *Add file → Create new file*, en collant le contenu de `workflow-busdirect-index.yml`).
2. **Secrets GitHub** (Settings → Secrets and variables → Actions) : `R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY` (clé R2 *Object Read & Write* sur **les deux** compartiments), `CF_ACCOUNT_ID`, `CF_ANALYTICS_TOKEN` (consommation) et `CF_API_TOKEN` (cron du Worker). Variable du dépôt : `R2_PUBLIC_BUCKET` = `busdirect-public`.
3. **Worker Cloudflare** : crée le Worker `busdirectv2` depuis ce dépôt ou lance `wrangler deploy` ; les liaisons R2 (`BUCKET` = `busdirect-gtfs`, `PUBLIC` = `busdirect-public`) et le cron sont dans `wrangler.toml`.
4. **Règle CORS des deux compartiments R2** (Cloudflare → R2 → compartiment → Settings → CORS policy) : autoriser l'origine de la page Sources, méthodes `GET, PUT, DELETE, HEAD`, en-têtes `Authorization, Content-Type, Cache-Control, Range, x-amz-*`, en-têtes exposés `ETag, Content-Length, Content-Range`. Sans cela, la page Sources ne peut pas écrire dans R2 depuis le navigateur.
5. Ouvre `sources.html`, onglet Catalogues → Réglages : saisis le compte R2, la clé et le secret R2, le dépôt GitHub et le jeton GitHub. Enregistre, puis sauvegarde le réglage temps réel une fois pour aligner le cron du Worker.

## Temps réel

Le Worker se réveille selon le réglage Sources « Temps réel (GTFS-RT) » et relève chaque flux installé ; le téléphone relit le fichier de son pays au même rythme, au démarrage puis à chaque intervalle, et affiche toujours la dernière copie connue quel que soit son âge. Paramètres → Données → « Temps réel téléchargés » liste les fichiers avec la date des données et l'historique des anciens fichiers vus par le téléphone.

Les clés API des fournisseurs restent dans la configuration privée `cfg/feeds` de R2 ; elles ne sont jamais publiées (`pub/feeds.json` et `pub/start.json` les excluent). Le test d'une clé depuis la page Sources peut échouer à cause du CORS du fournisseur : la clé est alors enregistrée quand même et vérifiée au prochain relevé du Worker.

## Lectures groupées, tout en direct sur R2

Le compartiment public ne sert qu'un objet par demande : le regroupement se fait par des **fichiers préfabriqués** :

1. **Démarrage groupé** — gardé par le téléphone pendant la « durée téléchargée par téléphone » choisie dans Sources, `pub/start.json` réunit listes des sources, recherche d'arrêts, `meta.json` de chaque source, index des pays, manifestes adresses & lieux et couleurs Europe. **1 demande** à l'ouverture au lieu d'une dizaine. Republié seulement quand quelque chose a changé ; absent, l'app lit chaque fichier directement.
2. **Moteur combiné par période** — l'indexeur écrit un fichier par période (base + courses communes + calendrier + période), annoncé dans `meta.rtPacks[].one`. **1 demande** au lieu de 4 lectures par plages, gardée dans le cache du téléphone. Les index publiés avant ce fichier sont rattrapés automatiquement à chaque publication (`combineEngines` dans `publish.js`).
3. **Temps réel** — un fichier par flux (`rt/<id>.pb`) ; le téléphone ne télécharge que celui du pays de ses parcours enregistrés.
4. **Adresses & lieux** — manifestes dans le fichier de démarrage ; moteurs géographiques immuables directs, gardés dans le téléphone.

Résultat typique : **1 démarrage + 1 moteur + 1 temps réel par cycle**, tout en direct sur R2.

## Cache téléphone

Fichiers immuables (`idx/.../o/<hash>.json`, moteur combiné compris, `geo/.../o/<hash>.bin`) gardés dans le Cache Storage ; fichier de démarrage, listes et manifestes soumis à la fenêtre de rafraîchissement locale (réglage Sources « Durée téléchargée par téléphone », lue depuis `meta.rtb`). À expiration, relecture directe sur R2 ; en cas d'échec réseau, l'ancienne copie reste disponible.

## Consommation

L'écran Consommation de la page Sources affiche les derniers chiffres publiés (`pub/usage.json`) sans rien déclencher. **Actualiser** lance le job « consommation » du workflow d'indexation, qui régénère les chiffres (l'API Cloudflare refuse les appels navigateur) ; une barre de progression suit, puis les nouveaux chiffres s'affichent automatiquement. Aucune opération de consommation en arrière-plan.

## Nettoyage R2

Après chaque indexation (GTFS comme adresses), tout fichier R2 qui n'est plus référencé est supprimé : anciens morceaux de moteur, index de sources retirées, pays décochés, copies temps réel de flux retirés, fichiers inconnus. Sont gardés la configuration, les GTFS installés, l'index courant et l'étalement en cours, les pays annoncés et les listes publiques. Si une référence (`meta.json`, manifeste) est illisible, son périmètre n'est pas touché.

## Limites

- Une correspondance au maximum, y compris entre deux fichiers GTFS différents.
- Marche à pied estimée à vol d'oiseau +30 %.
- La détection du véhicule (« Où suis-je ? ») ne renvoie rien.
- Certains catalogues/probes de la page Sources sont lus directement depuis le navigateur : un fournisseur qui refuse le CORS peut y échouer (l'installation par adresse et l'indexation GitHub, elles, ne sont pas concernées).

## Licence CC BY 4.0

Elle impose d'afficher la source et la licence. Chaque trajet porte le champ `source`, et la liste publique des sources renvoie `attribution`.
