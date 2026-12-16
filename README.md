# BusDirect sans Worker — R2 + GitHub Actions

Il n'y a **plus de Worker Cloudflare du tout** : ni pour l'app, ni en arrière-plan.

- **App** (`index.html` + `api.js`) : lit les données directement sur le compartiment R2 public, calcule les trajets dans le téléphone.
- **GitHub Actions** : indexation GTFS (chaque heure), adresses & lieux (chaque semaine), copie des flux temps réel + publication des listes + ménage (toutes les 5 minutes, minimum GitHub).
- **Page Sources** (`sources.html` + `admin.js`) : parle directement à R2 avec des requêtes signées (clés saisies dans les réglages, gardées sur l'appareil) et déclenche les workflows GitHub avec un jeton GitHub.
- **R2** : compartiment privé `busdirect-gtfs` (configuration `cfg/`, GTFS `gtfs/`) et compartiment public `busdirect-public` (`idx/`, `geo/`, `rt/`, `pub/`, lus par l'app).

## Migration depuis la version avec Worker

1. Remplace les fichiers du dépôt par ceux de ce zip, **supprime `worker.js` et `wrangler.toml` du dépôt**, puis commit. Vérifie que les deux workflows existent dans `.github/workflows/` : `busdirect-index.yml` et `busdirect-rt.yml` (depuis un iPhone, les dossiers commençant par un point ne partent pas : crée-les à la main sur GitHub, *Add file → Create new file*, en collant le contenu de `workflow-busdirect-index.yml` dans `.github/workflows/busdirect-index.yml` et celui de `workflow-busdirect-rt.yml` dans `.github/workflows/busdirect-rt.yml`).
2. **Secrets GitHub** (Settings → Secrets and variables → Actions) : `R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY` (déjà là si l'indexation tournait). La clé R2 doit avoir *Object Read & Write* sur **les deux** compartiments. Variable du dépôt : `R2_PUBLIC_BUCKET` = `busdirect-public`.
3. **Règle CORS des deux compartiments R2** (Cloudflare → R2 → compartiment → Settings → CORS policy) : autoriser l'origine de la page Sources (et de l'app pour le public), méthodes `GET, PUT, DELETE, HEAD`, en-têtes `Authorization, Content-Type, x-amz-*`, en-têtes exposés `ETag, Content-Length`. Sans cela, la page Sources ne peut pas écrire dans R2 depuis le navigateur.
4. Ouvre `sources.html`, onglet Catalogues → Réglages : saisis le compte R2, la clé et le secret R2 (les mêmes que les secrets GitHub), le dépôt GitHub et un jeton GitHub *fine-grained* avec la permission **Actions : Read and write** sur ce dépôt. Enregistre.
5. Lance une fois **Actions → BusDirect – temps réel → Run workflow** et **BusDirect – indexation GTFS → Run workflow** pour vérifier, puis supprime le Worker dans Cloudflare (Workers & Pages → busdirectv2 → Settings → Delete). Rien ne l'appelle plus.

## Temps réel : cadence

Le workflow temps réel tourne **toutes les 5 minutes** (minimum GitHub, avec des retards possibles aux heures chargées). Les réglages d'intervalle inférieurs à 5 minutes sont donc ramenés à ~5 minutes en pratique. Si le dépôt est **public** (minutes Actions illimitées), crée la variable du dépôt `RT_LOOP_SECONDS` = `270` : chaque exécution boucle alors des relevés toutes les 30 secondes pendant 4 min 30, ce qui rétablit un temps réel à 30 secondes presque en continu. Sur un dépôt privé, ne mets pas cette variable (minutes facturées).

Les clés API des fournisseurs (temps réel ou GTFS) restent dans la configuration privée `cfg/feeds` de R2, lue par GitHub Actions ; elles ne sont jamais publiées (`pub/feeds.json` et `pub/start.json` les excluent). Le test d'une clé depuis la page Sources peut échouer à cause du CORS du fournisseur : la clé est alors enregistrée quand même et vérifiée au prochain relevé GitHub, qui signale l'erreur dans l'onglet Installées.

## Lectures groupées, tout en direct sur R2

Le compartiment public ne sert qu'un objet par demande : le regroupement se fait par des **fichiers préfabriqués** :

1. **Démarrage groupé** — gardé par le téléphone pendant la « durée téléchargée par téléphone » choisie dans Sources, `pub/start.json` réunit listes des sources, recherche d'arrêts, `meta.json` de chaque source, index des pays, manifestes adresses & lieux et couleurs Europe. **1 demande** à l'ouverture au lieu d'une dizaine. Republié par GitHub Actions (et par la page Sources après un changement) seulement quand quelque chose a changé ; absent, l'app lit chaque fichier directement.
2. **Moteur combiné par période** — l'indexeur écrit un fichier par période (base + courses communes + calendrier + période), annoncé dans `meta.rtPacks[].one`. **1 demande** au lieu de 4 lectures par plages, gardée dans le cache du téléphone. Le fichier unique reste en secours. Contrepartie : base/communes/calendrier dupliqués dans chaque période sur R2. Les index publiés avant ce fichier sont rattrapés automatiquement à chaque publication, par GitHub Actions comme par la page Sources (`combineEngines` dans `publish.js`) : pas de réindexation à lancer.
3. **Temps réel groupé** — `rt/all.pb` réunit toutes les copies GTFS-RT, réécrit quand un flux change. **1 demande par cycle** au lieu d'une par flux ; les copies individuelles restent en secours.
4. **Adresses & lieux** — manifestes dans le fichier de démarrage ; moteurs géographiques immuables directs, gardés dans le téléphone.

Résultat typique : **1 démarrage + 1 moteur + 1 temps réel par cycle**, tout en direct sur R2, **0 demande Worker** (le compteur de Paramètres → Données ne montre plus que R2). À l'ouverture, seul le moteur des **parcours des dalles** est préchargé (aucune dalle = aucun moteur) ; les autres sources ne sont téléchargées qu'à la demande d'un calcul qui les concerne.

## Cache téléphone

Fichiers immuables (`idx/.../o/<hash>.json`, moteur combiné compris, `geo/.../o/<hash>.bin`) gardés dans le Cache Storage ; fichier de démarrage, listes et manifestes soumis à la fenêtre de rafraîchissement locale (réglage Sources « Durée téléchargée par téléphone », minimum 2 jours, lue depuis `meta.rtb`). À expiration, relecture directe sur R2 ; en cas d'échec réseau, l'ancienne copie reste disponible.

## Consommation (facultatif)

L'onglet Consommation de la page Sources lit `pub/usage.json`, publié par le workflow temps réel si l'identifiant de compte Cloudflare et un jeton *Account Analytics : Read* sont enregistrés dans cet onglet (ou en secrets GitHub `CF_ACCOUNT_ID` + `CF_ANALYTICS_TOKEN`). Sans Worker, seules les opérations R2 comptent.

## Nettoyage R2

Après chaque indexation (GTFS comme adresses), tout fichier R2 qui n'est plus référencé est
supprimé : anciens morceaux de moteur, index de sources retirées, pays décochés, copies temps
réel de flux retirés, fichiers inconnus. Sont gardés la configuration, les GTFS installés,
l'index courant et l'étalement en cours, les pays annoncés et les listes publiques. Si une
référence (`meta.json`, manifeste) est illisible, son périmètre n'est pas touché.

## Limites

- Une correspondance au maximum, y compris entre deux fichiers GTFS différents.
- Marche à pied estimée à vol d'oiseau +30 %.
- La détection du véhicule (« Où suis-je ? ») ne renvoie rien.
- Certains catalogues/probes de la page Sources sont lus directement depuis le navigateur : un fournisseur qui refuse le CORS peut y échouer (l'installation par adresse et l'indexation GitHub, elles, ne sont pas concernées).

## Licence CC BY 4.0

Elle impose d'afficher la source et la licence. Chaque trajet porte le champ `source`, et la liste publique des sources renvoie `attribution`.
