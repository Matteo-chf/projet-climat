# Climat européen 1950-2025 : un pipeline Big Data dans le cloud

[![Ouvrir l'extraction dans Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Matteo-chf/projet-climat/blob/main/notebooks/01_extraction.ipynb)

Projet de fin de module (M2 Data & IA). Question traitée : **comment le climat de grandes villes européennes
a-t-il évolué depuis 1950, et quelles villes se ressemblent par leur régime climatique ?**
Le projet construit un pipeline complet (extraction, traitement, visualisation, machine learning) autour de
**MongoDB Atlas** (offre gratuite), exécuté dans **Google Colab (Python)**, et en documente honnêtement les limites.

> **État au 30 novembre 2026** : 26 villes sur les 40 prévues sont en base (quota journalier de l'API atteint).
> Les étapes 1, 2 et 3 sont réalisées et vérifiées. Les passages marqués ⚠️ sont à compléter avant le rendu.

**Sommaire** : [1. Architecture](#1-architecture-et-workflow) · [2. Données](#2-données) ·
[3. Pipeline](#3-pipeline-étape-par-étape) · [4. Résultats](#4-résultats-au-30112026-26-villes) ·
[5. Limites](#5-limites-assumées-et-choix-darchitecture) · [6. Énergie](#6-sobriété-énergétique-codecarbon) ·
[7. Reproduire](#7-reproduire-le-projet) · [8. Structure](#8-structure-du-dépôt)

---

## 1. Architecture et workflow

```mermaid
flowchart LR
  API["Open-Meteo<br/>API Archive<br/>(CC BY 4.0)"] -->|requests| E["1 · Extraction<br/>Colab, Python"]
  E -->|écrit| RAW[("MongoDB Atlas<br/>raw_climate")]
  RAW -->|lit| T["2 · Traitement<br/>pandas + PySpark"]
  T -->|écrit| PROC[("MongoDB Atlas<br/>processed_climate_*")]
  PROC -->|lit| V["3 · Visualisation<br/>matplotlib, plotly"]
  PROC -->|lit| M["4 · Machine learning<br/>K-means + régression"]
  RAW -->|lit| M
  RAW -->|export gzip| B["5 · Sauvegarde et<br/>restauration"]
  B -->|restaure| TEST[("Base de test<br/>vérification SHA-256")]
```

| Étape | Outils | Entrée | Sortie |
|---|---|---|---|
| 1 · Extraction | Python, `requests`, `pandas` | API Open-Meteo | `raw_climate` |
| 2 · Traitement | `pandas` (nettoyage), `PySpark` (agrégats) | `raw_climate` | `processed_climate_annual`, `processed_climate_city`, `processed_climate_report` |
| 3 · Visualisation | `matplotlib`, `plotly` | `processed_climate_*` | `figures/` |
| 4 · Machine learning | `scikit-learn` | `processed_climate_city`, `raw_climate` | ⚠️ à compléter |
| 5 · Résilience | `pymongo`, `gzip`, `hashlib` | `raw_climate` | sauvegarde, restauration, empreinte |

**Nombre de nœuds** : cluster MongoDB Atlas gratuit (M0), **3 nœuds** (jeu de réplicas : 1 primaire, 2 secondaires),
une seule région. Neo4j Aura n'est pas utilisé : les données sont des documents ville-année, sans relations à parcourir.

![Nœuds du cluster Atlas](captures/atlas_noeuds.png)

**Choix techniques à retenir**
- **Un document par ville et par année** (et non par jour) : 76 documents par ville, volume réduit pour les 512 Mo.
- **PySpark en mode local, lu via un fichier Parquet** : volumétrie modeste (721 734 lignes journalières), donc pas de
  cluster Spark. Le connecteur Mongo-Spark n'est pas utilisé (jars et réseau fragiles sur Colab).
- **Collections `processed_*` remplacées à chaque exécution** : le traitement est idempotent et se relance quand
  de nouvelles villes arrivent. Les données brutes ne sont jamais modifiées.

---

## 2. Données

- **Source** : [Open-Meteo](https://open-meteo.com/), API Historical Weather (archive), **licence CC BY 4.0**.
  Les données viennent de réanalyses météorologiques (ERA5 / ERA5-Land, modèle « best match » d'Open-Meteo),
  pas de mesures de stations.
- **Périmètre** : 1950-01-01 à 2025-12-31 (76 années complètes, 2026 exclue car incomplète), pas de temps journalier.
- **Villes** : 40 prévues, **26 extraites** au 30/11/2026. Liste prévue dans `notebooks/01_extraction.ipynb`.
- **Variables conservées (minimisation)** : température maximale, minimale et moyenne à 2 m (°C), précipitations
  journalières cumulées (mm).
- **Modifications apportées** (exigence CC BY) : regroupement par ville-année, agrégation, calcul d'indicateurs.

Weather data by [Open-Meteo.com](https://open-meteo.com/). Contient des informations du service Copernicus sur le
changement climatique (C3S) traitées par Open-Meteo.

### Dictionnaire de données

**`raw_climate`** : un document par ville et par année (1 976 documents au 30/11/2026)

| Champ | Type | Description |
|---|---|---|
| `city`, `year` | texte, entier | Clé unique (index `city`, `year`) |
| `latitude`, `longitude`, `elevation` | réel | Coordonnées et altitude de la **maille** renvoyée par l'API (pas de la ville exacte) |
| `dates` | liste de 365 ou 366 textes | Jours de l'année (`AAAA-MM-JJ`) |
| `temperature_2m_max`, `temperature_2m_min`, `temperature_2m_mean` | listes de réels (°C) | Une valeur par jour |
| `precipitation_sum` | liste de réels (mm) | Une valeur par jour |
| `source` | texte | `open-meteo-archive` |

**`processed_climate_annual`** : un document par ville-année (1 976)

| Champ | Description |
|---|---|
| `city`, `year`, `expected_days` | Clé et nombre de jours attendu (365 ou 366) |
| `tmean`, `tmax`, `tmin` | Moyennes annuelles des températures (°C) |
| `tmax_abs`, `tmin_abs` | Extrêmes de l'année (°C) |
| `precip_total` | Cumul annuel des précipitations (mm) |
| `hot_days_30`, `frost_days`, `heavy_rain_days_20mm` | Jours avec tmax ≥ 30 °C, tmin < 0 °C, précipitations ≥ 20 mm |
| `n_valid_tmean`, `n_valid_precip`, `completeness_temp`, `completeness_precip` | Contrôle de complétude |
| `source_collection`, `processed_at`, `pipeline` | Traçabilité du traitement |

**`processed_climate_city`** : un document par ville (26), c'est la table d'entrée du machine learning

| Champ | Description |
|---|---|
| `tmean_mean` | Température moyenne sur la période (°C) |
| `trend_c_per_decade` | Pente des moindres carrés de la température annuelle (°C par décennie) |
| `t_1950_1980`, `t_1995_2025`, `delta_c_1995_2025_vs_1950_1980` | Moyennes de deux périodes et leur écart (°C) |
| `temp_amplitude_c` | Écart entre le mois le plus chaud et le plus froid de la climatologie (°C) |
| `precip_mean_year_mm`, `precip_std_year_mm`, `precip_amplitude_mm` | Précipitations annuelles moyennes, leur dispersion, amplitude mensuelle (mm) |
| `hot_days_30_mean`, `frost_days_mean` | Nombre moyen de jours chauds et de jours de gel par an |
| `latitude`, `longitude`, `elevation`, `n_years`, `year_min`, `year_max` | Position et couverture |

**`processed_climate_report`** : un document (`_id: "latest"`) avec le rapport qualité et les seuils utilisés.

---

## 3. Pipeline étape par étape

### Étape 1 : extraction (`notebooks/01_extraction.ipynb`)
- Une requête par ville, 76 ans de données, transformées en 76 documents ville-année puis insérées dans Atlas.
- **Gestion des limites de l'API** : l'erreur 429 est détectée et classée (quota par minute, par heure, par jour).
  Le code attend, puis reprend ; au quota journalier il s'arrête proprement et les villes déjà insérées sont conservées.
- **Reprise sans doublon** : une ville déjà en base est ignorée ; l'index unique `(city, year)` empêche tout doublon.
- Suivi énergétique avec CodeCarbon (voir section 6).

![Gestion des erreurs 429](captures/extraction_429.png)
![Arrêt propre au quota journalier](captures/extraction_quota_journalier.png)
![Exemple de document ville-année](captures/document_exemple.png)

### Étape 2 : traitement (`notebooks/02_traitement.ipynb`)
1. **Lecture** de `raw_climate` dans un tableau journalier pandas (721 734 lignes pour 26 villes).
2. **Contrôles qualité** (mesurés avant tout nettoyage) : listes de longueurs incohérentes, doublons ville-année et
   ville-date, années hors période, nombre de jours inattendu, valeurs manquantes, valeurs hors bornes physiques,
   `tmin` supérieure à `tmax`.
3. **Nettoyage** compté règle par règle : une valeur aberrante devient une valeur manquante, rien n'est inventé ni interpolé.
   Une année est gardée si au moins 95 % de ses jours sont valides, une ville si elle compte au moins 60 années valides.
4. **Agrégats avec PySpark** (par ville-année, puis par ville) : moyennes, cumuls, extrêmes, jours chauds et de gel,
   pente de tendance, amplitudes.
5. **Vérification croisée pandas / PySpark** : le script refuse d'écrire dans MongoDB si les deux moteurs divergent.
6. **Écriture idempotente** dans `processed_climate_*` et rapport qualité.

Résultat observé au 30/11/2026 : **aucun défaut détecté** (0 valeur manquante, 0 doublon, 0 valeur hors bornes).
C'est attendu pour une réanalyse, qui est une grille sans trou par construction. Les contrôles ont été testés sur
des données volontairement abîmées (doublon, 999 °C, `tmin` > `tmax`, liste tronquée) et détectent chaque défaut.
Écart maximal pandas / PySpark sur les moyennes annuelles : **2,5 × 10⁻¹⁴**.

![Rapport qualité avant nettoyage](captures/qualite_donnees_rapport.png)
![Nettoyage](captures/qualite_donnees_nettoyage.png)
![Lecture par Spark](captures/spark_lecture.png)
![Vérification croisée pandas / PySpark](captures/verification_croisee.png)
![Collections de la base climat_europe (interrogées depuis le notebook)](captures/collections_atlas.png)

### Étape 3 : visualisation (`notebooks/03_visualisation.ipynb`)
Lecture depuis MongoDB (`processed_climate_*`), quatre graphiques produits dans `figures/`. Les titres sont calculés
à partir des données. Une carte interactive (`figures/3_carte_rechauffement.html`) complète les images.

![Écart annuel](figures/1_ecart_annuel_europe.png)
![Tendance par ville](figures/2_tendance_par_ville.png)
![Carte](figures/3_carte_rechauffement.png)
![Jours chauds](figures/4_jours_chauds.png)

### Étape 4 : machine learning (`notebooks/04_machine_learning.ipynb`)
⚠️ **À compléter après exécution du notebook.** Prévu : **K-means** (regrouper les villes par régime climatique,
variables standardisées, nombre de groupes choisi par le score de silhouette) et une **régression** (⚠️ préciser la
cible et les variables). Pour chaque algorithme : paramètres, métrique, interprétation, limites.

### Étape 5 : sauvegarde et restauration (`notebooks/05_sauvegarde_restauration.ipynb`)
Export compressé de `raw_climate`, restauration dans une base de test séparée (`climat_europe_restore_test`), puis
vérification d'intégrité par **comptage de documents et empreinte SHA-256**. La base source n'est jamais modifiée.

⚠️ **Capture « INTÉGRITÉ OK » à ajouter** après exécution : `captures/integrite_ok.png`.

---

## 4. Résultats (au 30/11/2026, 26 villes)

| Mesure | Valeur |
|---|---|
| Écart moyen 1995-2025 par rapport à 1950-1980 | environ **+1,3 °C** |
| Tendance moyenne 1950-2025 | environ **+0,29 °C par décennie** |
| Réchauffement le plus rapide | Milan (+0,41 °C par décennie), puis Oslo (+0,40) |
| Réchauffement le plus lent | Dublin (+0,13), puis Brest (+0,14) |

Les villes atlantiques (Dublin, Brest), tempérées par l'océan, se réchauffent moins vite que les villes continentales
ou alpines de l'échantillon. ⚠️ Mettre à jour ces valeurs si les 40 villes sont extraites avant le rendu.

---

## 5. Limites assumées et choix d'architecture

Le projet tourne sur un cluster **MongoDB Atlas gratuit** (512 Mo, une seule région). Cette offre ne permet pas de
démontrer toutes les compétences d'une architecture Big Data cloud de production. Plutôt que de simuler ce qui est
impossible, cette section distingue ce qui a été **réalisé et vérifié**, ce qui est **impossible sur cette offre**
et ce qui serait **mis en place en production**.

**Ce que l'offre gratuite ne permet pas** (d'après la documentation Atlas) : test de basculement du nœud primaire
(failover) ; simulation de panne régionale ; extension automatique du stockage et mise à l'échelle automatique du
cluster ; réplication multi-régions.

| Exigence | Réalisé et vérifié dans ce projet | Limite du tier gratuit | En production |
|---|---|---|---|
| Haute disponibilité | Cluster réparti sur 3 nœuds (jeu de réplicas), capture `captures/atlas_noeuds.png` | Une seule région, pas de test de failover | Nœuds sur plusieurs régions, test de failover planifié |
| Reprise après sinistre | Export compressé, restauration dans une base de test, vérification d'intégrité (comptage + SHA-256), notebook 05. ⚠️ Sauvegarde quotidienne Atlas : à confirmer si activée | Sauvegarde Atlas native en option payante, non activée ; pas de restauration à un instant précis, pas de test de panne régionale | Sauvegardes continues, plan de reprise testé régulièrement, objectifs de perte de données et de durée d'interruption définis |
| Adaptation à la charge | Pipeline idempotent (reprise sans doublon) ; détection des limites de l'API (erreurs 429 par minute et par heure), attente et reprise automatiques ; logs dans `captures/` | Pas d'auto-scaling du cluster | Auto-scaling du calcul et du stockage, instances à tarif réduit pour le batch |
| Contrôle d'accès (IAM) | Utilisateur dédié `climat_user`, privilège `readWrite` limité aux bases `climat_europe` et `climat_europe_restore_test` (accès à une autre base refusé, vérifié : `OperationFailure`) ; secrets stockés hors du code (Secrets Colab), identifiants jamais versionnés | Liste d'accès réseau ouverte (`0.0.0.0/0`) car Colab n'a pas d'IP fixe. Le projet Atlas contient aussi 3 comptes `atlasAdmin`, non utilisés par ce pipeline | Droits limités par base et par collection, liste d'IP restreinte ou connexion privée, authentification multifacteur, suppression des comptes administrateurs inutilisés |
| Gouvernance des données | Champ `source` dans chaque document, champs de traçabilité (`processed_at`, `pipeline`) dans les collections traitées, licence CC BY 4.0 et dictionnaire de données dans ce README, 4 variables seulement stockées (minimisation) | Pas de catalogue de données géré | Catalogue de données (type Glue Data Catalog ou Purview), politique de rétention et de classification formalisée |
| Conformité (ISO/IEC 27018) | Les données sont des réanalyses météorologiques **non personnelles** : la norme, dédiée à la protection des données personnelles dans le cloud, ne s'applique donc pas ici | n/a | Chiffrement, masquage et tokenisation si des données personnelles étaient intégrées |
| FinOps / sobriété | Mesure de l'énergie avec CodeCarbon à chaque étape, taille des collections suivie sur les 512 Mo (52,2 Mo utilisés), stockage par ville-année plutôt que par jour | Quotas fixes, pas de facturation à l'usage | Suivi de la facture, politique de cycle de vie des données, alertes de budget |

![Utilisateurs Atlas et droits](captures/atlas_utilisateurs.png)
![Liste d'accès réseau](captures/atlas_reseau.png)

**Choix assumé** : aucun basculement ni aucune montée en charge n'a été simulé. Les éléments ci-dessus décrivent
uniquement ce qui a été réellement observé.

**Remarques méthodologiques sur les données**
- Réanalyses, pas des mesures de stations. Le modèle par défaut d'Open-Meteo (« best match ») combine IFS HRES, ERA5
  et ERA5-Land selon la période : une série strictement homogène demanderait de fixer le modèle dans la requête
  (amélioration possible).
- Chaque ville correspond à une maille de plusieurs kilomètres : l'effet d'îlot de chaleur urbain n'est pas capté et
  l'altitude est celle de la maille.
- La moyenne sur les villes est une moyenne simple d'un échantillon, pas une moyenne continentale.
- 2026 est exclue car incomplète. L'échantillon de villes (26 sur 40 prévues) est limité par le quota de l'API gratuite.

---

## 6. Sobriété énergétique (CodeCarbon)

Mesures de l'énergie et des émissions estimées, une par étape (fichiers dans `energie/`) :

| Étape | Durée | Énergie | Émissions estimées |
|---|---|---|---|
| Extraction, jour 1 (13/11) | 304 s | 0,0034 kWh | 0,19 g CO₂e |
| Extraction, jour 2 (30/11) | 1 349 s | 0,0041 kWh | 0,17 g CO₂e |
| Traitement | 132 s | ⚠️ voir `energie/emissions_traitement.csv` | 0,020 g CO₂e |
| Visualisation | ⚠️ | ⚠️ | ⚠️ |

Ces valeurs sont des **ordres de grandeur** : CodeCarbon est configuré avec l'intensité carbone du réseau français
(`FRA`) par hypothèse, car la localisation du centre de calcul de Colab n'est pas connue.
Le cloud gratuit a aussi un coût caché non mesuré ici (stockage, réseau, serveurs Atlas).

---

## 7. Reproduire le projet

1. Créer un cluster **MongoDB Atlas gratuit (M0)** et un utilisateur dédié avec le privilège `readWrite` sur les seules bases `climat_europe` et
   `climat_europe_restore_test`.
2. Dans chaque notebook Colab : icône clé (**Secrets**), ajouter `MONGO_URI` (chaîne de connexion Atlas) et activer
   l'accès au notebook. **Ne jamais écrire l'URI dans le code.**
3. Exécuter dans l'ordre : `01_extraction` (plusieurs sessions possibles à cause des quotas, la reprise est automatique),
   `02_traitement`, puis `03_visualisation` et `04_machine_learning`, puis `05_sauvegarde_restauration`.
4. Dépendances installées par la première cellule de chaque notebook (`pymongo`, `pandas`, `pyspark`, `plotly`,
   `scikit-learn`, `codecarbon`).

## 8. Structure du dépôt

```
projet-climat/
├── README.md
├── .gitignore
├── notebooks/            # un notebook Colab par étape, avec leurs sorties
│   ├── 01_extraction.ipynb
│   ├── 02_traitement.ipynb
│   ├── 03_visualisation.ipynb
│   ├── 04_machine_learning.ipynb
│   └── 05_sauvegarde_restauration.ipynb
├── figures/              # graphiques produits par l'étape 3
├── captures/             # captures d'écran (Atlas, logs, vérifications)
└── energie/              # fichiers CodeCarbon (emissions_*.csv)
```

## 9. Licence et crédits

Code : ⚠️ choisir une licence (par exemple MIT). Données : Open-Meteo, **CC BY 4.0**, indiquées comme modifiées
(agrégées). Réanalyses : ERA5 et ERA5-Land (ECMWF / Copernicus Climate Change Service).
