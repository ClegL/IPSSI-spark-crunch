# Crunch — Wikipédia FR

TP Spark — analyse des pages vues de Wikipédia en français le 1er novembre 2026.

## Prérequis

- Docker Desktop avec Docker Compose
- Python 3 sur la machine hôte pour le téléchargement

## Exécution

Depuis la racine du dépôt, télécharger les 24 fichiers horaires :

```powershell
python telecharger.py 20261101
```

Démarrer le master et les deux workers :

```powershell
docker compose up -d spark-master spark-worker-1 spark-worker-2
docker compose ps
```

Vérifier la présence des deux workers dans l’interface du master : http://localhost:8080.

Soumettre le job au cluster :

```powershell
docker exec crunch-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /work/jobs/pages_fr.py 20261101
```

Arrêter le cluster après exécution :

```powershell
docker compose down
```

## Traitement

Le programme utilise l’API RDD. Seuls les projets `fr` et `fr.m` sont conservés ; la page `-` et les titres contenant `:` sont exclus. Les vues sont agrégées par titre exact avec `reduceByKey`, puis le RDD obtenu est persisté en mémoire et sur disque pour les quatre calculs :

- Q1 : nombre de titres distincts (`count`).
- Q2 : somme des vues (`values`, `sum`).
- Q3 : dix titres les plus vus (`takeOrdered`).
- Q4 : somme des vues par nombre de mots du titre (`map`, `reduceByKey`).

Le programme contrôle que la somme des groupes de Q4 correspond au total Q2. Le classement Q3 peut être comparé à [Wikimedia Topviews](https://pageviews.wmcloud.org/topviews/) (projet `fr.wikipedia.org`, date du 1er novembre 2026). Des écarts sont possibles en raison des filtres supplémentaires de Topviews.

L’image Docker Spark 3.5.1 avec Python est utilisée pour le driver et les workers. Les données téléchargées ne sont pas versionnées.

## Résultats — 1er novembre 2026

Exécution du 14 décembre 2026 sur Spark Standalone 3.5.1 : 24 fichiers horaires, deux workers, quatre cœurs alloués, 1 Gio par executor (deux executors). Le master affiche le statut `FINISHED` et une durée de 48 secondes.

### Q1 et Q2

| Indicateur | Résultat |
|---|---:|
| Pages distinctes | 1 208 051 |
| Vues totales | 17 403 080 |

### Q3 — Top 10 et comparaison Wikimedia

Référence : [Wikimedia Topviews, Wikipédia FR, 1er novembre 2026, toutes plateformes](https://pageviews.wmcloud.org/topviews/?project=fr.wikipedia.org&platform=all-access&date=2026-11-01). Les valeurs de référence ont été relevées le 14 décembre 2026.

| Rang Spark | Article | Vues Spark | Rang Topviews | Vues Topviews | Écart relatif |
|---:|---|---:|---:|---:|---:|
| 1 | `Florence_Arthaud` | 371 289 | 1 | 377 391 | -1.62 % |
| 2 | `Olivier_de_Kersauson` | 57 441 | 2 | 58 982 | -2.61 % |
| 3 | `Vianney` | 40 305 | 3 | 40 488 | -0.45 % |
| 4 | `Flo_(film)` | 37 461 | 4 | 38 121 | -1.73 % |
| 5 | `Gabby_Williams` | 33 661 | 7 | 34 035 | -1.10 % |
| 6 | `Route_du_Rhum` | 33 596 | 6 | 34 468 | -2.53 % |
| 7 | `Laurent_Bourgnon` | 32 463 | 5 | 35 461 | -8.45 % |
| 8 | `Rebecca_(film,_1940)` | 31 640 | 8 | 32 250 | -1.89 % |
| 9 | `Christine_Lagarde` | 25 547 | 9 | 25 449 | +0.39 % |
| 10 | `Stéphane_Caillard` | 24 647 | 10 | 25 324 | -2.67 % |

Les dix articles correspondent à ceux de Topviews et huit positions sont identiques. Les totaux du Top 10 sont de 688 050 vues pour Spark et de 701 969 pour Topviews, soit un écart relatif de -1,98 % par rapport à Topviews. Des différences de périmètre et de filtrage peuvent expliquer les écarts ; leur origine précise n’a pas été vérifiée. Le traitement conserve les règles de filtrage de l’énoncé.

### Q4 — Vues par nombre de mots du titre

| Nombre de mots | Total des vues |
|---:|---:|
| 1 | 2 601 470 |
| 2 | 9 365 850 |
| 3 | 2 649 563 |
| 4 | 1 270 839 |
| 5 | 770 307 |
| 6 | 336 671 |
| 7 | 194 321 |
| 8 | 86 121 |
| 9 | 73 708 |
| 10 | 24 422 |
| 11 | 16 481 |
| 12 | 5 888 |
| 13 | 3 612 |
| 14 | 1 817 |
| 15 | 834 |
| 16 | 450 |
| 17 | 354 |
| 18 | 99 |
| 19 | 63 |
| 20 | 34 |
| 21 | 26 |
| 22 | 20 |
| 23 | 20 |
| 24 | 5 |
| 25 | 4 |
| 26 | 68 |
| 27 | 19 |
| 29 | 6 |
| 30 | 2 |
| 31 | 1 |
| 32 | 2 |
| 33 | 2 |
| 36 | 1 |
| **Total** | **17 403 080** |

Les titres de deux mots représentent environ 53,82 % des vues. La somme des groupes de Q4 correspond exactement au total Q2 (17 403 080) : contrôle de cohérence réussi.

### Preuve d'exécution

![Spark Master : application terminée en 48 secondes](docs/spark-execution.png)
