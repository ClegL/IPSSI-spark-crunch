"""Analyse RDD des pages vues de Wikipédia FR sur une journée (UTC)."""

import argparse
from datetime import datetime
from operator import add
from pathlib import Path


def parse_line(line):
    """Retourne (titre, vues) pour une ligne admissible, sinon None."""
    fields = line.split()
    if not fields or fields[0] not in ("fr", "fr.m"):
        return None
    if len(fields) != 4:
        raise ValueError(f"Ligne française invalide : {line!r}")

    _, title, views, _ = fields
    if title == "-" or ":" in title:
        return None

    views = int(views)
    if views < 0:
        raise ValueError(f"Nombre de vues négatif : {line!r}")
    return title, views


def input_path(day):
    """Vérifie que les 24 fichiers horaires sont présents avant le calcul."""
    if len(day) != 8 or not day.isdigit():
        raise ValueError("La date doit être au format AAAAMMJJ.")
    datetime.strptime(day, "%Y%m%d")
    folder = Path("/work/data/pageviews") / day
    files = [folder / f"pageviews-{day}-{hour:02d}0000.gz" for hour in range(24)]
    missing = [p.name for p in files if not p.is_file() or p.stat().st_size == 0]
    if missing:
        raise FileNotFoundError("Fichiers manquants ou vides : " + ", ".join(missing))
    return ",".join(str(p) for p in files)


def main():
    from pyspark import SparkConf, SparkContext, StorageLevel

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("day", help="Date au format AAAAMMJJ")
    args = parser.parse_args()
    path = input_path(args.day)

    conf = (
        SparkConf()
        .setAppName(f"Crunch-Wikipedia-FR-{args.day}")
        .setMaster("spark://spark-master:7077")
    )

    sc = SparkContext(conf=conf)
    articles = None
    try:
        if not sc.master.startswith("spark://"):
            raise RuntimeError("Soumettre le job au master Spark standalone.")
        sc.setLogLevel("WARN")

        # Un seul agrégat partagé : desktop + mobile + toutes les heures.
        articles = (
            sc.textFile(path)
            .map(parse_line)
            .filter(lambda item: item is not None)
            .reduceByKey(add)
            .persist(StorageLevel.MEMORY_AND_DISK)
        )

        sc.setJobGroup("Q1", "Nombre de pages distinctes")
        q1 = articles.count()

        sc.setJobGroup("Q2", "Nombre total de vues")
        q2 = articles.values().sum()

        sc.setJobGroup("Q3", "Top 10 des articles")
        # En cas d'égalité, classement alphabétique du titre exact.
        q3 = articles.takeOrdered(10, key=lambda item: (-item[1], item[0]))

        sc.setJobGroup("Q4", "Vues par nombre de mots")
        q4 = sorted(
            articles.map(lambda item: (len(item[0].split("_")), item[1]))
            .reduceByKey(add)
            .collect()
        )

        # Toutes les vues de Q2 doivent être réparties dans Q4.
        if sum(views for _, views in q4) != q2:
            raise RuntimeError("Incohérence : somme Q4 différente de Q2.")

        print(f"\n=== Wikipédia FR — {args.day} ===")
        print(f"Q1 - Pages distinctes : {q1}")
        print(f"Q2 - Vues totales : {q2}")
        print("Q3 - Top 10 des articles :")
        for rank, (title, views) in enumerate(q3, start=1):
            print(f"  {rank:2d}. {title} : {views}")
        print("Q4 - Vues par nombre de mots :")
        for words, views in q4:
            print(f"  {words} mot(s) : {views}")
        print("Contrôle Q2 = somme(Q4) : OK")
    finally:
        if articles is not None:
            articles.unpersist()
        sc.stop()


if __name__ == "__main__":
    main()
