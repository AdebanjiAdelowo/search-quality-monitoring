"""Rank ESCI judged candidates with deterministic lexical scorers."""

import math
import re
from collections import Counter

import duckdb
import numpy as np

GAINS = {"E": 3, "S": 2, "C": 1, "I": 0}
LANGUAGE = {"us": "en", "es": "es", "jp": "ja"}


def tokens(text):
    return re.findall(r"[a-z0-9]+|[^\W\x00-\x7f]", (text or "").casefold())


def ranking_metrics(labels, ideal, k):
    def dcg(values):
        return sum((2**gain - 1) / math.log2(rank + 2) for rank, gain in enumerate(values[:k]))

    exact = ideal.count(3)
    ceiling = dcg(sorted(ideal, reverse=True))
    return (
        labels[:k].count(3) / exact if exact else None,
        dcg(labels) / ceiling if ceiling else None,
    )


def paired_difference(records, metric, resamples=5000, seed=0):
    """Candidate minus baseline over queries, with a percentile bootstrap interval."""
    values = {
        variant: [r[metric] for r in records if r["variant"] == variant]
        for variant in ("overlap", "weighted")
    }
    pairs = zip(values["overlap"], values["weighted"], strict=True)
    gaps = np.array([b - a for a, b in pairs if a is not None and b is not None])
    if len(gaps) < 2:
        return None
    draws = np.random.default_rng(seed).integers(0, len(gaps), (resamples, len(gaps)))
    lower, upper = np.quantile(gaps[draws].mean(axis=1), [0.025, 0.975])
    return dict(mean=float(gaps.mean()), lower=float(lower), upper=float(upper), queries=len(gaps))


def evaluate(examples, products, per_locale=60, k=10):
    if min(per_locale, k) < 1:
        raise ValueError("Query limit and ranking cutoff must be positive")
    with duckdb.connect(config={"memory_limit": "768MB", "threads": 2}) as db:
        db.read_parquet(str(examples)).create_view("examples")
        db.execute(
            """
            CREATE TEMP TABLE test_candidates AS
            WITH selected AS (
                SELECT product_locale, query_id FROM (
                    SELECT DISTINCT product_locale, query_id FROM examples
                    WHERE split = 'test' AND small_version = 1
                )
                QUALIFY row_number() OVER (PARTITION BY product_locale ORDER BY query_id) <= ?
            )
            SELECT e.product_locale, e.query_id, e.query, e.product_id, e.esci_label
            FROM examples AS e JOIN selected USING (product_locale, query_id)
            WHERE e.split = 'test' AND e.small_version = 1
            """,
            [per_locale],
        )
        if products is not None:
            db.read_parquet(str(products)).create_view("products")
            features_sql = """
                SELECT p.product_locale, p.product_id, p.product_title,
                       p.product_brand, p.product_color
                FROM products AS p JOIN candidate_products USING (product_locale, product_id)
            """
        else:
            features_sql = """
                SELECT e.product_locale, e.product_id,
                       string_agg(DISTINCT e.query, ' ' ORDER BY e.query), NULL, NULL
                FROM examples AS e JOIN candidate_products USING (product_locale, product_id)
                WHERE e.split = 'train'
                GROUP BY 1, 2
            """
        db.execute("""
            CREATE TEMP VIEW candidate_products AS
            SELECT DISTINCT product_locale, product_id FROM test_candidates
        """)
        features = {}
        for locale, product, text, brand, color in db.execute(features_sql).fetchall():
            key = (locale, product)
            if key in features:
                raise ValueError("Duplicate ESCI product metadata")
            features[key] = (text, brand, color)
        rows = db.execute("SELECT * FROM test_candidates ORDER BY 1, 2, 4").fetchall()

    groups = {}
    catalogue = {}
    for locale, query_id, query, product, label in rows:
        key = (locale, query_id)
        candidates = groups.setdefault(key, (query, {}))[1]
        if product in candidates:
            raise ValueError("Duplicate ESCI candidate")
        text, brand, color = features.get((locale, product), (None, None, None))
        candidates[product] = (GAINS[label], tokens(text), tokens(brand))
        catalogue[locale, product] = (text, brand, color)
    if not groups:
        raise ValueError("No ESCI test queries selected")

    records = []
    for (locale, query_id), (query, candidates) in groups.items():
        terms = set(tokens(query))
        df = Counter(term for _, title, _ in candidates.values() for term in set(title))
        ideal = [gain for gain, _, _ in candidates.values()]
        for variant in ("overlap", "weighted"):

            def score(product, *, candidates=candidates, terms=terms, df=df, variant=variant):
                _, title, brand = candidates[product]
                matches = terms.intersection(title)
                value = len(matches)
                if variant == "weighted":
                    value = sum(math.log1p(len(candidates) / df[t]) for t in sorted(matches))
                    value += 0.25 * len(terms.intersection(brand))
                return -value, product

            ranked = sorted(candidates, key=score)
            recall, ndcg = ranking_metrics([candidates[p][0] for p in ranked], ideal, k)
            records.append(
                dict(
                    language=LANGUAGE.get(locale, locale),
                    variant=variant,
                    query_id=query_id,
                    category="short" if len(terms) <= 2 else "long",
                    recall=recall,
                    ndcg=ndcg,
                )
            )

    summaries = []
    for variant in ("overlap", "weighted"):
        for field in (None, "language", "category"):
            segments = sorted({row[field] for row in records}) if field else ["all"]
            for segment in segments:
                subset = [
                    r
                    for r in records
                    if r["variant"] == variant and (field is None or r[field] == segment)
                ]
                summary = dict(
                    variant=variant,
                    dimension=field or "overall",
                    segment=segment,
                    queries=len(subset),
                )
                for metric in ("recall", "ndcg"):
                    values = [r[metric] for r in subset if r[metric] is not None]
                    summary[f"{metric}_queries"] = len(values)
                    summary[metric] = sum(values) / len(values) if values else None
                summaries.append(summary)
    return dict(
        source="Amazon ESCI test judgments",
        profile="catalogue_text" if products is not None else "training_query_text",
        k=k,
        rankings=summaries,
        paired_difference={m: paired_difference(records, m) for m in ("recall", "ndcg")},
        catalogue_missing={
            attr: sum(not (r[i] or "").strip() for r in catalogue.values())
            for i, attr in enumerate(("title", "brand", "color"))
        }
        if products is not None
        else None,
        catalogue_products=len(catalogue),
        represented_products=len(features),
    )
