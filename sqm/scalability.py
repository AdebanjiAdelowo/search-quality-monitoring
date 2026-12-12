"""Isolated local ingest benchmark with sampled process-tree RSS."""

import argparse
import json
import os
import subprocess
import sys
import threading
from pathlib import Path
from time import perf_counter

from sqm.events import aggregate, generate, ingest, write_partition
from sqm.pipeline import spark_session, write_json

DAY = "2025-03-01"


def run_worker(root, engine):
    started = perf_counter()
    spark = spark_session() if engine == "spark" else None
    startup = perf_counter() - started
    try:
        if spark:
            source = spark.read.parquet(*map(str, sorted((root / "raw" / DAY).glob("*.parquet"))))
            partitions = source.rdd.getNumPartitions()
        else:
            partitions = None
        begin = perf_counter()
        summary = ingest(root, DAY, spark)
        elapsed = perf_counter() - begin
        file = root / "clean" / f"{DAY}.parquet"
        before_aggregate = perf_counter()
        metrics = aggregate(file)
        write_json(
            root / "worker.json",
            dict(
                startup_seconds=startup,
                ingest_seconds=elapsed,
                setup_seconds=begin - started,
                aggregation_seconds=perf_counter() - before_aggregate,
                source_partitions=partitions,
                output_partitions=1,
                parquet_bytes=file.stat().st_size,
                events_per_second=summary["unique_events"] / elapsed,
                metrics=metrics,
                **summary,
            ),
        )
    finally:
        if spark:
            spark.stop()


def measure(root, engine, cfg):
    start = perf_counter()
    with (root / "build.log").open("w") as log:
        proc = subprocess.Popen(
            [sys.executable, "-m", "sqm.scalability", "--worker", engine, "--root", str(root)],
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        import psutil

        process = psutil.Process(proc.pid)
        stop = threading.Event()
        samples = []

        def observe():
            while not stop.is_set():
                try:
                    children = process.children(recursive=True)
                except psutil.NoSuchProcess:
                    break
                rss = 0
                for item in [process, *children]:
                    try:
                        rss += item.memory_info().rss
                    except psutil.NoSuchProcess:
                        pass
                samples.append(rss / 2**20)
                if samples[-1] > cfg["maximum_process_tree_rss_mib"]:
                    os.killpg(proc.pid, 15)
                    return
                stop.wait(0.15)

        sampler = threading.Thread(target=observe)
        sampler.start()
        try:
            status = proc.wait(timeout=cfg["maximum_size_seconds"])
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid, 15)
            status = proc.wait(timeout=20)
        finally:
            stop.set()
            sampler.join()
    base = dict(
        status=status,
        wall_seconds=perf_counter() - start,
        peak_tree_rss_mib=max(samples, default=0),
    )
    return {**base, **(json.loads((root / "worker.json").read_text()) if status == 0 else {})}


def parity(left, right):
    if len(left) != len(right):
        return False
    return all(
        a.keys() == b.keys()
        and all(
            abs(a[key] - b[key]) <= 1e-8 if isinstance(a[key], float) else a[key] == b[key]
            for key in a
        )
        for a, b in zip(left, right, strict=True)
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--worker", choices=["spark", "duckdb"])
    args = parser.parse_args()
    if args.worker:
        run_worker(args.root, args.worker)
        return
    cfg = json.loads(Path("configs/validation.json").read_text())["spark"]
    os.environ.update(
        SQM_SPARK_MEMORY=cfg["driver_memory"],
        SQM_SPARK_WORKERS=str(cfg["workers"]),
        SQM_SPARK_SHUFFLES=str(cfg["shuffles"]),
    )
    results = {}
    for size in cfg["sizes"]:
        engines = {engine: args.root / str(size) / engine for engine in ("duckdb", "spark")}
        source = engines["duckdb"] / "raw" / DAY
        target = engines["spark"] / "raw" / DAY
        for start in range(0, size, 25000):
            file = source / f"{start:08}.parquet"
            write_partition(generate(DAY, min(25000, size - start), start=start), file)
            target.mkdir(parents=True, exist_ok=True)
            link = target / file.name
            if not link.exists():
                link.hardlink_to(file)
        repeats = []
        match = True
        for repeat in range(args.repeats):
            order = list(engines) if repeat % 2 == 0 else list(reversed(engines))
            runs = {engine: measure(engines[engine], engine, cfg) for engine in order}
            ok = all(row["status"] == 0 for row in runs.values())
            match = ok and parity(runs["duckdb"]["metrics"], runs["spark"]["metrics"])
            for row in runs.values():
                row.pop("metrics", None)
            repeats.append({"order": order, "engines": runs, "aggregation_parity": match})
            if not match:
                break
        results[str(size)] = {"repeats": repeats, "aggregation_parity": match}
        write_json(args.out, {"source": "synthetic", "config": cfg, "sizes": results})
        if not match:
            break


if __name__ == "__main__":
    main()
