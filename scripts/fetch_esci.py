"""Download and verify the two pinned official Amazon ESCI files."""

import argparse
import hashlib
import subprocess
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

REVISION = "7916cdf6ab75a462e77f20ab40428a10923998d5"
BASE = f"https://media.githubusercontent.com/media/amazon-science/esci-data/{REVISION}"
FILES = {
    "examples": (51286808, "4a735b693b4a424a6fc67f5be6e4c811495c488bbf66d02a602d308b2744263a"),
    "products": (1108857465, "25124442d064d64b26f74082d6fa09438d679efc0c183cf28d19064a2b65a265"),
}


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def fetch(url, partial, size):
    chunk_size = 4 * 1024**2
    offset = partial.stat().st_size if partial.exists() else 0
    if offset > size:
        raise ValueError(f"Oversized partial download: {partial}")

    def chunk(start):
        end = min(start + chunk_size, size) - 1
        output = partial.with_suffix(f".{start}.chunk")
        output_length = end - start + 1
        command = [
            "curl",
            "-fsSL",
            "--retry",
            "2",
            "--max-time",
            "180",
            "--max-filesize",
            str(output_length),
            "--range",
            f"{start}-{end}",
            "-o",
            str(output),
            f"{url}?range={start}-{end}",
        ]
        subprocess.run(command, check=True)
        if output.stat().st_size != output_length:
            raise ValueError(f"Incorrect bytes returned for {start}-{end}")
        return output

    with ThreadPoolExecutor(max_workers=5) as pool, partial.open("ab") as stream:
        while offset < size:
            batch = range(offset, min(offset + 5 * chunk_size, size), chunk_size)
            for output in pool.map(chunk, batch):
                with output.open("rb") as source:
                    while block := source.read(1024**2):
                        stream.write(block)
                stream.flush()
                offset = stream.tell()
                output.unlink()
            print(f"{partial.stem}: {offset}/{size} bytes", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--judgments-only", action="store_true")
    args = parser.parse_args()
    directory = Path("data/esci")
    directory.mkdir(parents=True, exist_ok=True)
    for name, (size, checksum) in FILES.items():
        if args.judgments_only and name == "products":
            continue
        path = directory / f"{name}.parquet"
        if path.exists() and path.stat().st_size == size and digest(path) == checksum:
            continue
        temporary = path.with_suffix(".partial")
        url = f"{BASE}/shopping_queries_dataset/shopping_queries_dataset_{name}.parquet"
        fetch(url, temporary, size)
        if temporary.stat().st_size != size or digest(temporary) != checksum:
            raise ValueError(f"Checksum or size mismatch for {name}")
        temporary.replace(path)
        print(f"Verified {name}: {size} bytes", flush=True)


if __name__ == "__main__":
    main()
