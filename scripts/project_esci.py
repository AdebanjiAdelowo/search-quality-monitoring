"""Download only the pinned catalogue columns used by the relevance benchmark."""

import shutil
import struct
import subprocess
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq
from fetch_esci import BASE, FILES

COLUMNS = ("product_id", "product_locale", "product_title", "product_brand", "product_color")
SIZE, ETAG = FILES["products"]
URL = f"{BASE}/shopping_queries_dataset/shopping_queries_dataset_products.parquet"


def fetch_range(start, stop, directory):
    path = directory / str(start)
    size = stop - start
    response = subprocess.run(
        [
            "curl",
            "-fsSL",
            "--retry",
            "2",
            "--max-time",
            "180",
            "--max-filesize",
            str(size),
            "--range",
            f"{start}-{stop - 1}",
            "-D",
            "-",
            "-o",
            str(path),
            f"{URL}?range={start}-{stop - 1}",
        ],
        capture_output=True,
        check=True,
        text=True,
    )
    headers = response.stdout.lower().splitlines()
    if (
        path.stat().st_size != size
        or f'etag: "{ETAG}"' not in headers
        or f"content-range: bytes {start}-{stop - 1}/{SIZE}" not in headers
    ):
        raise ValueError(f"Unexpected catalogue version or range for bytes {start}:{stop}")
    return path


def project(directory):
    destination = directory / "products_projection.parquet"
    with TemporaryDirectory(dir=directory) as work:
        work = Path(work)
        tail = fetch_range(SIZE - 8, SIZE, work).read_bytes()
        footer_size, magic = struct.unpack("<I4s", tail)
        if magic != b"PAR1" or not 0 < footer_size < 1024**2:
            raise ValueError("Invalid catalogue footer")
        footer_start = SIZE - 8 - footer_size
        footer = fetch_range(footer_start, SIZE, work).read_bytes()
        metadata = pq.ParquetFile(pa.BufferReader(b"PAR1" + footer)).metadata

        partial = directory / "products.partial"
        prefix = partial.stat().st_size if partial.exists() else 0
        spans = []
        chunk_size = 4 * 1024**2
        for i in range(metadata.num_row_groups):
            rg = metadata.row_group(i)
            for column in (rg.column(j) for j in range(rg.num_columns)):
                if column.path_in_schema in COLUMNS:
                    first = column.dictionary_page_offset or column.data_page_offset
                    end = first + column.total_compressed_size
                    spans.extend(
                        (start, min(start + chunk_size, end))
                        for start in range(max(first, prefix), end, chunk_size)
                    )

        sparse = work / "catalogue.parquet"
        with sparse.open("wb") as stream, ThreadPoolExecutor(max_workers=8) as pool:
            if prefix:
                with partial.open("rb") as source:
                    shutil.copyfileobj(source, stream, 1024**2)
            else:
                stream.write(b"PAR1")
            stream.seek(footer_start)
            stream.write(footer)
            futures = [pool.submit(fetch_range, start, stop, work) for start, stop in spans]
            for (start, _), future in zip(spans, futures, strict=True):
                chunk = future.result()
                stream.seek(start)
                with chunk.open("rb") as source:
                    shutil.copyfileobj(source, stream, 1024**2)
                chunk.unlink()
                print(f"Verified range starting at {start}", flush=True)

        projected = work / "projection.parquet"
        parquet = pq.ParquetFile(sparse, pre_buffer=False)
        with pq.ParquetWriter(
            projected,
            pa.schema([parquet.schema_arrow.field(column) for column in COLUMNS]),
        ) as writer:
            for batch in parquet.iter_batches(columns=COLUMNS, batch_size=25_000):
                writer.write_batch(batch.select(list(COLUMNS)))
        if pq.read_metadata(projected).num_rows != metadata.num_rows:
            raise ValueError("Projected catalogue row count mismatch")
        projected.replace(destination)
    return destination


if __name__ == "__main__":
    root = Path("data/esci")
    root.mkdir(parents=True, exist_ok=True)
    print(project(root))
