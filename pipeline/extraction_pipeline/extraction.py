import bz2
import xml.etree.ElementTree as ET
import pyarrow as pa
import pyarrow.parquet as pq
import io
import os
from multiprocessing import Queue, current_process, Process
from utils import CPU_COUNT,CHUNK_SIZE,COLUMNS,RAW_SCHEMA,get_streams, flatten
from itertools import zip_longest


def extract_pages(filepath: str, qi: Queue):
    """
    :param filepath: the filepath from which we read the data
    :param qi: queue from which we read the segments to decompress
    """
    i = 0
    while not qi.empty():
        start, end = qi.get()
        rows = []
        output_file = f"../data/extracted/{current_process().name}/raw_data_{i}.parquet"
        i += 1

        with open(filepath, "rb") as f:
            f.seek(start)
            if end is not None:
                length = end - start
                stream = bz2.BZ2File(io.BytesIO(f.read(length)))
            else:
                stream = bz2.BZ2File(f)

            page = []
            for line in stream:
                page.append(line)
                if b"</page>" in line:
                    raw_bytes = b"".join(page)
                    decoded = raw_bytes.decode()
                    if not decoded:
                        continue
                    root = ET.fromstring(decoded)
                    flattened = flatten(root)
                    rows.append(flattened)
                    page = []

        if not rows:
            continue
        table = pa.Table.from_pylist(rows, schema=RAW_SCHEMA)

        os.makedirs(os.path.dirname(output_file), exist_ok=True)
        with pq.ParquetWriter(output_file, schema=RAW_SCHEMA) as writer:
            writer.write_table(table)


def process_raw(filepath: str ,indexes_path : str,) -> int:
    """
    :param filepath: file path of the compressed data
    :param indexes_path:file path of the indexes r
    :return:
    """
    streams = get_streams(indexes_path)
    streams.sort()
    chunks = [streams[0]]
    prev = streams[0]
    qi = Queue()
    for stream in streams:
        print(stream, prev)
        if stream - prev > CHUNK_SIZE:
            chunks.append(stream)
            prev = stream
    if chunks[-1]!= prev:
        chunks.append(prev)
    for start, end in zip_longest(chunks, chunks[1:]):
        qi.put([start,end])
    processes = []
    for _ in range(CPU_COUNT):
        p = Process(
            target = extract_pages,
            args = (filepath, qi)
        )
        p.start()
        processes.append(p)
    return 0

process_raw("../data/raw/articles.xml.bz2","../data/raw/index.xml.bz2")