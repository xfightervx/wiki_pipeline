import bz2
import xml.etree.ElementTree as ET
import pandas as pd
import pyarrow.parquet as pq
import io
from multiprocessing import Queue, current_process, Process
from utils import CPU_COUNT,CHUNK_SIZE,COLUMNS,get_streams, flatten
from itertools import zip_longest


def extract_pages(filepath: str, qi : Queue):
    """
    :param filepath: the filepath from which we read the data
        there is no concurrency since we only ready and also the data that we target are metually exlussive
    :param qi: queue from which we read the segements to decompress
    :return: an integer reflecting the success or the fail of the process
    """
    i = 0
    while not qi.empty():
        start,end = qi.get()
        rows = [[] for _ in COLUMNS]
        output_file = f"{current_process().name}/raw_data_{i}.parquet"
        i+=1
        with open(filepath, "rb") as f:
            # we use file.seek to skip to the targeted bytes
            f.seek(start)
            if end is not None:
                length = end - start
                stream = bz2.BZ2File(io.BytesIO(f.read(length)))
            else:
                stream = bz2.BZ2File(f)
            page = []
            for line in stream:
                if b"</page>" in line:
                    # parse the bytes of a page
                    raw_bytes = b"".join(page)
                    decoded = raw_bytes.decode()
                    root = ET.fromstring(decoded)
                    flattened = flatten(root)
                    for i,col in enumerate(COLUMNS):
                        rows[i].append(flattened.get(col,""))
                    page = []
        data = pd.DataFrame(rows)
        # to avoid concurrency in writing each process write in it's own folder
        with pq.ParquetWriter(output_file) as writer:
            writer.write(data)

def spark_process_raw(filepath: str ,indexes_path : str,) -> int:
    """
    :param filepath: file path of the compressed data
    :param indexes_path:file path of the indexes r
    :return:
    """
    streams = get_streams(indexes_path)
    chunks = [streams[0]]
    prev = streams[0]
    qi = Queue()
    for stream in streams:
        if stream - chunks[-1] > CHUNK_SIZE:
            chunks.append(prev)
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

