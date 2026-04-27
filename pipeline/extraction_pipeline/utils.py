import bz2
import pyarrow as pa
import pyarrow.parquet as pq
import xml.etree.ElementTree as ET
import pandas as pd
from multiprocessing import Process, Queue, cpu_count, current_process
# import lancedb
import numpy as np
from itertools import zip_longest
import io
import os

from numpy.ma.extras import clump_masked
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

CPU_COUNT = cpu_count()

RAW_SCHEMA = pa.schema([
    ("None_id", pa.string()),
    ("None_ns", pa.string()),
    ("None_title", pa.string()),
    ("page_comment", pa.string()),
    ("page_format", pa.string()),
    ("page_id", pa.string()),
    ("page_model", pa.string()),
    ("page_origin", pa.string()),
    ("page_parentid", pa.string()),
    ("page_sha1", pa.string()),
    ("page_text", pa.string()),
    ("page_timestamp", pa.string()),
    ("revision_id", pa.string()),
    ("revision_username", pa.string())
])

COLUMNS = ['None_title', 'None_ns', 'None_id', 'page_id', 'page_parentid',
               'page_timestamp', 'revision_username', 'revision_id', 'page_comment',
               'page_origin', 'page_model', 'page_format', 'page_text', 'page_sha1',
               'revision_ip']
CHUNK_SIZE = 10**7

def one_shot_decompression(filepath : str) -> bytes:
    """
    :param filepath:  the file path of the bz2 file to decode
    :return: the raw bytes of the file after decompression
    """
    with open(filepath, "rb") as f:
        compressed_data = f.read()

    decompressed_data = bz2.decompress(compressed_data)
    return decompressed_data

def base36encode(number, alphabet='0123456789abcdefghijklmnopqrstuvwxyz'):
    """Converts an integer to a base36 string."""
    if not isinstance(number, int):
        raise TypeError('number must be an integer')

    base36 = ''
    sign = ''

    if number < 0:
        sign = '-'
        number = -number

    if 0 <= number < len(alphabet):
        return sign + alphabet[number]

    while number != 0:
        number, i = divmod(number, len(alphabet))
        base36 = alphabet[i] + base36

    return sign + base36

def base36decode(number):
    return int(number, 36)

def multistream_decompression(filepath : str, mutltisteam : bool = True , byte_offset : str | int = 0, page_id : str | int = 0) -> bytes :
    """
    :param filepath: the file path of the bz2 file to decompress
    :param mutltisteam: weather to use multistream or no if set to False it s equivilent to one_shot_decompress
    :param byte_offset: the offset from which we start the reading
    :param page_id: target page to read
    :return: raw bytes of the page
    """
    with open(filepath, "rb") as file:
        if mutltisteam:
            file.seek(int(byte_offset))
        stream = bz2.BZ2File(file,  "r")
        page = []
        target_page = f"    <id>{page_id}</id>\n"
        target = True
        for line in stream:
            if b"<page>" in line:
                target = True
                page = []
            elif b"</page>" in line:
                if page:
                    return b"".join(page)
            else :
                if b"    <id>" in line[:8]:
                    if target_page.encode() != line :
                        target = False
                        page = []
                if target:
                    page.append(line)


    return b"0"

def print_att(root ,  depth: int = 0):
    for child in root:
        print("####"*depth + child.tag)
        print_att(child,depth+1)

def flatten(root : ET.Element, parrent : str | None = None) -> dict[str,str] :
    ret = dict[str,str]()
    for child in root:
        if child.text and child.text.strip():
            ret[f"{parrent}_{child.tag}"] = child.text
        ret = ret | flatten(child, root.tag)
    return ret


def get_streams(filepath: str) -> list[int]:
    indexes = one_shot_decompression(filepath).decode().split("\n")
    return list(set([int(i.split(":")[0]) for i in indexes if i]))



def process_data(filepath: str , stream_start: int, stream_end : int) -> dict[str, list[str]] :
    columns=['None_title', 'None_ns', 'None_id', 'page_id', 'page_parentid',
       'page_timestamp', 'revision_username', 'revision_id', 'page_comment',
       'page_origin', 'page_model', 'page_format', 'page_text', 'page_sha1',
       'revision_ip']
    rows = [[] for i in columns]
    with open(filepath, "rb") as f:
        f.seek(stream_start)
        size = stream_end-stream_start
        page = []
        stream = bz2.BZ2File(f)
        prev_tell = f.tell()
        curr_tell = f.tell()
        for line in stream:
            page.append(line)
            if b"</page>" in line :
                #treat the page
                raw_bytes = b"".join(page)
                decoded = raw_bytes.decode()
                root = ET.fromstring(decoded)
                flattned = flatten(root)
                for i,col in enumerate(columns):
                    rows[i].append(flattned.get(col,""))
                page = []
            if prev_tell > stream_end:
                break
            if f.tell() != curr_tell:
                prev_tell = curr_tell
                curr_tell = f.tell()
    # return pd.DataFrame.from_dict({columns[i] : rows[i] for i in range(len(columns))})
    return {columns[i] : rows[i] for i in range(len(columns))}

def fit_schema(df : pd.DataFrame) -> pd.DataFrame :
    df = df.drop(["None_ns","page_model","page_format","page_sha1","revision_ip"], axis=1)
    df["revision_id"] = df["revision_id"].replace("", np.nan).fillna("0", )
    df["page_id"] = df["page_id"].replace("", np.nan).fillna("0")
    df["page_parentid"] = df["page_parentid"].replace("", np.nan).fillna("0")
    df["title"] = df["None_title"]
    df["contributor_id"] = df["revision_id"].astype("int")
    df["revision_id"] = df["page_id"].astype(int)
    df["page_id"] = df["None_id"].astype(int)
    df["revision_datetime"] = pd.to_datetime(df["page_timestamp"])
    df["revision_date"] = df["revision_datetime"].dt.date
    df["revision_time"] = df["revision_datetime"].dt.time
    df["parent_revision_id"] = df["page_parentid"].astype("int")
    df["contributor_username"] = df["revision_username"]
    df["comment"] = df["page_comment"]
    df["origin"] = df["page_origin"].astype(int)
    df["text"] = df["page_text"]
    df = df.drop(["None_id","page_timestamp","revision_datetime","None_title","page_parentid","revision_username","page_comment","page_origin","page_text"],axis=1)
    return df

# def feed_to_db(table : lancedb.Table , filepath: str, ranges, stream_per_batch: int = 1) -> None:
#     num_of_streams = len(ranges)
#     i = 0
#     batch = 1
#     while i < num_of_streams:
#         rows = dict()
#         old_count = table.count_rows()
#         for k in range(stream_per_batch):
#             if i+k >= num_of_streams:
#                 break
#             new_dict = process_data(filepath, ranges[i+k][0], ranges[i+k][1])
#             for k in new_dict.keys():
#                 if rows.get(k,0):
#                     rows[k].extend(new_dict[k])
#                 else:
#                     rows[k] = new_dict[k]
#         df = pd.DataFrame.from_dict(rows)
#         df_fitted = fit_schema(df)
#         table.add(df_fitted)
#         new_count = table.count_rows()
#         print(f"One batch {batch} added  {new_count-old_count} rows")
#         i+= stream_per_batch
#         batch+=1
#     # for i,ran in enumerate(ranges):
#     #     old_count = table.count_rows()
#     #     df = process_data(filepath, ran[0], ran[1])
#     #     df_fitted = fit_schema(df)
#     #     table.add(df_fitted)
#     #     new_count = table.count_rows()
#     #     print(f"One batch {i} added  {new_count-old_count} rows")
#
def multiprocess_feed_to_db(table, filepath, ranges, stream_per_batch=1):
    number_cpu = cpu_count()
    q_in = Queue()
    q_out = Queue()

    for i in range(0, len(ranges), stream_per_batch):
        q_in.put(i)

    processes = []
    for _ in range(number_cpu):
        p = Process(
            target=distributed_process,
            args=(q_in, q_out, filepath, ranges, stream_per_batch)
        )
        p.start()
        processes.append(p)

    active_workers = number_cpu

    while active_workers > 0:
        try:
            df = q_out.get(timeout=1)
            table.add(df)
            print(f"Added {len(df)} rows", flush=True)
        except:
            active_workers = sum(p.is_alive() for p in processes)

    for p in processes:
        p.join()

def distributed_process(q_in, q_out, filepath, ranges, stream_per_batch):
    import pandas as pd
    # import lancedb

    # uri = f"test_{current_process().name}"
    # db = lancedb.connect(uri)
    # table = db.create_table("test", schema=schema)
    while True:
        try:
            i = q_in.get_nowait()
        except:
            break

        rows = {}

        for k in range(stream_per_batch):
            if i + k >= len(ranges):
                break

            new_dict = process_data(filepath, ranges[i+k][0], ranges[i+k][1])

            for key in new_dict:
                rows.setdefault(key, []).extend(new_dict[key])

        df = pd.DataFrame.from_dict(rows)
        df_fitted = fit_schema(df)
        # table.add(df_fitted)
        q_out.put(df_fitted)

