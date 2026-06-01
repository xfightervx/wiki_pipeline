from urllib.error import HTTPError

import requests
from dotenv import load_dotenv, find_dotenv, set_key
from bs4 import BeautifulSoup
import os
def download_file(url,local_filename):
    i = 0
    with requests.get(url, stream=True) as r:
        r.raise_for_status()
        with open(local_filename, 'wb+') as f:
            i+=1
            print(i)
            for chunk in r.iter_content(chunk_size=8192):
                f.write(chunk)
    return local_filename

env_file = find_dotenv()
load_dotenv(env_file)
load_dotenv()
WIKI_DUMP_URL = "https://dumps.wikimedia.org/enwiki/"
# WIKI_INDEX_URL = "https://dumps.wikimedia.org/enwiki/latest/enwiki-latest-pages-articles-multistream-index.txt.bz2"
WIKI_INDEX_RSS_URL = "https://dumps.wikimedia.org/enwiki/latest/enwiki-latest-pages-articles-multistream-index.txt.bz2-rss.xml"
# WIKI_ARTICLE_URL = "https://dumps.wikimedia.org/enwiki/latest/enwiki-latest-pages-articles-multistream.xml.bz2"
WIKI_ARTICLE_RSS_URL = "https://dumps.wikimedia.org/enwiki/latest/enwiki-latest-pages-articles-multistream.xml.bz2-rss.xml"
WIKI_INDEX_URL = "https://dumps.wikimedia.org/enwiki/latest/enwiki-latest-pages-articles-multistream-index1.txt-p1p41242.bz2"
WIKI_ARTICLE_URL = "https://dumps.wikimedia.org/enwiki/latest/enwiki-latest-pages-articles-multistream1.xml-p1p41242.bz2"
HEADER = {}
LATEST_TREATED = os.getenv("LATEST_TREATED_DATE")
request : requests.Response = requests.get(WIKI_DUMP_URL)
content = request.text
pos_1 = content.find("latest")
pos_2 = content[pos_1:].find("\n")
pos_3 = content[pos_1:pos_2+pos_1].rfind(">")
latest_date = content[pos_1+pos_3+1:pos_2+pos_1].strip()
if LATEST_TREATED == latest_date:
    print("no new versions available")
    exit()
# indexes = requests.get(WIKI_INDEX_URL, headers=HEADER)
# articles = requests.get(WIKI_ARTICLE_URL, headers=HEADER)
# indexes_rss = requests.get(WIKI_INDEX_RSS_URL)
# articles_rss = requests.get(WIKI_ARTICLE_RSS_URL)
worked = True

try:
    download_file(WIKI_ARTICLE_URL,"../data/raw/articles.xml.bz2")
    download_file(WIKI_INDEX_URL, "../data/raw/index.xml.bz2")
    download_file(WIKI_ARTICLE_RSS_URL, "../data/raw/articles.xml.bz2_rss.xml")
    download_file(WIKI_INDEX_RSS_URL, "../data/raw/indexes.xml.bz2_rss.xml")
    # with open("../data/raw/articles.xml.bz2","wb") as f:
    #     f.write(articles.content)
    # with open("../data/raw/articles.xml.bz2_rss.xml","wb") as f:
    #     f.write(articles_rss.content)
    # with open("../data/raw/index.xml.bz2","wb") as f:
    #     f.write(indexes.content)
    # with open("../data/raw/indexes.xml.bz2_rss.xml","wb") as f:
    #     f.write(indexes_rss.content)

except HTTPError:
    print("writing didn't go well")
    worked = False

if worked:
    os.environ["LATEST_TREATED_DATE"] = latest_date
    set_key(env_file, "LATEST_TREATED_DATE", os.environ["LATEST_TREATED_DATE"])

