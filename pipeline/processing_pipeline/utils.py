import re

def safe_get_from_dict(source : dict, key):
    if source.get(key, ")()()(::}:<><<<<>") == ")()()(::}:<><<<<>":
        print(f"elemenet '{key}' doesn't exist in the dictionary")
        print(f"the key_list : \n {source.keys()}")
        return source.values()[0]
    else :
        return source[key]


def paragraph_extracting(text : str):
    pattern = re.compile("(==.*==)")
    matches = dict[str, tuple[int, int]]()
    for m in pattern.finditer(text):
        matches[text[m.start():m.end()]] = (m.start(), m.end())
    matches["=start="] = (0, 0)
    ranks = dict[str, int]()
    min_rank = 100
    for k in matches.keys():
        bef = len(k)
        new_k = k.replace("=", "")
        aft = len(new_k)
        rank = (bef - aft) // 2
        ranks[new_k.strip()] = rank
        min_rank = min(rank, min_rank)
    for k in ranks.keys():
        ranks[k] -= min_rank

    segregated = dict[str, str]
    headers = list(map(lambda x: x[0], sorted([(i, matches[i][0]) for i in matches.keys()], key=lambda x: x[1])))

def detemplatting(self, text: str) -> str:
    import mwparserfromhell as mw
    wikitext = mw.parse(text)
    return "".join(map(lambda x: str(x), wikitext.filter_text()))

def count_tokens(self, embedding_model: str):
    import tiktoken
    return len(tiktoken.encoding_for_model(embedding_model).encode(self.text))

def ref_processing(self) -> tuple[(str, list[str])]:
    import re
    text = self.text
    refs_regex = r"<ref[^\/]*?>.*?<\/ref>|\[\[.*?\]\]"
    first_pattern = re.compile(r"<ref[^\/]*?>.*?<\/ref>")
    ref_pattern = re.compile(refs_regex, re.DOTALL)
    refs: list[str] = []
    new_paragraph = []
    last_pos = 0
    for match in ref_pattern.finditer(text):
        if first_pattern.match(text[match.start():match.end()]):
            ref = text[match.start():match.end()]
            refs.append(ref)
            title_pos = ref.find("title")
            end_pos = ref[title_pos:].find("|")
            if title_pos != -1:
                title = ref[title_pos + 6:end_pos + title_pos]
            else:
                title = ""
            print(ref)
        else:
            title = text[match.start():match.end()].replace("#", " ")
            display_pos = title.find("|")
            if display_pos != -1:
                title = title[display_pos + 1:]
        new_paragraph.append(text[last_pos:match.start()])
        new_paragraph.append(title)
        last_pos = match.end()
    new_paragraph.append(text[last_pos:])
    return ("".join(new_paragraph), refs)