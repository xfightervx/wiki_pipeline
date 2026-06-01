import re
import pyarrow as pa
from py4j.protocol import ARRAY_TYPE
from pyspark.sql.types import ByteType, ShortType, StringType, FloatType, IntegerType, LongType, DoubleType, StructType, \
    StructField, TimestampType, BooleanType, BinaryType, MapType, DateType, StructField, DecimalType, ArrayType
import mwparserfromhell as mw
import re
refs_regex = r"<ref[^\/]*?>.*?<\/ref>|\[\[.*?\]\]"
first_pattern = re.compile(r"<ref[^\/]*?>.*?<\/ref>")
ref_pattern = re.compile(refs_regex, re.DOTALL)


header_pattern = re.compile(r"(==.*?==)")
def arrow_to_spark_schema(arrow_schema: pa.Schema) -> StructType:
    type_map = {
        pa.int8():        ByteType(),
        pa.int16():       ShortType(),
        pa.int32():       IntegerType(),
        pa.int64():       LongType(),
        pa.uint8():       ShortType(),
        pa.uint16():      IntegerType(),
        pa.uint32():      LongType(),
        pa.uint64():      LongType(),
        pa.float16():     FloatType(),
        pa.float32():     FloatType(),
        pa.float64():     DoubleType(),
        pa.string():      StringType(),
        pa.large_string():StringType(),
        pa.utf8():        StringType(),
        pa.bool_():       BooleanType(),
        pa.date32():      DateType(),
        pa.binary():      BinaryType(),
        pa.large_binary():BinaryType(),
    }

    def convert_type(arrow_type):
        if pa.types.is_timestamp(arrow_type):
            return TimestampType()
        if pa.types.is_list(arrow_type):
            return ArrayType(convert_type(arrow_type.value_type))
        if pa.types.is_struct(arrow_type):
            return StructType([
                StructField(f.name, convert_type(f.type), nullable=True)
                for f in arrow_type
            ])
        if pa.types.is_map(arrow_type):
            return MapType(convert_type(arrow_type.key_type), convert_type(arrow_type.item_type))
        if pa.types.is_decimal(arrow_type):
            return DecimalType(arrow_type.precision, arrow_type.scale)
        return type_map.get(arrow_type, StringType())  # fallback to StringType

    fields = [
        StructField(field.name, convert_type(field.type), nullable=field.nullable)
        for field in arrow_schema
    ]
    return StructType(fields)


def parse_sections(text: str) -> list:
    matches = {
        "=start=": (0, 0),
        **{m.group(): (m.start(), m.end()) for m in header_pattern.finditer(text)}
    }
    def header_rank(header: str) -> int:
        stripped = header.replace("=", "")
        return (len(header) - len(stripped)) // 2

    ranks = {h.replace("=", "").strip(): header_rank(h) for h in matches}
    min_rank = min(ranks.values())
    ranks = {k: v - min_rank for k, v in ranks.items()}

    headers = sorted(matches, key=lambda h: matches[h][0])

    paragraphs = []
    for i, header in enumerate(headers):
        title = header.replace("=", "").strip()
        start = matches[header][1] + 1
        end = matches[headers[i + 1]][0] if i + 1 < len(headers) else len(text)
        rank = ranks.get(title, 0)
        paragraphs.append([text[start:end], title, rank])

    return paragraphs

TEMPLATE_RE = re.compile(r"\{\{.*?\}\}", re.DOTALL)
REF_RE = re.compile(r"<ref.*?>.*?</ref>", re.DOTALL)
TAG_RE = re.compile(r"<.*?>", re.DOTALL)

def detemplating(text: str) -> str:
    # wikitext = mw.parse(text)
    # return "".join(map(lambda x: str(x), wikitext.filter_text()))
    text = TEMPLATE_RE.sub("", text)
    text = REF_RE.sub("", text)
    text = TAG_RE.sub("", text)
    return text


def count_tokens(self, embedding_model: str):
    import tiktoken
    return len(tiktoken.encoding_for_model(embedding_model).encode(self.text))

def ref_processing(text: str) -> str:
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
        else:
            title = text[match.start():match.end()].replace("#", " ")
            display_pos = title.find("|")
            if display_pos != -1:
                title = title[display_pos + 1:]
        new_paragraph.append(text[last_pos:match.start()])
        new_paragraph.append(title)
        last_pos = match.end()
    new_paragraph.append(text[last_pos:])
    return "".join(new_paragraph)