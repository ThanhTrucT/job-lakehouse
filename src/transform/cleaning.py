"""Hàm làm sạch dùng chung cho tầng Silver.

Chỉ dùng hàm có sẵn của Spark (không dùng Python UDF) để Spark tối ưu được và chạy nhanh.
"""
import re

from pyspark.sql import Column
from pyspark.sql import functions as F

# Dùng để tách địa điểm của dữ liệu CŨ (trước khi crawler dùng dấu " | " để ngăn cách).
KNOWN_LOCATIONS = [
    "Hà Nội", "Hồ Chí Minh", "Đà Nẵng", "Hải Phòng", "Cần Thơ", "Bình Dương", "Đồng Nai",
    "Bà Rịa - Vũng Tàu", "Bắc Ninh", "Bắc Giang", "Hưng Yên", "Hải Dương", "Vĩnh Phúc",
    "Long An", "Khánh Hòa", "Quảng Ninh", "Thừa Thiên Huế", "Huế", "Thái Nguyên",
    "Nghệ An", "Thanh Hóa", "Lâm Đồng", "Tây Ninh", "Quảng Nam", "Bình Định",
]
_LEGACY_PATTERN = "(" + "|".join(re.escape(x) for x in sorted(KNOWN_LOCATIONS, key=len, reverse=True)) + ")"

_NUM = r"(\d+(?:[.,]\d+)?)"


def clean_text(c: Column) -> Column:
    """Gộp nhiều khoảng trắng thành 1, cắt khoảng trắng 2 đầu."""
    return F.trim(F.regexp_replace(c, r"\s+", " "))


def _to_number(s: Column) -> Column:
    """'1.500' / '1,500' -> 1500 ; '1,5' -> 1.5 ; '' -> NULL (try_cast: không lỗi khi dữ liệu lạ)."""
    s = F.regexp_replace(s, r"[.,](?=\d{3}\b)", "")   # bỏ dấu phân cách hàng nghìn
    s = F.regexp_replace(s, ",", ".")                   # dấu phẩy thập phân -> dấu chấm
    return F.when(s != "", s.try_cast("double"))


def parse_salary(raw: Column) -> Column:
    """'Lương: 15 - 20 Triệu VND' -> struct(salary_type, salary_min, salary_max, salary_currency)."""
    s = clean_text(F.regexp_replace(raw, r"^\s*Lương:\s*", ""))
    low = F.lower(s)

    lo = _to_number(F.regexp_extract(s, _NUM + r"\s*-\s*" + _NUM, 1))
    hi = _to_number(F.regexp_extract(s, _NUM + r"\s*-\s*" + _NUM, 2))
    one = _to_number(F.regexp_extract(s, _NUM, 1))

    unit = (F.when(low.contains("tỷ"), F.lit(1e9))
             .when(low.contains("triệu"), F.lit(1e6))
             .otherwise(F.lit(1.0)))
    currency = (F.when(low.contains("usd"), F.lit("USD"))
                 .when(low.contains("vnd") | low.contains("triệu") | low.contains("tỷ"), F.lit("VND")))

    stype = (F.when(raw.isNull(), F.lit("missing"))
              .when(low.rlike("cạnh tranh|thỏa thuận|thoả thuận|thương lượng"), F.lit("negotiable"))
              .when(lo.isNotNull() & hi.isNotNull(), F.lit("range"))
              .when(low.rlike("lên đến|tới|up to") & one.isNotNull(), F.lit("up_to"))
              .when(low.rlike("trên|từ|from") & one.isNotNull(), F.lit("from"))
              .otherwise(F.lit("unknown")))

    smin = (F.when(stype == "range", lo * unit)
             .when(stype == "from", one * unit))
    smax = (F.when(stype == "range", hi * unit)
             .when(stype == "up_to", one * unit))

    return F.struct(
        stype.alias("salary_type"),
        F.round(smin).cast("bigint").alias("salary_min"),
        F.round(smax).cast("bigint").alias("salary_max"),
        F.when(stype.isin("range", "up_to", "from"), currency).alias("salary_currency"),
    )


def parse_locations(raw: Column) -> Column:
    """'Hà Nội | Hồ Chí Minh' (mới) hoặc 'Hà Nội Hồ Chí Minh' (cũ) -> ['Hà Nội', 'Hồ Chí Minh']."""
    by_pipe = F.split(raw, r"\s*\|\s*")
    legacy = F.regexp_extract_all(raw, F.lit(_LEGACY_PATTERN), 1)
    arr = (F.when(raw.isNull(), F.array().cast("array<string>"))
            .when(raw.contains("|"), by_pipe)
            .when(F.size(legacy) > 0, legacy)
            .otherwise(F.array(clean_text(raw))))
    return F.array_distinct(F.filter(F.transform(arr, lambda x: clean_text(x)), lambda x: x != ""))