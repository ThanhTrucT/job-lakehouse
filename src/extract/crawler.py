import hashlib
import json
import logging
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urljoin, urlparse

import requests
from bs4 import BeautifulSoup

from src.utils.validation import split_valid_invalid

# ====== CẤU HÌNH: bạn điền theo trang đã chọn ======
SOURCE = "careerviet"                                   # tên ngắn của trang, ví dụ "itviec"
LIST_URL = "https://careerviet.vn/viec-lam/cntt-phan-mem-c1-trang-{page}-vi.html"  # URL trang danh sách, có {page}
MAX_PAGES = 2                                         # khi học chỉ cần vài trang
DELAY_SECONDS = 3                                     # nghỉ giữa các request
SELECTORS = {
    "card": "div.job-item",
    "title": "a.job_link",
    "company": "a.company-name",
    "salary": "div.salary",
    "location": "div.location",
    "link": "a.job_link",
}
# ===================================================

HEADERS = {"User-Agent": "Mozilla/5.0 (personal data-engineering learning project)"}
PROJECT_ROOT = Path(__file__).resolve().parents[2]
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("crawler")


def _robots_rules_for_all_agents(robots_txt: str) -> list[tuple[bool, str]]:
    """Lấy các dòng Allow/Disallow thuộc nhóm 'User-agent: *'.

    Trả về danh sách (is_allow, pattern). Gộp mọi nhóm '*' nếu file có nhiều nhóm.
    """
    rules: list[tuple[bool, str]] = []
    agents: list[str] = []
    in_rules = False                        # đã qua phần khai báo User-agent của nhóm hiện tại chưa
    for raw in robots_txt.splitlines():
        line = raw.split("#", 1)[0].strip()
        if ":" not in line:
            continue
        key, value = (p.strip() for p in line.split(":", 1))
        key = key.lower()
        if key == "user-agent":
            if in_rules:                    # gặp User-agent sau các rule → bắt đầu nhóm mới
                agents, in_rules = [], False
            agents.append(value.lower())
        elif key in ("allow", "disallow"):
            in_rules = True
            if "*" in agents and value:     # "Disallow:" rỗng nghĩa là không cấm gì
                rules.append((key == "allow", value))
    return rules


def _robots_pattern_to_regex(pattern: str) -> re.Pattern:
    """'*' = chuỗi bất kỳ, '$' ở cuối = kết thúc URL (theo RFC 9309)."""
    anchored = pattern.endswith("$")
    body = pattern[:-1] if anchored else pattern
    regex = ".*".join(re.escape(part) for part in body.split("*"))
    return re.compile("^" + regex + ("$" if anchored else ""))


def allowed_by_robots(url: str) -> bool:
    """Đọc robots.txt (cùng User-Agent với crawler) và kiểm tra URL có được phép không.

    - Không dùng urllib.robotparser: nó gửi User-Agent 'Python-urllib' (một số server từ chối)
      và không hiểu ký tự đại diện '*' / '$'.
    - Quy tắc khớp dài nhất thắng; nếu dài bằng nhau thì Allow thắng.
    """
    parts = urlparse(url)
    robots_url = f"{parts.scheme}://{parts.netloc}/robots.txt"
    try:
        resp = requests.get(robots_url, headers=HEADERS, timeout=30)
    except requests.RequestException as e:
        log.warning("Không đọc được robots.txt (%s). Dừng cho an toàn.", e)
        return False
    if resp.status_code == 404:
        return True                         # không có robots.txt: không có quy định cấm
    if resp.status_code != 200:
        log.warning("robots.txt trả về mã %s. Dừng cho an toàn.", resp.status_code)
        return False

    path = parts.path or "/"
    if parts.query:
        path += "?" + parts.query

    best_len, allowed = -1, True
    for is_allow, pattern in _robots_rules_for_all_agents(resp.text):
        if _robots_pattern_to_regex(pattern).match(path):
            if len(pattern) > best_len or (len(pattern) == best_len and is_allow):
                best_len, allowed = len(pattern), is_allow
    return allowed


def fetch(url: str, retries: int = 3) -> str:
    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(url, headers=HEADERS, timeout=30)
            if resp.status_code == 429:  # bị giới hạn tốc độ
                wait = int(resp.headers.get("Retry-After", 30))
                log.warning("429 Too Many Requests, chờ %ss", wait)
                time.sleep(wait)
                continue
            resp.raise_for_status()
            resp.encoding = resp.apparent_encoding or "utf-8"  # tránh lỗi font tiếng Việt
            return resp.text
        except requests.RequestException as e:
            if attempt == retries:
                raise
            wait = 2 ** attempt  # backoff: 2s, 4s, 8s
            log.warning("Lỗi %s (lần %d), thử lại sau %ss", e, attempt, wait)
            time.sleep(wait)
    raise RuntimeError(f"Không tải được {url}")


def text_or_none(card, selector: str, sep: str = " "):
    el = card.select_one(selector)
    return el.get_text(sep, strip=True) if el else None


def parse_list_page(html: str, page_url: str, crawled_at: str) -> list[dict]:
    soup = BeautifulSoup(html, "lxml")
    records = []
    for card in soup.select(SELECTORS["card"]):
        link_el = card.select_one(SELECTORS["link"])
        url = urljoin(page_url, link_el["href"]) if link_el and link_el.has_attr("href") else ""
        records.append({
            "source": SOURCE,
            "job_id": hashlib.sha1(url.encode()).hexdigest()[:16] if url else "",
            "url": url,
            "title": text_or_none(card, SELECTORS["title"]) or "",
            "company": text_or_none(card, SELECTORS["company"]),
            "salary_raw": text_or_none(card, SELECTORS["salary"]),
            "location_raw": text_or_none(card, SELECTORS["location"], sep=" | "),
            "crawled_at": crawled_at,
        })
    return records


def write_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:  # "w": chạy lại cùng ngày thì ghi đè, không bị trùng
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")


def main() -> str:
    """Crawl và ghi landing. Trả về ingest_date để các bước sau dùng. Lỗi thì raise (Airflow sẽ biết và retry)."""
    now = datetime.now(timezone.utc)
    crawled_at = now.isoformat(timespec="seconds")
    ingest_date = now.strftime("%Y-%m-%d")

    first_url = LIST_URL.format(page=1)
    if not allowed_by_robots(first_url):
        raise RuntimeError(f"robots.txt không cho phép crawl {first_url}")

    all_records = []
    for page in range(1, MAX_PAGES + 1):
        url = LIST_URL.format(page=page)
        log.info("Đang tải %s", url)
        records = parse_list_page(fetch(url), url, crawled_at)
        log.info("  -> %d tin", len(records))
        if not records:
            log.warning("Không tìm thấy tin nào. Kiểm tra lại SELECTORS['card'] hoặc trang đã hết.")
            break
        all_records.extend(records)
        time.sleep(DELAY_SECONDS)

    valid, invalid = split_valid_invalid(all_records)
    partition = f"{SOURCE}/ingest_date={ingest_date}"
    if invalid:
        write_jsonl(PROJECT_ROOT / "data" / "quarantine" / partition / "bad.jsonl", invalid)
    if not valid:
        raise RuntimeError("Không có bản ghi hợp lệ nào, KHÔNG ghi đè landing")
    write_jsonl(PROJECT_ROOT / "data" / "landing" / partition / "jobs.jsonl", valid)

    log.info("Tổng: %d | Hợp lệ: %d | Lỗi: %d", len(all_records), len(valid), len(invalid))
    return ingest_date

if __name__ == "__main__":
    main()
