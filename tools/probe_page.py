"""Thăm dò một trang: requests nhận được gì? Trang tĩnh hay động?"""
import sys
from pathlib import Path

import requests
from bs4 import BeautifulSoup

url = sys.argv[1]
keyword = sys.argv[2] if len(sys.argv) > 2 else None
headers = {"User-Agent": "Mozilla/5.0 (personal data-engineering learning project)"}

resp = requests.get(url, headers=headers, timeout=30)
resp.encoding = resp.apparent_encoding or "utf-8"
html = resp.text
soup = BeautifulSoup(html, "lxml")

print("Status code :", resp.status_code)
print("Độ dài HTML :", len(html), "ký tự")
print("<title>     :", soup.title.get_text(strip=True) if soup.title else None)
print("Số thẻ <a>  :", len(soup.find_all("a")))

if keyword:
    print(f"Có chữ '{keyword}' trong HTML?:", keyword.lower() in html.lower())

out = Path("data/probe.html")
out.parent.mkdir(parents=True, exist_ok=True)
out.write_text(html, encoding="utf-8")
print("Đã lưu HTML vào", out, "để mở xem bằng VS Code")