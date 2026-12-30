#!/usr/bin/env python3
"""KRX KRICS 산업그룹별 종목코드 수집.

한국거래소 지수 사이트(index.krx.co.kr)의 KRICS 산업별 종목현황 페이지에서
산업그룹 24개의 종목코드 목록을 가져와 www/data/krics.json으로 저장한다.
분류는 매년 4월 정기 심사 뒤 바뀌므로, 그때 다시 실행하면 된다.
페이지 머리글의 섹터(산업그룹) 이름이 기대값과 다르면 그 그룹은 건너뛰고
경고를 남긴다(잘못된 분류를 앱에 넣지 않기 위해서다).
"""
import json
import re
import sys
import time
import urllib.request
from datetime import date
from pathlib import Path

BASE = "https://index.krx.co.kr/contents/MKD/03/0303/03030304/MKD03030304.jsp"
# (그룹코드, 섹터, 산업그룹) - KRX KRICS 산업분류 페이지 기준
GROUPS = [
    ("1010", "에너지화학", "에너지"),
    ("1020", "에너지화학", "기초 화학"),
    ("1030", "에너지화학", "유틸리티"),
    ("2010", "소재", "소재"),
    ("3010", "산업재", "자본재"),
    ("3020", "산업재", "배터리 및 전기 장비"),
    ("3030", "산업재", "기업서비스"),
    ("3040", "산업재", "무역 및 물류 서비스"),
    ("3050", "산업재", "복합 기업"),
    ("4010", "모빌리티", "자동차 및 부품"),
    ("4020", "모빌리티", "모빌리티 서비스"),
    ("5010", "정보기술", "IT 소프트웨어"),
    ("5020", "정보기술", "IT 하드웨어"),
    ("5030", "정보기술", "반도체 및 디스플레이"),
    ("5040", "정보기술", "IT 서비스"),
    ("6010", "금융 및 부동산", "금융"),
    ("6020", "금융 및 부동산", "부동산"),
    ("7010", "소비재", "필수소비재"),
    ("7020", "소비재", "자유소비재"),
    ("8010", "헬스케어", "헬스케어 제품 및 서비스"),
    ("8020", "헬스케어", "제약 및 바이오"),
    ("9010", "미디어·콘텐츠", "통신 서비스"),
    ("9020", "미디어·콘텐츠", "미디어"),
    ("9030", "미디어·콘텐츠", "콘텐츠"),
]
UA = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml",
    "Accept-Language": "ko-KR,ko;q=0.9",
    "Referer": "https://index.krx.co.kr/contents/MKD/03/0303/03030302/MKD03030302.jsp",
}


def fetch(url):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=30) as r:
        raw = r.read()
    for enc in ("utf-8", "euc-kr"):
        try:
            return raw.decode(enc)
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", "replace")


def strip_tags(html):
    text = re.sub(r"<script.*?</script>|<style.*?</style>", " ", html, flags=re.S | re.I)
    text = re.sub(r"<[^>]+>", "\n", text)
    return [ln.strip() for ln in text.splitlines() if ln.strip()]


def parse_group(html, sector, group):
    """페이지에서 머리글(섹터(그룹), 종목수)과 종목코드 목록을 뽑는다."""
    lines = strip_tags(html)
    header = f"{sector}({group})"
    # 소재처럼 섹터=그룹인 경우 머리글이 '소재'로만 나올 수 있다
    candidates = [header] + ([sector] if sector == group else [])
    count = None
    for i, ln in enumerate(lines):
        if ln in candidates and i + 1 < len(lines) and re.fullmatch(r"[\d,]+", lines[i + 1]):
            count = int(lines[i + 1].replace(",", ""))
            break
    codes = []
    seen = set()
    for ln in lines:
        if re.fullmatch(r"[0-9][0-9A-Z]{5}", ln) and ln not in seen:
            seen.add(ln)
            codes.append(ln)
    basis = None
    m = re.search(r"(20\d{2})/(\d{2})/(\d{2})", " ".join(lines[:20]))
    if m:
        basis = f"{m.group(1)}-{m.group(2)}-{m.group(3)}"
    return count, codes, basis


def main():
    out_groups = []
    warnings = []
    basis_dates = []
    total = 0
    for code, sector, group in GROUPS:
        url = f"{BASE}?krics_grp_cd={code}"
        try:
            html = fetch(url)
        except Exception as e:  # noqa: BLE001 - 수집 실패는 보고하고 계속
            warnings.append(f"{group}({code}) 요청 실패: {e}")
            continue
        count, codes, basis = parse_group(html, sector, group)
        if basis:
            basis_dates.append(basis)
        if count is None:
            warnings.append(f"{group}({code}) 머리글 '{sector}({group})'을 찾지 못해 건너뜀")
            continue
        if len(codes) != count:
            warnings.append(
                f"{group}({code}) 종목수 불일치: 머리글 {count} vs 수집 {len(codes)}")
        out_groups.append({"sector": sector, "group": group, "codes": codes})
        total += len(codes)
        print(f"{sector} > {group}: {len(codes)}종목")
        time.sleep(0.3)

    payload = {
        "source": "한국거래소 KRX KRICS 산업분류 (index.krx.co.kr)",
        "collectedAt": date.today().isoformat(),
        "basisDate": max(basis_dates) if basis_dates else None,
        "stockCount": total,
        "groups": out_groups,
        "warnings": warnings,
    }
    root = Path(__file__).resolve().parent
    # 앱 프로젝트(scripts/)에서는 www/data, GitHub 저장소에서는 data/에 쓴다.
    out = (root.parent / "www" / "data" / "krics.json") if root.name == "scripts" \
        else (root / "data" / "krics.json")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
                   encoding="utf-8")
    print(f"\n저장: {out} (그룹 {len(out_groups)}/24, 총 {total}종목, 기준일 {payload['basisDate']})")
    for w in warnings:
        print("경고:", w)
    return 0 if len(out_groups) == 24 else 1


if __name__ == "__main__":
    sys.exit(main())
