#!/usr/bin/env python3
"""주식공시달력 알람 수집기 (2단계).

GitHub Actions에서 평일 5분 간격으로 돈다. DART에서 오늘(아침 첫
실행은 어제까지) 공시를 가져와 알람 서버 함수(/collect)에 넘긴다.
판정·중복 방지·발송은 서버 함수가 맡는다. 화면 데이터 수집
(collect-dart.py, 하루 2회)과는 별도이며 저장소에 파일을 남기지 않는다.

필요한 환경변수 (GitHub Secrets):
  DART_API_KEY            기존 수집기와 같은 OPEN DART 인증키
  COLLECTOR_SECRET        서버 함수 인증 공유 비밀값 (Supabase 비밀값과 같은 값)
  ALARM_SERVER_URL        알람 함수 주소 (.../functions/v1/alarm)
  ALARM_PUBLISHABLE_KEY   Supabase publishable(anon) 키

비밀값이 없으면 실행하지 않는다. 로그에는 건수만 남기고 키와
공시 본문은 남기지 않는다.
"""
import json
import os
import sys
import urllib.request
from datetime import datetime, timedelta, timezone

SEOUL = timezone(timedelta(hours=9))
DART_LIST_URL = "https://opendart.fss.or.kr/api/list.json"
MAX_PAGES = 15
PAGE_COUNT = 100


def require_env(name):
    value = os.environ.get(name, "").strip()
    if not value:
        print(f"{name} 환경변수가 없습니다. GitHub Secrets 등록을 확인하세요.")
        sys.exit(1)
    return value


def fetch_dart_page(api_key, bgn_de, end_de, page_no):
    params = urllib.parse.urlencode({
        "crtfc_key": api_key,
        "bgn_de": bgn_de,
        "end_de": end_de,
        "page_no": page_no,
        "page_count": PAGE_COUNT,
    })
    req = urllib.request.Request(f"{DART_LIST_URL}?{params}")
    with urllib.request.urlopen(req, timeout=30) as res:
        return json.loads(res.read().decode("utf-8"))


def collect_disclosures(api_key, now):
    # 아침 첫 실행(8시 전)은 전날 저녁 공시까지 덮고, 그 외에는 오늘만.
    # 서버가 본 공시를 기억하므로 같은 구간을 다시 보내도 중복이 없다.
    end = now.date()
    bgn = end - timedelta(days=1) if now.hour < 8 else end
    bgn_de, end_de = bgn.strftime("%Y%m%d"), end.strftime("%Y%m%d")
    disclosures = []
    for page in range(1, MAX_PAGES + 1):
        data = fetch_dart_page(api_key, bgn_de, end_de, page)
        status = data.get("status")
        if status == "013":  # 조회된 데이터가 없습니다
            break
        if status != "000":
            print(f"DART 조회 실패: status={status}")
            sys.exit(1)
        for row in data.get("list", []):
            stock_code = (row.get("stock_code") or "").strip()
            corp_cls = (row.get("corp_cls") or "").strip()
            if not stock_code or corp_cls not in ("Y", "K"):
                continue  # 유가증권·코스닥 상장 종목만 (코넥스 제외 정책 유지)
            disclosures.append({
                "rceptNo": (row.get("rcept_no") or "").strip(),
                "stockCode": stock_code,
                "corpName": (row.get("corp_name") or "").strip(),
                "title": (row.get("report_nm") or "").strip(),
                "rceptDt": (row.get("rcept_dt") or "").strip(),
            })
        if page >= int(data.get("total_page", 1)):
            break
    return disclosures


def post_to_server(url, publishable_key, collector_secret, disclosures):
    body = json.dumps({"disclosures": disclosures}).encode("utf-8")
    req = urllib.request.Request(
        url.rstrip("/") + "/collect",
        data=body,
        method="POST",
        headers={
            "Content-Type": "application/json",
            "apikey": publishable_key,
            "Authorization": f"Bearer {publishable_key}",
            "x-collector-secret": collector_secret,
        },
    )
    with urllib.request.urlopen(req, timeout=60) as res:
        return json.loads(res.read().decode("utf-8"))


def main():
    api_key = require_env("DART_API_KEY")
    collector_secret = require_env("COLLECTOR_SECRET")
    server_url = require_env("ALARM_SERVER_URL")
    publishable_key = require_env("ALARM_PUBLISHABLE_KEY")
    now = datetime.now(SEOUL)
    disclosures = collect_disclosures(api_key, now)
    print(f"DART 공시 {len(disclosures)}건을 서버에 넘깁니다.")
    result = post_to_server(server_url, publishable_key, collector_secret, disclosures)
    print("서버 응답:", json.dumps(result, ensure_ascii=False))
    if not result.get("ok"):
        sys.exit(1)


if __name__ == "__main__":
    main()
