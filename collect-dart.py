#!/usr/bin/env python3
"""OPEN DART 공모 일정 + 전 종목 목록 수집 파이프라인 초안.

사용법:
  DART_API_KEY=... python3 collect-dart.py --days 90
  python3 collect-dart.py --self-test   # 네트워크 없이 파서만 검증

인증키는 환경변수 DART_API_KEY에서 읽는다. 깃허브 Actions에서는
저장소 시크릿(secrets.DART_API_KEY)으로 전달한다.
키 값을 파일/로그/인자에 남기지 않는다.
환경변수가 없으면 Muse 보안 저장소(custom.opendart) surrogate 방식을
시도한다(로컬 개발용, 깃허브에서는 동작하지 않음).

산출물(기존 www/data/events.json 은 덮어쓰지 않음):
  data/stocks.json      전 종목 검색용 (종목명, 종목코드, corp_code)
  data/ipo-events.json  공모 청약/납입 일정 (events.json 형식)

정정공시 처리:
  공시검색에서 증권신고서(지분증권)만 추리고, 같은 corp_code 는
  접수번호(rcept_no)가 가장 큰 최신 공시만 남긴다. 정정공시([기재정정] 등)는
  접수번호가 새로 발급되므로 최신본이 자동으로 이긴다. estkRs 응답에서도
  같은 방식으로 최신 접수번호 행만 사용한다.
"""
import argparse
import io
import json
import os
import re
import sys
import urllib.parse
import urllib.request
import zipfile
import xml.etree.ElementTree as ET
from datetime import date, timedelta
from pathlib import Path

try:
    sys.path.insert(0, "/opt/muse/skills/custom-connector-setup/bin")
    from dynamic_credentials import read_json_response, read_response_body, url_with_surrogate_query_param
except ImportError:  # 깃허브 Actions 등 Muse 밖 환경
    read_json_response = read_response_body = url_with_surrogate_query_param = None

HOST = "opendart.fss.or.kr"
BASE = f"https://{HOST}/api"
ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        raise RuntimeError("redirect refused, verify the endpoint")


def fetch(path, params):
    key = os.environ.get("DART_API_KEY", "").strip()
    if key:
        params = {**params, "crtfc_key": key}
        qs = urllib.parse.urlencode(params)
        url = f"{BASE}/{path}?{qs}"
    elif url_with_surrogate_query_param is not None:
        qs = urllib.parse.urlencode(params)
        url = f"{BASE}/{path}" + (f"?{qs}" if qs else "")
        url = url_with_surrogate_query_param(url, "custom.opendart", allowed_hosts=[HOST])
    else:
        raise RuntimeError("DART_API_KEY 환경변수가 없습니다. 깃허브 시크릿 등록을 확인하세요.")
    req = urllib.request.Request(url, headers={"User-Agent": "stock-calendar-collector/0.1"})
    return urllib.request.build_opener(NoRedirect()).open(req, timeout=60)


def call_json(path, params):
    with fetch(path, params) as resp:
        if read_json_response is not None and not os.environ.get("DART_API_KEY"):
            return read_json_response(resp)
        return json.loads(resp.read().decode("utf-8"))


def read_body(resp):
    if read_response_body is not None and not os.environ.get("DART_API_KEY"):
        return read_response_body(resp)
    return resp.read()


DATE_RE = re.compile(r"(\d{4})\D{0,3}(\d{1,2})\D{0,3}(\d{1,2})")


def parse_dates(text):
    """'2027년 01월 05일 ~ 2027년 01월 06일' / '2027-01-05' 등에서 날짜 추출."""
    out = []
    for y, m, d in DATE_RE.findall(text or ""):
        try:
            out.append(date(int(y), int(m), int(d)).isoformat())
        except ValueError:
            pass
    return out


def latest_by_corp(rows):
    best = {}
    for r in rows:
        code = r.get("corp_code", "")
        if code not in best or r.get("rcept_no", "") > best[code].get("rcept_no", ""):
            best[code] = r
    return list(best.values())


def ipo_events_from_estk(corp_name, rows, today, diag=None):
    """estkRs 행들을 앱 events 형식으로 변환. 다가오는 청약/납입만.
    diag 리스트를 주면 행마다 왜 일정이 됐는지/걸러졌는지 기록한다."""
    events = []
    for r in latest_by_corp(rows):
        name = r.get("corp_name") or corp_name
        rcept = r.get("rcept_no", "")
        sbd = parse_dates(r.get("sbd", ""))
        pymd = parse_dates(r.get("pymd", ""))
        if diag is not None:
            if not sbd and not pymd:
                reason = "날짜 파싱 실패 또는 날짜 없음"
            elif (not sbd or sbd[-1] < today) and (not pymd or pymd[0] < today):
                reason = "청약·납입 모두 과거"
            else:
                reason = "일정 생성"
            diag.append({"corpName": name, "rceptNo": rcept,
                         "sbdRaw": r.get("sbd", ""), "pymdRaw": r.get("pymd", ""),
                         "sbd": sbd, "pymd": pymd, "reason": reason})
        if sbd and sbd[-1] >= today:
            events.append({
                "id": f"ipo-sub-{rcept}",
                "date": sbd[0],
                "endDate": sbd[-1] if len(sbd) > 1 else sbd[0],
                "timeKst": "청약 기간",
                "category": "공모",
                "confirmed": True,
                "title": f"{name} 공모 청약",
                "importance": 3,
                "industries": [], "marketWide": False,
                "issue": "공모 청약 경쟁률과 기관 수요예측 결과가 상장 초기 수급에 영향을 줄 수 있습니다.",
                "earnings": "조달 자금의 사용 계획이 중장기 실적 변수입니다. 증권신고서의 자금 사용 목적을 확인하세요.",
                "checks": ["공모가 확정 여부", "기관 수요예측 경쟁률", "의무보유확약 비율", "청약 경쟁률"],
                "source": "OPEN DART 증권신고서(지분증권)",
                "sourceUrl": f"https://dart.fss.or.kr/dsaf001/main.do?rcpNo={rcept}",
                "stocksDirect": [name],
                "stocksIndirect": [],
                "corpCode": r.get("corp_code", ""),
                "rceptNo": rcept,
            })
        if pymd and pymd[0] >= today:
            events.append({
                "id": f"ipo-pay-{rcept}",
                "date": pymd[0],
                "timeKst": "납입일",
                "category": "공모",
                "confirmed": True,
                "title": f"{name} 공모 납입일",
                "importance": 2,
                "industries": [], "marketWide": False,
                "issue": "납입 후 상장일이 확정되며, 상장일 수급 변동성이 커질 수 있습니다.",
                "earnings": "납입 자체의 실적 영향은 없습니다.",
                "checks": ["상장 예정일 공지", "환불일"],
                "source": "OPEN DART 증권신고서(지분증권)",
                "sourceUrl": f"https://dart.fss.or.kr/dsaf001/main.do?rcpNo={rcept}",
                "stocksDirect": [name],
                "stocksIndirect": [],
                "corpCode": r.get("corp_code", ""),
                "rceptNo": rcept,
            })
    return events


def collect_stocks():
    with fetch("corpCode.xml", {}) as resp:
        body = read_body(resp)
    zf = zipfile.ZipFile(io.BytesIO(body))
    root = ET.fromstring(zf.read(zf.namelist()[0]))
    total, listed = 0, []
    for item in root.iter("list"):
        total += 1
        stock = (item.findtext("stock_code") or "").strip()
        if stock:
            listed.append({"name": (item.findtext("corp_name") or "").strip(),
                           "stockCode": stock,
                           "corpCode": (item.findtext("corp_code") or "").strip()})
    listed.sort(key=lambda x: x["name"])
    return {"source": "OPEN DART corpCode.xml", "collectedAt": date.today().isoformat(),
            "totalCorps": total, "listedCount": len(listed), "stocks": listed}


def collect_ipo(days):
    end = date.today()
    bgn = end - timedelta(days=days)
    fmt = lambda d: d.strftime("%Y%m%d")
    filings, page = [], 1
    while True:
        d = call_json("list.json", {"bgn_de": fmt(bgn), "end_de": fmt(end),
                                    "pblntf_ty": "C", "page_no": page, "page_count": 100})
        if d.get("status") != "000":
            raise RuntimeError(f"list.json status={d.get('status')} {d.get('message')}")
        filings += [x for x in d.get("list", [])
                    if "증권신고서(지분증권)" in x.get("report_nm", "")]
        if page >= int(d.get("total_page", 1)):
            break
        page += 1
    events, checked, diag = [], 0, []
    status_counts = {}
    for f in latest_by_corp(filings):
        d = call_json("estkRs.json", {"corp_code": f["corp_code"],
                                      "bgn_de": fmt(bgn), "end_de": fmt(end)})
        checked += 1
        status = str(d.get("status"))
        status_counts[status] = status_counts.get(status, 0) + 1
        if status == "000":
            rows = d.get("list", [])
            if not rows:
                diag.append({"corpName": f.get("corp_name", ""), "reason": "estkRs 행 없음"})
            events += ipo_events_from_estk(f.get("corp_name", ""), rows,
                                           end.isoformat(), diag)
        else:
            diag.append({"corpName": f.get("corp_name", ""),
                         "reason": f"estkRs status={status} {d.get('message', '')}"})
    events.sort(key=lambda e: e["date"])
    reason_counts = {}
    for x in diag:
        reason_counts[x["reason"]] = reason_counts.get(x["reason"], 0) + 1
    return {"source": "OPEN DART list.json + estkRs.json",
            "collectedAt": end.isoformat(), "lookbackDays": days,
            "filingsChecked": checked, "events": events,
            "diagnostics": {"estkStatusCounts": status_counts,
                            "reasonCounts": reason_counts, "details": diag}}


def self_test():
    assert parse_dates("2027년 01월 05일 ~ 2027년 01월 06일") == ["2027-01-05", "2027-01-06"]
    assert parse_dates("2027-01-08") == ["2027-01-08"]
    rows = [
        {"corp_code": "00000001", "corp_name": "예시", "rcept_no": "20261201000001",
         "sbd": "2027년 01월 05일 ~ 2027년 01월 06일", "pymd": "2027년 01월 08일"},
        {"corp_code": "00000001", "corp_name": "예시", "rcept_no": "20261220000002",
         "sbd": "2027년 01월 12일 ~ 2027년 01월 13일", "pymd": "2027년 01월 15일"},
    ]
    diag = []
    ev = ipo_events_from_estk("예시", rows, "2026-12-30", diag)
    assert len(ev) == 2 and ev[0]["date"] == "2027-01-12", ev  # 정정 최신본만
    assert diag and diag[0]["reason"] == "일정 생성", diag
    past = [{"corp_code": "00000002", "corp_name": "과거", "rcept_no": "1",
             "sbd": "2026년 11월 01일 ~ 2026년 11월 02일", "pymd": "2026년 11월 04일"}]
    diag2 = []
    assert ipo_events_from_estk("과거", past, "2026-12-30", diag2) == []
    assert diag2[0]["reason"] == "청약·납입 모두 과거", diag2
    print("self-test ok: 날짜 파싱, 정정공시 최신본 선택, events 변환")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=90)
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args()
    if args.self_test:
        self_test()
        return
    DATA.mkdir(exist_ok=True)
    stocks = collect_stocks()
    (DATA / "stocks.json").write_text(
        json.dumps(stocks, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    print(f"상장사 {stocks['listedCount']}개 / 전체 {stocks['totalCorps']}개")
    ipo = collect_ipo(args.days)
    (DATA / "ipo-events.json").write_text(
        json.dumps(ipo, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"공모 일정 {len(ipo['events'])}건 (신고서 {ipo['filingsChecked']}건 확인)")


if __name__ == "__main__":
    main()
