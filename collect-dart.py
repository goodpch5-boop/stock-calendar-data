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
  data/stocks.json      전 종목 검색용 (종목명, 종목코드, corp_code, 시장구분)
  data/ipo-events.json  공모 청약/납입 일정 (events.json 형식)
  data/disclosures.json 최근 공시 전체 목록 (앱이 관심종목으로 거름)

종목 정제(체크 24번):
  공공데이터포털 금융위원회_KRX상장종목정보(공공누리 제1유형, 출처표시)로
  현재 상장 목록을 받아 DART 목록과 종목코드로 대조한다. 대조에 없는
  상장폐지·합병 옛 회사, 스팩/기업인수목적, 우선주, ETF/ETN을 제외한다.
  인증키는 환경변수 DATA_GO_KR_API_KEY. 키가 없으면 이름 기준 제외만 하고
  대조 제외는 건너뛰며 경고를 stocks.json에 기록한다.

공모 일정(체크 17번):
  estkRs 표가 비면 기간을 넓혀 한 번 더 확인하고, 그래도 없으면
  증권신고서 원본(document.xml)에서 '청약기일/납입기일' 표기 옆 날짜만
  엄격히 추출한다. 확신이 없으면 일정에 넣지 않고 진단에만 남긴다.

공시 전부(체크 27번):
  list.json으로 최근 공시를 받아 종목코드 있는 것만 disclosures.json에
  발행한다. 하루 2회 수집(워크플로 cron 07:00/18:00 KST) 기준이라
  최근 7일치를 유지하면 앱이 아침·저녁으로 거를 수 있다.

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



# ---------- 체크 24번: 공공데이터포털 KRX상장종목정보 + 종목 정제 ----------

KRX_LISTED_URL = ("https://apis.data.go.kr/1160100/"
                  "GetKrxListedInfoService_V3/getItemInfo_V3")
KRX_ATTRIBUTION = ("본 저작물은 '금융위원회'에서 작성하여 공공누리 제1유형으로 "
                   "개방한 '금융위원회_KRX상장종목정보'를 이용하였으며, 해당 "
                   "저작물은 '금융위원회, www.data.go.kr'에서 무료로 "
                   "내려받으실 수 있습니다.")


def _krx_page(key, bas_dt, page_no, num_rows=5000):
    params = {"serviceKey": key, "resultType": "json", "numOfRows": num_rows,
              "pageNo": page_no, "basDt": bas_dt}
    url = KRX_LISTED_URL + "?" + urllib.parse.urlencode(params)
    req = urllib.request.Request(url, headers={"User-Agent": "stock-calendar-collector/0.2"})
    with urllib.request.build_opener(NoRedirect()).open(req, timeout=60) as resp:
        return json.loads(resp.read().decode("utf-8"))


def parse_krx_listed(payload):
    """공공데이터포털 응답에서 (행 목록, 전체건수) 추출. item이 dict일 수도 있다."""
    body = (payload.get("response") or {}).get("body") or {}
    items = ((body.get("items") or {}).get("item")) or []
    if isinstance(items, dict):
        items = [items]
    return items, int(body.get("totalCount") or 0)


def fetch_krx_listed(today=None):
    """최근 기준일자 상장종목 전체. 데이터는 영업일 하루 뒤 오후 1시 이후
    갱신되므로 오늘부터 최대 10일 거슬러 올라가며 비지 않은 날을 찾는다.
    키가 없으면 (None, 경고문)."""
    key = os.environ.get("DATA_GO_KR_API_KEY", "").strip()
    if not key:
        return None, "DATA_GO_KR_API_KEY 없음: KRX 대조(상장폐지 제거·시장구분) 건너뜀"
    today = today or date.today()
    for back in range(10):
        bas_dt = (today - timedelta(days=back)).strftime("%Y%m%d")
        rows, total = parse_krx_listed(_krx_page(key, bas_dt, 1))
        if not rows:
            continue
        page = 2
        while len(rows) < total and page <= 5:
            more, _ = parse_krx_listed(_krx_page(key, bas_dt, page))
            if not more:
                break
            rows += more
            page += 1
        return {"basDt": bas_dt, "rows": rows}, None
    return None, "KRX상장종목정보가 최근 10일 모두 비어 있음: 대조 건너뜀"


SPAC_RE = re.compile(r"스팩|기업인수목적")
ETF_RE = re.compile(r"ETF|ETN", re.IGNORECASE)
PREF_RE = re.compile(r"(우선주|[123]우[BC]?|우[BC])$")


def is_preferred(name, all_names):
    if PREF_RE.search(name):
        return True
    # '삼성전자우'처럼 보통주 이름+'우' 형태만 우선주로 본다.
    # '대우'처럼 보통주 이름 자체가 '우'로 끝나는 경우는 제외하지 않는다.
    return name.endswith("우") and name[:-1] in all_names


def clean_stocks(dart_listed, krx):
    """DART 상장 목록 정제. krx는 fetch_krx_listed 결과 dict 또는 None.
    반환: (정제 목록, 진단 dict)"""
    krx_by_code = {}
    if krx:
        for r in krx["rows"]:
            code = str(r.get("srtnCd", "")).strip()[-6:]
            if code:
                krx_by_code[code] = r
    all_names = {x["name"] for x in dart_listed}
    kept, removed = [], {"delisted": [], "spac": [], "preferred": [], "etf": []}
    for x in dart_listed:
        name, code = x["name"], x["stockCode"]
        if SPAC_RE.search(name):
            removed["spac"].append(name)
            continue
        if ETF_RE.search(name):
            removed["etf"].append(name)
            continue
        if is_preferred(name, all_names):
            removed["preferred"].append(name)
            continue
        if krx and code not in krx_by_code:
            removed["delisted"].append(f"{name}({code})")
            continue
        row = dict(x)
        if krx:
            k = krx_by_code[code]
            row["market"] = str(k.get("mrktCtg", "")).strip()  # KOSPI/KOSDAQ/KONEX
            row["isin"] = str(k.get("isinCd", "")).strip()
        kept.append(row)
    kept.sort(key=lambda x: x["name"])
    diag = {"krxApplied": bool(krx),
            "krxBasDt": krx["basDt"] if krx else None,
            "krxCount": len(krx_by_code),
            "removedCounts": {k: len(v) for k, v in removed.items()},
            "removedSamples": {k: v[:10] for k, v in removed.items()}}
    return kept, diag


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
    krx, warning = fetch_krx_listed()
    cleaned, diag = clean_stocks(listed, krx)
    out = {"source": "OPEN DART corpCode.xml + 금융위원회_KRX상장종목정보",
           "attribution": KRX_ATTRIBUTION,
           "collectedAt": date.today().isoformat(),
           "totalCorps": total, "dartListedCount": len(listed),
           "listedCount": len(cleaned), "cleaning": diag, "stocks": cleaned}
    if warning:
        out["warnings"] = [warning]
    return out



# ---------- 체크 17번: 증권신고서 원본에서 청약일/납입일 추출 ----------

# '청약기일' 같은 표기 바로 뒤(같은 표 행 안)에 있는 날짜만 인정한다.
# 표기 없이 날짜만 있으면 다른 일정일 수 있어 넣지 않는다.
IPO_LABELS = {"sbd": ("청약기일", "청약기간", "청약일"),
              "pymd": ("납입기일", "납입일")}


def extract_ipo_dates_from_text(text):
    """원본 텍스트에서 청약/납입 날짜 추출. 확신 없으면 빈 값.
    반환: {"sbd": [...], "pymd": [...], "evidence": {키: 표기 주변 원문}}"""
    flat = re.sub(r"\s+", " ", text or "")
    out = {"sbd": [], "pymd": [], "evidence": {}}
    for key, labels in IPO_LABELS.items():
        for label in labels:
            for m in re.finditer(re.escape(label), flat):
                window = flat[m.end():m.end() + 80]
                # 다음 표기(다른 항목)가 나오면 그 앞까지만 본다
                cut = re.search(r"[가-힣]{2,}(기일|기간|일자|예정일)\s*[:：]?", window)
                if cut:
                    window = window[:cut.start()]
                dates = parse_dates(window)
                if not dates:
                    continue
                # 청약 기간이 14일을 넘으면 다른 날짜를 잘못 읽은 것으로 본다
                if key == "sbd" and len(dates) > 1:
                    d0 = date.fromisoformat(dates[0])
                    d1 = date.fromisoformat(dates[-1])
                    if not (0 <= (d1 - d0).days <= 14):
                        continue
                out[key] = dates[:2] if key == "sbd" else dates[:1]
                out["evidence"][key] = (label + window[:60]).strip()
                break
            if out[key]:
                break
    return out


def fetch_document_text(rcept_no):
    """document.xml 원본 ZIP을 받아 태그를 벗긴 텍스트로."""
    with fetch("document.xml", {"rcept_no": rcept_no}) as resp:
        body = read_body(resp)
    zf = zipfile.ZipFile(io.BytesIO(body))
    parts = []
    for name in zf.namelist():
        raw = zf.read(name)
        for enc in ("utf-8", "euc-kr"):
            try:
                parts.append(raw.decode(enc))
                break
            except UnicodeDecodeError:
                continue
    text = "\n".join(parts)
    text = re.sub(r"<[^>]+>", " ", text)
    return text


def ipo_events_from_document(filing, today, diag):
    """estkRs가 빈 신고서 1건의 원본에서 일정 추출 시도."""
    name = filing.get("corp_name", "")
    rcept = filing.get("rcept_no", "")
    try:
        text = fetch_document_text(rcept)
    except Exception as e:  # 원본 다운로드 실패는 진단에만 남긴다
        diag.append({"corpName": name, "rceptNo": rcept,
                     "reason": f"원본 다운로드 실패: {type(e).__name__}"})
        return []
    got = extract_ipo_dates_from_text(text)
    if not got["sbd"] and not got["pymd"]:
        diag.append({"corpName": name, "rceptNo": rcept,
                     "reason": "원본에서 청약기일/납입기일 표기 옆 날짜를 못 찾음"})
        return []
    rows = [{"corp_code": filing.get("corp_code", ""), "corp_name": name,
             "rcept_no": rcept,
             "sbd": " ~ ".join(got["sbd"]), "pymd": " ".join(got["pymd"])}]
    events = ipo_events_from_estk(name, rows, today, diag)
    for e in events:
        e["source"] = "OPEN DART 증권신고서 원본(document.xml) 추출"
    if events:
        diag.append({"corpName": name, "rceptNo": rcept,
                     "reason": "원본 추출로 일정 생성",
                     "evidence": got["evidence"]})
    return events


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
    doc_budget = 80  # 원본 다운로드 상한 (호출 한도 보호)
    for f in latest_by_corp(filings):
        # 1차: 기존 기간으로 estkRs 확인
        attempts = [(fmt(bgn), fmt(end))]
        got_events = []
        for i, (b, e_) in enumerate(attempts):
            d = call_json("estkRs.json", {"corp_code": f["corp_code"],
                                          "bgn_de": b, "end_de": e_})
            status = str(d.get("status"))
            status_counts[status] = status_counts.get(status, 0) + 1
            rows = d.get("list", []) if status == "000" else []
            if rows:
                got_events = ipo_events_from_estk(
                    f.get("corp_name", ""), rows, end.isoformat(), diag)
                break
            diag.append({"corpName": f.get("corp_name", ""),
                         "rceptNo": f.get("rcept_no", ""),
                         "reason": (f"estkRs 비어 있음(시도{i + 1}, "
                                    f"status={status}, 기간 {b}~{e_})")})
            if i == 0:
                # 2차 재검증: 접수일 기준 기간 문제일 수 있어 1년으로 넓힌다
                attempts.append((fmt(end - timedelta(days=365)), fmt(end)))
        checked += 1
        if got_events:
            events += got_events
        elif doc_budget > 0:
            doc_budget -= 1
            events += ipo_events_from_document(f, end.isoformat(), diag)
        else:
            diag.append({"corpName": f.get("corp_name", ""),
                         "reason": "원본 다운로드 상한 도달로 건너뜀"})
    events.sort(key=lambda e: e["date"])
    reason_counts = {}
    for x in diag:
        reason_counts[x["reason"]] = reason_counts.get(x["reason"], 0) + 1
    return {"source": "OPEN DART list.json + estkRs.json + document.xml",
            "collectedAt": end.isoformat(), "lookbackDays": days,
            "filingsChecked": checked, "events": events,
            "diagnostics": {"estkStatusCounts": status_counts,
                            "reasonCounts": reason_counts, "details": diag}}



# ---------- 체크 27번: 최근 공시 전체 목록 ----------

def collect_disclosures(days=7, max_pages=60):
    """최근 days일 공시 중 종목코드 있는 것만. 페이지 상한으로 호출 한도 보호.
    list.json은 접수일(rcept_dt)만 주고 접수 시각은 주지 않는다."""
    end = date.today()
    bgn = end - timedelta(days=days)
    fmt = lambda d: d.strftime("%Y%m%d")
    rows, page, total_page = [], 1, 1
    while page <= min(total_page, max_pages):
        d = call_json("list.json", {"bgn_de": fmt(bgn), "end_de": fmt(end),
                                    "page_no": page, "page_count": 100})
        if d.get("status") != "000":
            raise RuntimeError(f"list.json status={d.get('status')} {d.get('message')}")
        total_page = int(d.get("total_page", 1))
        for x in d.get("list", []):
            code = (x.get("stock_code") or "").strip()
            if not code:
                continue
            rows.append({"corpName": x.get("corp_name", ""),
                         "stockCode": code,
                         "corpCode": x.get("corp_code", ""),
                         "reportName": x.get("report_nm", ""),
                         "rceptNo": x.get("rcept_no", ""),
                         "rceptDt": x.get("rcept_dt", ""),
                         "corpCls": x.get("corp_cls", ""),
                         "rm": x.get("rm", "")})
        page += 1
    rows.sort(key=lambda r: r["rceptNo"], reverse=True)
    return {"source": "OPEN DART list.json",
            "attribution": "출처: 금융감독원 전자공시시스템(Open DART)",
            "collectedAt": end.isoformat(), "lookbackDays": days,
            "pagesFetched": page - 1, "totalPages": total_page,
            "truncated": total_page > max_pages,
            "count": len(rows), "disclosures": rows}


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
    # 종목 정제: 상장폐지 중복, 스팩, 우선주, ETF 제외 + 시장구분
    dart = [{"name": "삼성물산", "stockCode": "028260", "corpCode": "00149655"},
            {"name": "삼성물산", "stockCode": "000830", "corpCode": "00126229"},
            {"name": "삼성스팩10호", "stockCode": "000001", "corpCode": "x"},
            {"name": "삼성전자", "stockCode": "005930", "corpCode": "00126380"},
            {"name": "삼성전자우", "stockCode": "005935", "corpCode": "00126380"},
            {"name": "예시ETF", "stockCode": "000002", "corpCode": "y"},
            {"name": "대우", "stockCode": "000003", "corpCode": "z"}]
    krx = {"basDt": "20261229", "rows": [
        {"srtnCd": "028260", "mrktCtg": "KOSPI", "isinCd": "KR7028260008"},
        {"srtnCd": "005930", "mrktCtg": "KOSPI", "isinCd": "KR7005930003"},
        {"srtnCd": "000003", "mrktCtg": "KOSDAQ", "isinCd": "KR7000003000"}]}
    kept, cdiag = clean_stocks(dart, krx)
    assert [k["name"] for k in kept] == ["대우", "삼성물산", "삼성전자"], kept
    assert kept[2]["market"] == "KOSPI"
    assert cdiag["removedCounts"] == {"delisted": 1, "spac": 1,
                                      "preferred": 1, "etf": 1}, cdiag
    kept2, _ = clean_stocks(dart, None)  # 키 없음: 대조 제외만 건너뜀
    assert len(kept2) == 4 and "market" not in kept2[0]
    # KRX 응답 파싱 (item dict 형태)
    rows, total = parse_krx_listed({"response": {"body": {
        "items": {"item": {"srtnCd": "005930"}}, "totalCount": 1}}})
    assert rows == [{"srtnCd": "005930"}] and total == 1
    # 원본 텍스트 추출: 표기 옆 날짜만 인정
    txt = ("공모개요 청약기일 2027년 01월 25일 ~ 2027년 01월 26일 "
           "납입기일 2027년 01월 28일 상장예정일 2027년 02월 05일")
    got = extract_ipo_dates_from_text(txt)
    assert got["sbd"] == ["2027-01-25", "2027-01-26"], got
    assert got["pymd"] == ["2027-01-28"], got
    assert extract_ipo_dates_from_text("날짜만 2027년 01월 25일 있음")["sbd"] == []
    far = extract_ipo_dates_from_text(
        "청약기일 2027년 01월 05일 ~ 2027년 03월 05일")
    assert far["sbd"] == [], far  # 기간이 너무 길면 버림
    print("self-test ok: 날짜 파싱, 정정 최신본, 종목 정제, KRX 파싱, 원본 추출")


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
    print(f"상장사 {stocks['listedCount']}개 (DART {stocks['dartListedCount']}개에서 정제)"
          f" / 전체 {stocks['totalCorps']}개")
    for w in stocks.get("warnings", []):
        print(f"::warning::{w}")
    ipo = collect_ipo(args.days)
    (DATA / "ipo-events.json").write_text(
        json.dumps(ipo, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"공모 일정 {len(ipo['events'])}건 (신고서 {ipo['filingsChecked']}건 확인)")
    disc = collect_disclosures()
    (DATA / "disclosures.json").write_text(
        json.dumps(disc, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    print(f"최근 공시 {disc['count']}건 (페이지 {disc['pagesFetched']}/{disc['totalPages']})")


if __name__ == "__main__":
    main()
