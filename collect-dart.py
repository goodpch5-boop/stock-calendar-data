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
  증권신고서 원본(document.xml) 표를 셀 단위로 파싱해 일반청약자
  청약기일과 납입기일을 라벨-값 대응으로 읽는다. 청약 기간이 달력 5일을 넘거나
  납입일이 청약 종료일 이전이면 버리고 진단에만 남긴다.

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
        sbd, pymd, problems = validate_ipo_dates(sbd, pymd)
        if problems and diag is not None:
            for problem in problems:
                diag.append({"corpName": name, "rceptNo": rcept,
                             "reason": f"검증 실패: {problem}"})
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



# ---------- 체크 17번: 증권신고서 원본 표에서 청약일/납입일 추출 ----------
#
# 2026-12-30 실수집에서 태그 제거 텍스트 추출이 틀린 날짜를 만들었다.
# 표를 펼치면 라벨이 먼저, 값이 뒤에 나와 옆 칸 값을 집기 때문이다.
# 그래서 document.xml의 TABLE/TR/TD 구조를 셀 단위로 파싱해
# 라벨 셀과 값 셀의 대응으로만 읽고, 검증 규칙을 어기면 버린다.

IPO_KNOWN_LABELS = ("청약기일", "청약기간", "납입기일", "청약공고일",
                    "배정공고일", "배정기준일", "상장예정일", "환불일")
IPO_INVESTORS = ("우리사주조합", "기관투자자", "일반청약자", "구주주")


def _norm(text):
    return re.sub(r"\s+", " ", text or "").strip()


def _local(tag):
    return tag.rsplit("}", 1)[-1].upper()


def extract_tables(xml_text):
    """document.xml에서 표 목록 추출. 표 = 행 목록, 행 = 셀 텍스트 목록.
    XML 파싱이 안 되면 정규식으로 TR/TD를 긁는다."""
    tables = []
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError:
        root = None
    if root is not None:
        def cell_text(cell):
            parts = []
            def walk(node):
                if node is not cell and _local(node.tag) == "TABLE":
                    return  # 중첩 표 텍스트는 바깥 셀에 섞지 않는다
                if node.text:
                    parts.append(node.text)
                for child in node:
                    walk(child)
                    if child.tail:
                        parts.append(child.tail)
            walk(cell)
            return _norm(" ".join(parts))
        def own_rows(table):
            rows = []
            def walk(node):
                for child in node:
                    tag = _local(child.tag)
                    if tag == "TABLE":
                        continue  # 중첩 표는 따로 수집된다
                    if tag == "TR":
                        cells = [cell_text(c) for c in child
                                 if _local(c.tag) in ("TD", "TH")]
                        if any(cells):
                            rows.append(cells)
                    else:
                        walk(child)
            walk(table)
            return rows
        for table in root.iter():
            if _local(table.tag) != "TABLE":
                continue
            rows = own_rows(table)
            if rows:
                tables.append(rows)
        if tables:
            return tables
    # 정규식 폴백: 표 경계는 무시하고 행 단위로만 모은다
    rows = []
    for tr in re.findall(r"<TR\b[^>]*>(.*?)</TR>", xml_text, re.I | re.S):
        cells = [_norm(re.sub(r"<[^>]+>", " ", c)) for c in
                 re.findall(r"<T[DH]\b[^>]*>(.*?)(?=</T[DH]>|<T[DH]\b|$)",
                            tr, re.I | re.S)]
        if any(cells):
            rows.append(cells)
    return [rows] if rows else []


def date_groups(text):
    """'2027.01.25 ~ 2027.01.26 2027.01.28' -> [[25,26],[28]] 날짜 그룹."""
    tokens = [(m.start(), m.end(), date(int(m.group(1)), int(m.group(2)),
                                         int(m.group(3))).isoformat())
              for m in DATE_RE.finditer(text or "")
              if _valid_date(m)]
    groups = []
    for i, (st, en, d) in enumerate(tokens):
        if i and groups and "~" in text[tokens[i - 1][1]:st] \
                and len(groups[-1]) == 1:
            groups[-1].append(d)
        else:
            groups.append([d])
    return groups


def _valid_date(m):
    try:
        date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
        return True
    except ValueError:
        return False


def validate_ipo_dates(sbd, pymd):
    """검증 규칙. 어긴 부분은 버리고 사유를 남긴다.
    - 청약 기간은 달력으로 최대 5일(보통 2영업일, 주말 포함해도 그 안)
    - 납입일은 청약 종료일 이후"""
    problems = []
    if sbd:
        span = (date.fromisoformat(sbd[-1]) - date.fromisoformat(sbd[0])).days
        if span < 0 or span > 4:
            problems.append(f"청약 기간 {span}일로 비정상({sbd[0]}~{sbd[-1]})이라 버림")
            sbd = []
    if pymd and sbd and pymd[0] <= sbd[-1]:
        problems.append(f"납입일 {pymd[0]}이 청약 종료일 {sbd[-1]} 이후가 아니라 버림")
        pymd = []
    return sbd, pymd, problems


def _rcept_date(rcept_dt):
    digits = re.sub(r"\D", "", rcept_dt or "")
    if len(digits) >= 8:
        try:
            return date(int(digits[:4]), int(digits[4:6]),
                        int(digits[6:8])).isoformat()
        except ValueError:
            return None
    return None


def extract_ipo_dates_from_tables(tables, rcept_dt=None):
    """표 셀 대응으로 일반청약자 청약기일과 납입기일 추출.

    2026-12-30 2차 실수집에서 '기타 투자위험' 같은 다른 표의
    일반청약자 언급 셀에서 옛 날짜를 잡았다. 그래서:
    - 청약일 후보는 '청약기일/청약기간' 라벨이 있는 표 안에서만 찾는다
    - 납입일이 잡힌 표(모집·매출 개요 표)를 기준점으로 우선한다
    - 날짜는 접수일 이후이고 납입일 이전인 것만 인정한다
    반환: {"sbd": [...], "pymd": [...], "evidence": {...}, "problems": [...]}"""
    out = {"sbd": [], "pymd": [], "evidence": {}, "problems": []}
    rcept = _rcept_date(rcept_dt)
    texts = [" ".join(cell for row in table for cell in row)
             for table in tables]

    def table_score(i):
        t = texts[i]
        score = 0
        if "청약기일" in t or "청약기간" in t:
            score += 3
        if "납입기일" in t:
            score += 3
        if "배정공고일" in t or "배정기준일" in t:
            score += 1
        if "모집" in t or "매출" in t:
            score += 1
        if "투자위험" in t:
            score -= 5
        return score

    def fresh(dates):
        return bool(dates) and (not rcept or dates[0] >= rcept)

    # --- 납입일 먼저: 라벨-값 대응이 있는 표 중 개요 표 우선 ---
    pymd_cands = []  # (표 점수, 날짜, 근거)
    for i, table in enumerate(tables):
        if "납입기일" not in texts[i] and "납입일" not in texts[i]:
            continue
        for row in table:
            for j in range(len(row) - 1):
                label_cell, value_cell = row[j], row[j + 1]
                labels = [lb for lb in IPO_KNOWN_LABELS if lb in label_cell]
                labels.sort(key=lambda lb: label_cell.index(lb))
                groups = date_groups(value_cell)
                if not labels or not groups:
                    continue
                if len(labels) >= 2 and len(groups) >= 2:
                    for lb, grp in zip(labels, groups):
                        if lb.startswith("납입") and fresh(grp[:1]):
                            pymd_cands.append((table_score(i), grp[:1],
                                               label_cell + " | " + value_cell))
                elif len(labels) == 1 and labels[0].startswith("납입") \
                        and fresh(groups[0][:1]):
                    pymd_cands.append((table_score(i), groups[0][:1],
                                       label_cell + " | " + value_cell))
        for r in range(len(table) - 1):
            header, values = table[r], table[r + 1]
            for c, cell in enumerate(header):
                if c >= len(values):
                    break
                dates = parse_dates(values[c])
                if cell.startswith("납입") and len(cell) <= 6 and fresh(dates[:1]):
                    pymd_cands.append((table_score(i), dates[:1],
                                       cell + " | " + values[c]))
    if pymd_cands:
        pymd_cands.sort(key=lambda x: -x[0])
        out["pymd"] = pymd_cands[0][1]
        out["evidence"]["pymd"] = pymd_cands[0][2][:80]
    pymd = out["pymd"][0] if out["pymd"] else None

    # --- 청약일: 청약기일 라벨이 있는 표 안에서만 후보 수집 ---
    sbd_cands = []  # (점수, 날짜 목록, 근거)

    def add_cand(score, dates, evidence):
        dates = list(dict.fromkeys(dates))[:2]
        if not fresh(dates):
            return
        if len(dates) == 2:
            span = (date.fromisoformat(dates[1])
                    - date.fromisoformat(dates[0])).days
            if span < 0 or span > 4:
                return
        if pymd and dates[-1] >= pymd:
            return
        sbd_cands.append((score + (10 if len(dates) == 2 else 0),
                          dates, evidence[:80]))

    for i, table in enumerate(tables):
        if "청약기일" not in texts[i] and "청약기간" not in texts[i]:
            continue  # 투자위험 등 다른 표는 후보에서 제외
        base = table_score(i)
        # 일반청약자 행 (개시일/종료일 구조 또는 일반공모 설명문)
        for r, row in enumerate(table):
            joined = " ".join(row)
            if "일반청약자" not in joined and "일반공모" not in joined:
                continue
            if "투자위험" in joined:
                continue
            seg = joined
            for marker in ("일반공모", "일반청약자"):
                if marker in seg:
                    seg = seg.split(marker, 1)[1]
                    break
            dates = parse_dates(seg)
            # 설명문이 길면 '청약은/청약기일' 뒤 날짜 범위만 인정
            if len(joined) > 200:
                m = re.search(r"청약(?:은|기일|기간)[^0-9]{0,10}", seg)
                dates = parse_dates(seg[m.end():]) if m else []
            if len(dates) == 1:
                # 하루만 잡히면 같은 표 다른 투자자 행과 대조해 종료일 보완
                for other in table:
                    oj = " ".join(other)
                    if any(iv in oj for iv in ("기관투자자", "우리사주조합")):
                        od = parse_dates(oj)
                        if len(od) >= 2 and od[0] == dates[0]:
                            dates = [dates[0], od[1]]
                            break
            add_cand(100 + base, dates, joined)
        # 라벨 셀/값 셀 대응
        for row in table:
            for j in range(len(row) - 1):
                label_cell, value_cell = row[j], row[j + 1]
                labels = [lb for lb in IPO_KNOWN_LABELS if lb in label_cell]
                labels.sort(key=lambda lb: label_cell.index(lb))
                groups = date_groups(value_cell)
                if not labels or not groups:
                    continue
                investors = [iv for iv in IPO_INVESTORS if iv in label_cell]
                investors.sort(key=lambda iv: label_cell.index(iv))
                if "일반청약자" in investors and len(groups) >= len(investors):
                    add_cand(90 + base,
                             groups[investors.index("일반청약자")],
                             label_cell + " | " + value_cell)
                    continue
                if len(labels) >= 2 and len(groups) >= 2:
                    for lb, grp in zip(labels, groups):
                        if (lb.startswith("청약기") or lb == "청약기간") \
                                and "우리사주" not in label_cell:
                            add_cand(70 + base, grp,
                                     label_cell + " | " + value_cell)
                elif len(labels) == 1:
                    lb = labels[0]
                    if (lb.startswith("청약기") or lb == "청약기간") \
                            and not any(iv in label_cell for iv in
                                        ("우리사주", "기관투자자", "구주주")):
                        add_cand(70 + base, groups[0],
                                 label_cell + " | " + value_cell)
        # 머리행/값행 열 대응
        for r in range(len(table) - 1):
            header, values = table[r], table[r + 1]
            for c, cell in enumerate(header):
                if c >= len(values):
                    break
                if cell in ("청약기일", "청약기간"):
                    add_cand(60 + base, parse_dates(values[c]),
                             cell + " | " + values[c])

    if sbd_cands:
        sbd_cands.sort(key=lambda x: -x[0])
        out["sbd"] = sbd_cands[0][1]
        out["evidence"]["sbd"] = sbd_cands[0][2]

    out["sbd"], out["pymd"], problems = validate_ipo_dates(out["sbd"], out["pymd"])
    out["problems"] = problems
    return out


def fetch_document_tables(rcept_no):
    """document.xml 원본 ZIP을 받아 표 구조로."""
    with fetch("document.xml", {"rcept_no": rcept_no}) as resp:
        body = read_body(resp)
    zf = zipfile.ZipFile(io.BytesIO(body))
    tables = []
    for name in zf.namelist():
        raw = zf.read(name)
        for enc in ("utf-8", "euc-kr"):
            try:
                tables += extract_tables(raw.decode(enc))
                break
            except UnicodeDecodeError:
                continue
    return tables


def ipo_events_from_document(filing, today, diag):
    """estkRs가 빈 신고서 1건의 원본 표에서 일정 추출 시도."""
    name = filing.get("corp_name", "")
    rcept = filing.get("rcept_no", "")
    try:
        tables = fetch_document_tables(rcept)
    except Exception as e:  # 원본 다운로드 실패는 진단에만 남긴다
        diag.append({"corpName": name, "rceptNo": rcept,
                     "reason": f"원본 다운로드 실패: {type(e).__name__}"})
        return []
    got = extract_ipo_dates_from_tables(tables, filing.get("rcept_dt"))
    for problem in got["problems"]:
        diag.append({"corpName": name, "rceptNo": rcept,
                     "reason": f"원본 추출 검증 실패: {problem}",
                     "evidence": got["evidence"]})
    if not got["sbd"] and not got["pymd"]:
        diag.append({"corpName": name, "rceptNo": rcept,
                     "reason": "원본 표에서 일반청약자 청약기일/납입기일을 못 찾음"})
        return []
    rows = [{"corp_code": filing.get("corp_code", ""), "corp_name": name,
             "rcept_no": rcept,
             "sbd": " ~ ".join(got["sbd"]), "pymd": " ".join(got["pymd"])}]
    events = ipo_events_from_estk(name, rows, today, diag)
    for e in events:
        e["source"] = "OPEN DART 증권신고서 원본(document.xml) 표 추출"
    if events:
        diag.append({"corpName": name, "rceptNo": rcept,
                     "reason": "원본 표 추출로 일정 생성",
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
    # 원본 표 추출: 범한메카텍 형태 (투자자별 행 + 라벨/값 쌓인 셀)
    tables = [
        [["청약기일", "우리사주조합", "개시일", "2027년 01월 25일 (월)",
          "종료일", "2027년 01월 25일 (월)"],
         ["", "기관투자자", "개시일", "2027년 01월 25일 (월)",
          "종료일", "2027년 01월 25일 (월)"],
         ["", "일반청약자", "개시일", "2027년 01월 25일 (월)",
          "종료일", "2027년 01월 26일 (화)"]],
        [["청약기일 납입기일 청약공고일 배정공고일 배정기준일",
          "2027.01.25 ~ 2027.01.26 2027.01.28 2027.01.28 2027.01.27"]],
    ]
    got = extract_ipo_dates_from_tables(tables)
    assert got["sbd"] == ["2027-01-25", "2027-01-26"], got  # 일반청약자 기준
    assert got["pymd"] == ["2027-01-28"], got  # 옆 칸(청약기간)을 집지 않음
    # 머리행/값행 열 대응
    got2 = extract_ipo_dates_from_tables(
        [[["납입기일", "청약공고일", "배정공고일"],
          ["2027-01-28", "2027-01-25", "2027-01-28"]]])
    assert got2["pymd"] == ["2027-01-28"], got2
    # XML 표 파싱
    xml = ("<DOCUMENT><TABLE><TR><TD>납입기일</TD><TD>2027년 01월 28일</TD></TR>"
           "</TABLE></DOCUMENT>")
    got3 = extract_ipo_dates_from_tables(extract_tables(xml))
    assert got3["pymd"] == ["2027-01-28"], got3
    # 검증: 아이텍 형태 납입일이 청약보다 앞이면 납입만 버림
    sbd, pymd, probs = validate_ipo_dates(
        ["2027-03-15", "2027-03-16"], ["2027-03-09"])
    assert sbd and pymd == [] and probs, (sbd, pymd, probs)
    # 검증: 한솔아이원스 형태 6일 청약은 버림
    sbd, pymd, probs = validate_ipo_dates(
        ["2027-01-21", "2027-01-26"], ["2027-01-28"])
    assert sbd == [] and probs, (sbd, probs)
    # 표기 없는 날짜만 있으면 아무것도 안 집음
    assert extract_ipo_dates_from_tables([[["2027년 01월 25일"]]])["sbd"] == []
    # 2차 실수집 재현: '기타 투자위험' 표의 일반청약자 언급/옛 날짜는 제외하고
    # 청약기일·납입기일이 있는 개요 표에서만 읽는다
    risk_tables = [
        [["기타 투자위험", "가. 상장이후 유통물량 출회에 따른 위험 "
          "일반청약자는 2026년 11월 13일 기준 보호예수 물량을 확인하시기 바랍니다"]],
        [["청약기일", "일반청약자", "개시일", "2027년 01월 25일 (월)",
          "종료일", "2027년 01월 26일 (화)"],
         ["납입기일", "2027년 01월 28일 (목)"]],
        [["기타 투자위험", "일반청약자 유의사항 2020년 11월 19일"]],
    ]
    got4 = extract_ipo_dates_from_tables(risk_tables, "20261228")
    assert got4["sbd"] == ["2027-01-25", "2027-01-26"], got4
    assert got4["pymd"] == ["2027-01-28"], got4
    # 아이텍 형태: 일반청약자 셀에 설명이 길게 붙고, 다른 표에 옛 납입일이 있음
    itech_tables = [
        [["청약기일", "청약기일은 구주주 청약 일정이며, 일반공모 청약은 "
          "2027년 03월 15일 ~ 2027년 03월 16일(2영업일간) 진행됩니다. "
          "일반청약자께서는 청약증거금을 납입하시기 바랍니다. " * 3],
         ["납입기일", "2027년 03월 18일"]],
        [["납입기일", "2026년 11월 30일"]],
    ]
    got5 = extract_ipo_dates_from_tables(itech_tables, "20261221")
    assert got5["sbd"] == ["2027-03-15", "2027-03-16"], got5
    assert got5["pymd"] == ["2027-03-18"], got5  # 접수일 이전 납입일 제외
    print("self-test ok: 날짜 파싱, 정정 최신본, 종목 정제, KRX 파싱, 원본 표 추출, 검증 규칙")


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
