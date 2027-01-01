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
  data/disclosures.json 최근 7일 공시 (앱 첫 화면용)
  data/disclosures-YYYY-MM.json 최근 1년 공시 월별 (오래된 공시 보기용)
  data/disclosures-index.json 월별 파일 목록
  data/periodic-YYYY.json 정기공시(사업·반기·분기보고서) 최근 3년 연도별
  data/periodic-index.json 정기공시 연도별 파일 목록
  data/ipo-doc-cache.json 공모 원본 추출 캐시 (증분 수집용)
  data/exclusion-report.json 단계·이유별 제외 건수와 점검 샘플 (확인용)

종목 정제(체크 24번):
  공공데이터포털 금융위원회_KRX상장종목정보(공공누리 제1유형, 출처표시)로
  현재 상장 목록을 받아 DART 목록과 종목코드로 대조한다. 대조에 없는
  상장폐지·합병 옛 회사, 스팩/기업인수목적, 우선주, ETF/ETN을 제외한다.
  인증키는 환경변수 DATA_GO_KR_API_KEY. 키가 없으면 이름 기준 제외만 하고
  대조 제외는 건너뛰며 경고를 stocks.json에 기록한다.

공모 일정(체크 17번/46번):
  estkRs 표가 비면 기간을 넓혀 한 번 더 확인하고, 그래도 없으면
  증권신고서 원본(document.xml) 표를 셀 단위로 파싱해 일반청약자
  청약기일과 납입기일을 라벨-값 대응으로 읽는다. 청약 기간이 달력 5일을 넘거나
  납입일이 청약 종료일 이전이면 버리고 진단에만 남긴다.
  대표주관회사(주관사)만 같은 원본 표에서 라벨-값 대응으로 뽑아
  이벤트 leadUnderwriters에 넣는다. 공동대표주관회사는 여러 개일 수 있고,
  공동주관회사·인수회사 전체 목록은 뽑지 않는다. 못 뽑으면 비워 둔다.

공시 전부(체크 27번/40번):
  list.json으로 공시를 받아 종목코드 있는 것만 발행한다. 최근 7일은
  disclosures.json(첫 화면용), 최근 1년은 월별 파일로 나눈다(관심종목
  한 종목을 골라 오래된 공시를 볼 때 해당 월만 읽으면 된다).
  정기공시(사업·반기·분기보고서)만은 JH님 결정(2026-12-31)으로
  최근 3년을 연도별 파일(periodic-YYYY.json)로 따로 보관한다.
  스팩 공모는 종목 정제와 같은 기준으로 제외한다(체크 38번).
  증분 수집: 공모 원본 추출은 접수번호 캐시로 건너뛰고, 공시는 기존
  월별 파일에 새로 받은 구간만 합친다.

정정공시 처리:
  공시검색에서 증권신고서(지분증권)만 추리고, 같은 corp_code 는
  접수번호(rcept_no)가 가장 큰 최신 공시만 남긴다. 정정공시([기재정정] 등)는
  접수번호가 새로 발급되므로 최신본이 자동으로 이긴다. estkRs 응답에서도
  같은 방식으로 최신 접수번호 행만 사용한다.
"""
import argparse
import http.client
import io
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
import xml.etree.ElementTree as ET
from datetime import date, datetime, timedelta, timezone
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
SEOUL_TZ = timezone(timedelta(hours=9), name="Asia/Seoul")


def seoul_now():
    """GitHub Actions 실행 서버 시간과 무관하게 한국 시간 기준."""
    return datetime.now(SEOUL_TZ)


def seoul_today():
    return seoul_now().date()


def collected_at_text():
    return seoul_now().isoformat(timespec="seconds")


# 데이터 누락 보고(체크 49번): 필터로 빠진 건수를 단계·이유별로 세고
# 점검 샘플을 남긴다. 앱 화면용이 아니라 JH님 확인용 보고 파일이다.
# 판단이 필요한 공시는 여기서 제외 대상으로 만들지 않는다. 정정공시와
# 원래 공시는 서로 다른 접수번호라 중복으로 세지 않는다.
EXCLUSION_REPORT = {"stages": {}}
_EXCLUSION_SAMPLE_CAP = 20


def reset_exclusion_report():
    EXCLUSION_REPORT["stages"] = {}


def _append_exclusion_sample(stage, reason, sample):
    stage_row = EXCLUSION_REPORT["stages"].setdefault(stage, {})
    row = stage_row.setdefault(reason, {"count": 0, "samples": []})
    if len(row["samples"]) >= _EXCLUSION_SAMPLE_CAP:
        return
    if isinstance(sample, dict):
        clean = {str(k): ("" if v is None else str(v))
                 for k, v in sample.items() if str(v or "").strip()}
    else:
        clean = {"name": str(sample)}
    clean.setdefault("stage", stage)
    clean.setdefault("reason", reason)
    row["samples"].append(clean)


def record_exclusion(stage, reason, sample=None, count=1):
    """제외 건수와 샘플을 기록한다. 샘플은 이유별 최대 20건만 보관한다."""
    if count <= 0:
        return
    stage_row = EXCLUSION_REPORT["stages"].setdefault(stage, {})
    row = stage_row.setdefault(reason, {"count": 0, "samples": []})
    row["count"] += int(count)
    if sample is not None:
        _append_exclusion_sample(stage, reason, sample)


def record_exclusion_samples(stage, reason, count, samples):
    """이미 집계된 건수와 샘플 목록을 한 번에 기록한다."""
    record_exclusion(stage, reason, count=count)
    for sample in samples or []:
        _append_exclusion_sample(stage, reason, sample)


def build_exclusion_report(failed_stages=None):
    """확인용 보고 구조를 만든다.

    reviewSamples는 이유를 골고루 섞어 최대 20건까지 뽑는다. 제외가
    10건 이상이면 가능한 한 10건 이상을 보여 JH님이 훑어볼 수 있게 한다.
    """
    stages = {}
    buckets = []
    total = 0
    for stage, reasons in EXCLUSION_REPORT["stages"].items():
        stages[stage] = {}
        for reason, row in reasons.items():
            samples = list(row.get("samples", []))[:_EXCLUSION_SAMPLE_CAP]
            stages[stage][reason] = {"count": int(row.get("count", 0)),
                                     "samples": samples}
            total += int(row.get("count", 0))
            if samples:
                buckets.append(samples)
    review = []
    index = 0
    while len(review) < 20:
        progressed = False
        for bucket in buckets:
            if index < len(bucket) and len(review) < 20:
                review.append(bucket[index])
                progressed = True
        if not progressed:
            break
        index += 1
    return {
        "version": 1,
        "generatedAt": collected_at_text(),
        "purpose": "수집 필터 제외 건수와 샘플 확인용. 앱 화면 표시용이 아님",
        "policy": {
            "sampleRule": "이유별 샘플을 보관하고, 점검 샘플은 이유를 섞어 최대 20건",
            "correctionRule": "정정공시와 원래 공시는 중복으로 제외하지 않음",
            "judgmentRule": "판단이 필요한 공시는 데이터에서 빼지 않음",
        },
        "totalExcluded": total,
        "failedStages": list(failed_stages or []),
        "stages": stages,
        "reviewSamples": review,
    }


def write_exclusion_report(failed_stages=None):
    DATA.mkdir(exist_ok=True)
    payload = build_exclusion_report(failed_stages)
    (DATA / "exclusion-report.json").write_text(
        json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")
    return payload


def parse_collected_date(value):
    """기존 날짜만 있는 collectedAt과 새 날짜·시각 형식을 모두 읽는다."""
    if not value:
        return None
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        raise RuntimeError("redirect refused, verify the endpoint")


# 2026-12-31 실수집(run #6)이 시간 초과 한 번에 전체가 죽었다.
# 모든 HTTP 요청은 간격을 늘려가며 재시도하고, 그래도 실패한 구간은
# 진단에 남긴 채 가능한 만큼만 수집한다(핵심 데이터는 기존 파일 유지).
HTTP_TIMEOUT = 90  # 초. 원본 ZIP·전 종목 목록처럼 큰 응답도 여유 있게
HTTP_ATTEMPTS = 4
HTTP_BACKOFF = (2, 5, 15)  # 재시도 전 대기(초)


def _retryable(exc):
    if isinstance(exc, urllib.error.HTTPError):
        return exc.code == 429 or exc.code >= 500
    return isinstance(exc, (urllib.error.URLError, TimeoutError,
                            ConnectionError, http.client.HTTPException))


def with_retry(fn, attempts=HTTP_ATTEMPTS, backoff=HTTP_BACKOFF,
               sleep=time.sleep):
    """fn()을 시간 초과/연결 오류/429/5xx 때 간격을 늘려 재시도한다.
    마지막 시도까지 실패하면 예외를 그대로 올린다."""
    for i in range(attempts):
        try:
            return fn()
        except Exception as e:
            if i == attempts - 1 or not _retryable(e):
                raise
            sleep(backoff[min(i, len(backoff) - 1)])


def _open(req):
    return urllib.request.build_opener(NoRedirect()).open(
        req, timeout=HTTP_TIMEOUT)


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
    return _open(req)


def fetch_body(path, params):
    """응답 본문까지 읽는 것까지 포함해 재시도한다(읽는 중 시간 초과 대비)."""
    def once():
        with fetch(path, params) as resp:
            return read_body(resp)
    return with_retry(once)


def call_json(path, params):
    def once():
        with fetch(path, params) as resp:
            if read_json_response is not None and not os.environ.get("DART_API_KEY"):
                return read_json_response(resp)
            return json.loads(resp.read().decode("utf-8"))
    return with_retry(once)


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


def ipo_events_from_estk(corp_name, rows, today, diag=None, underwriters=None):
    """estkRs 행들을 앱 events 형식으로 변환. 다가오는 청약/납입만.
    diag 리스트를 주면 행마다 왜 일정이 됐는지/걸러졌는지 기록한다.
    underwriters(대표주관회사 목록)가 있으면 각 이벤트에 붙인다."""
    events = []
    for r in latest_by_corp(rows):
        name = r.get("corp_name") or corp_name
        if SPAC_RE.search(name or ""):
            # 체크 38번: 스팩 공모는 종목 정제와 같은 기준으로 제외
            if diag is not None:
                diag.append({"corpName": name, "rceptNo": r.get("rcept_no", ""),
                             "reason": "스팩(기업인수목적) 공모 제외"})
            continue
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
    if underwriters:
        for e in events:
            e["leadUnderwriters"] = list(underwriters)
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
    def once():
        with _open(req) as resp:
            return json.loads(resp.read().decode("utf-8"))
    return with_retry(once)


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
    today = today or seoul_today()
    for back in range(10):
        bas_dt = (today - timedelta(days=back)).strftime("%Y%m%d")
        try:
            rows, total = parse_krx_listed(_krx_page(key, bas_dt, 1))
        except Exception as e:
            # 키가 있는데 연결이 실패한 경우: 대조 없는 목록으로 기존
            # 정제 목록을 덮으면 상장폐지 종목이 되살아나므로 실패로 올린다.
            raise RuntimeError(
                f"KRX상장종목정보 조회 실패({bas_dt}): {type(e).__name__}") from e
        if not rows:
            continue
        page = 2
        while len(rows) < total and page <= 5:
            try:
                more, _ = parse_krx_listed(_krx_page(key, bas_dt, page))
            except Exception as e:
                raise RuntimeError(
                    f"KRX상장종목정보 조회 실패({bas_dt} p{page}): "
                    f"{type(e).__name__}") from e
            if not more:
                break
            rows += more
            page += 1
        if len(rows) < total:
            raise RuntimeError(
                f"KRX상장종목정보가 {len(rows)}/{total}건만 수집됨: "
                "불완전한 대조로 기존 목록을 덮지 않음")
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
    kept, removed = [], {"delisted": [], "spac": [], "preferred": [],
                         "etf": [], "konex": []}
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
        if krx and str(krx_by_code[code].get("mrktCtg", "")).strip() \
                in ("KONEX", "코넥스"):
            removed["konex"].append(f"{name}({code})")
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
    body = fetch_body("corpCode.xml", {})
    zf = zipfile.ZipFile(io.BytesIO(body))
    root = ET.fromstring(zf.read(zf.namelist()[0]))
    total, listed = 0, []
    no_stock_code = 0
    no_stock_samples = []
    for item in root.iter("list"):
        total += 1
        stock = (item.findtext("stock_code") or "").strip()
        if stock:
            listed.append({"name": (item.findtext("corp_name") or "").strip(),
                           "stockCode": stock,
                           "corpCode": (item.findtext("corp_code") or "").strip()})
        else:
            no_stock_code += 1
            if len(no_stock_samples) < 10:
                no_stock_samples.append({
                    "name": (item.findtext("corp_name") or "").strip(),
                    "corpCode": (item.findtext("corp_code") or "").strip()})
    record_exclusion_samples("종목 목록 수집", "종목코드 없음(비상장 등)",
                             no_stock_code, no_stock_samples)
    krx, warning = fetch_krx_listed()
    cleaned, diag = clean_stocks(listed, krx)
    reason_names = {"delisted": "상장폐지·합병 옛 회사",
                    "spac": "스팩·기업인수목적",
                    "preferred": "우선주", "etf": "ETF·ETN",
                    "konex": "코넥스"}
    for key, reason in reason_names.items():
        record_exclusion_samples(
            "종목 목록 정제", reason,
            diag.get("removedCounts", {}).get(key, 0),
            diag.get("removedSamples", {}).get(key, []))
    out = {"source": "OPEN DART corpCode.xml + 금융위원회_KRX상장종목정보",
           "attribution": KRX_ATTRIBUTION,
           "collectedAt": collected_at_text(),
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


# ---------- 체크 46번: 대표주관회사(주관사)만 추출 ----------
#
# JH님 결정(2026-12-31): 공시가 주력이고, 공모는 주관사만 나오면 된다.
# 인수회사 전체 목록은 뽑지 않는다. 공동대표주관회사는 여러 개일 수 있다.
# 날짜 추출과 같은 원칙으로 표 셀의 라벨-값 대응에서만 읽고,
# 라벨이 든 긴 설명문 셀에서는 집지 않는다. 못 뽑으면 빈 목록이다.

LEAD_UNDERWRITER_LABELS = ("공동대표주관회사", "대표주관회사",
                           "공동대표주관사", "대표주관사")
_UNDERWRITER_REJECT = ("대표주관", "공동주관", "인수회사", "인수인",
                       "청약", "모집", "매출", "회사명", "구분", "주소",
                       "전화", "증권신고서", "이하")


def _clean_underwriter_name(chunk):
    """값 셀 조각 하나를 증권사 이름으로 정리. 이름이 아니면 None."""
    name = _norm(chunk)
    name = re.sub(r"\(이하[^)]*\)", "", name)
    name = re.sub(r"주식회사|\(주\)|㈜", "", name)
    name = name.replace("증권회사", "증권")
    name = _norm(name).strip(" :：·,;/()[]")
    if not (2 <= len(name) <= 30):
        return None
    if "증권" not in name and "금융투자" not in name:
        return None
    if any(w in name for w in _UNDERWRITER_REJECT):
        return None
    if re.search(r"\d{4}|\d+%", name):  # 날짜·비율이 든 셀은 이름이 아니다
        return None
    return name


def _parse_underwriter_value(value):
    """값 셀에서 대표주관회사 이름 목록. 쉼표·가운뎃점·'및'으로 나뉜
    공동대표주관회사와, 공백으로 나열된 경우를 받는다."""
    value = _norm(value)
    if not value or len(value) > 120:
        return []
    value = re.sub(r"\(이하[^)]*\)", "", value)
    names = []
    for part in re.split(r"[,·/;]|\s+및\s+", value):
        part = _norm(part)
        if not part:
            continue
        tokens = part.split(" ")
        if len(tokens) > 1 and sum(
                1 for t in tokens if "증권" in t or "금융투자" in t) > 1:
            # "NH투자증권 KB증권"처럼 공백 나열이면 토큰별로 본다
            for token in tokens:
                cleaned = _clean_underwriter_name(token)
                if cleaned and cleaned not in names:
                    names.append(cleaned)
            continue
        cleaned = _clean_underwriter_name(part)
        if cleaned and cleaned not in names:
            names.append(cleaned)
    return names


def extract_lead_underwriters(tables):
    """표 셀 대응으로 대표주관회사 이름 추출. 반환: (이름 목록, 근거).

    인정하는 형태:
    - [대표주관회사 | NH투자증권] 옆 칸 대응 (구분/회사명 표 포함)
    - [대표주관회사 | 인수회사] / [NH투자증권 | ...] 머리행·값행 대응
    - 한 셀에 "대표주관회사: NH투자증권"으로 적힌 경우
    공동주관회사·인수회사 라벨은 대표주관회사가 아니므로 제외한다."""
    names, evidence = [], []

    def add(found, cell):
        for name in found:
            if name not in names and len(names) < 5:
                names.append(name)
                evidence.append(cell[:80])

    for table in tables:
        for r, row in enumerate(table):
            for j, cell in enumerate(row):
                label = re.sub(r"\s+", "", cell or "")
                matched = None
                for lb in LEAD_UNDERWRITER_LABELS:
                    if label == lb or label == lb + "명":
                        matched = lb
                        break
                if matched is None:
                    # 한 셀 표기: 라벨 뒤에 이름이 바로 붙은 짧은 셀만
                    for lb in LEAD_UNDERWRITER_LABELS:
                        if label.startswith(lb) and len(label) <= len(lb) + 32 \
                                and "인수회사" not in label \
                                and "공동주관회사" not in label:
                            rest = label[len(lb):].lstrip(":：")
                            if rest.startswith("명"):
                                rest = rest[1:].lstrip(":：")
                            if rest:
                                add(_parse_underwriter_value(rest), cell)
                            break
                    continue
                # 옆 칸 값
                if j + 1 < len(row):
                    add(_parse_underwriter_value(row[j + 1]),
                        cell + " | " + row[j + 1])
                # 아래 칸 값 (머리행/값행 구조)
                if r + 1 < len(table) and j < len(table[r + 1]):
                    add(_parse_underwriter_value(table[r + 1][j]),
                        cell + " | " + table[r + 1][j])
    return names, " / ".join(evidence)


def fetch_document_tables(rcept_no):
    """document.xml 원본 ZIP을 받아 표 구조로."""
    body = fetch_body("document.xml", {"rcept_no": rcept_no})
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


def _cache_needs_refresh(got):
    """주관사 추출(46번) 전에 만든 캐시 항목은 leadUnderwriters 키가
    없으므로 원본을 다시 뽑아야 한다. 빈 목록이어도 키가 있으면
    이미 확인한 것으로 본다."""
    return got is not None and "leadUnderwriters" not in got


def _document_extraction(filing, diag, cache=None, allow_download=True):
    """원본 추출 결과(청약일·납입일·대표주관회사). 캐시가 최신이면
    다운로드 없이 쓰고, 주관사 키가 없는 옛 캐시는 다시 뽑는다.
    다운로드가 실패하면 옛 캐시(있으면)를 그대로 돌려줘 일정은 살린다.
    다운로드 실패 자체는 캐시하지 않아 다음 수집에서 재시도한다."""
    name = filing.get("corp_name", "")
    rcept = filing.get("rcept_no", "")
    cached = cache.get(rcept) if cache is not None else None
    if cached is not None and not _cache_needs_refresh(cached):
        return cached
    if not allow_download:
        return cached
    try:
        tables = fetch_document_tables(rcept)
    except Exception as e:  # 원본 다운로드 실패는 진단에만 남긴다
        diag.append({"corpName": name, "rceptNo": rcept,
                     "reason": f"원본 다운로드 실패: {type(e).__name__}"})
        return cached
    got = extract_ipo_dates_from_tables(tables, filing.get("rcept_dt"))
    underwriters, evidence = extract_lead_underwriters(tables)
    got["leadUnderwriters"] = underwriters
    if evidence:
        got["evidence"]["leadUnderwriters"] = evidence[:160]
    if cache is not None:
        cache[rcept] = got
    return got


def ipo_events_from_document(filing, today, diag, cache=None,
                             allow_download=True):
    """estkRs가 빈 신고서 1건의 원본 표에서 일정 추출 시도.
    cache(접수번호 -> 추출 결과)가 있으면 원본을 다시 받지 않는다.
    단, 주관사 키가 없는 옛 캐시는 다시 뽑는다(체크 46번).
    정정공시는 접수번호가 새로 발급되므로 자동으로 다시 추출된다."""
    name = filing.get("corp_name", "")
    rcept = filing.get("rcept_no", "")
    got = _document_extraction(filing, diag, cache, allow_download)
    if got is None:
        return []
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
    events = ipo_events_from_estk(name, rows, today, diag,
                                  underwriters=got.get("leadUnderwriters"))
    for e in events:
        e["source"] = "OPEN DART 증권신고서 원본(document.xml) 표 추출"
    if events:
        diag.append({"corpName": name, "rceptNo": rcept,
                     "reason": "원본 표 추출로 일정 생성",
                     "evidence": got["evidence"]})
    return events


def collect_ipo(days):
    end = seoul_today()
    bgn = end - timedelta(days=days)
    fmt = lambda d: d.strftime("%Y%m%d")
    filings, page = [], 1
    failures = []
    while True:
        try:
            d = call_json("list.json", {"bgn_de": fmt(bgn), "end_de": fmt(end),
                                        "pblntf_ty": "C", "page_no": page,
                                        "page_count": 100})
        except Exception as e:
            failures.append(f"공모 신고서 목록 p{page} 조회 실패: "
                            f"{type(e).__name__}")
            break  # 모은 만큼만 진행, 실패는 진단에 남긴다
        if d.get("status") != "000":
            failures.append(f"공모 신고서 목록 p{page} status="
                            f"{d.get('status')} {d.get('message')}")
            break
        filings += [x for x in d.get("list", [])
                    if "증권신고서(지분증권)" in x.get("report_nm", "")]
        if page >= int(d.get("total_page", 1)):
            break
        page += 1
    if failures and not filings:
        # 아무것도 못 모았으면 빈 일정으로 기존 파일을 덮지 않는다
        raise RuntimeError("; ".join(failures))
    events, checked, diag = [], 0, []
    status_counts = {}
    doc_budget = 80  # 원본 다운로드 상한 (호출 한도 보호)
    # 증분 수집: 이미 추출한 원본은 접수번호 캐시로 건너뛴다.
    # 캐시 파일은 data/에 커밋되어 다음 실행(체크아웃)에 그대로 남는다.
    cache_path = DATA / "ipo-doc-cache.json"
    cache = {}
    if cache_path.exists():
        try:
            cache = json.loads(cache_path.read_text(encoding="utf-8"))
        except (ValueError, OSError):
            cache = {}
    spac_skipped = 0
    for f in latest_by_corp(filings):
        if SPAC_RE.search(f.get("corp_name", "") or ""):
            spac_skipped += 1
            diag.append({"corpName": f.get("corp_name", ""),
                         "rceptNo": f.get("rcept_no", ""),
                         "reason": "스팩(기업인수목적) 공모 제외"})
            continue
        cached = cache.get(f.get("rcept_no", ""))
        if cached and (cached.get("sbd") or cached.get("pymd")):
            # 날짜를 이미 뽑은 원본은 estkRs 확인도 건너뛴다.
            # 단, 주관사 키가 없는 옛 캐시는 원본을 다시 뽑는다(46번).
            checked += 1
            allow = True
            if _cache_needs_refresh(cached):
                allow = doc_budget > 0
                if allow:
                    doc_budget -= 1
            events += ipo_events_from_document(f, end.isoformat(), diag,
                                               cache, allow_download=allow)
            continue
        # 1차: 기존 기간으로 estkRs 확인
        attempts = [(fmt(bgn), fmt(end))]
        got_events = []
        for i, (b, e_) in enumerate(attempts):
            try:
                d = call_json("estkRs.json", {"corp_code": f["corp_code"],
                                              "bgn_de": b, "end_de": e_})
            except Exception as e:
                diag.append({"corpName": f.get("corp_name", ""),
                             "rceptNo": f.get("rcept_no", ""),
                             "reason": f"estkRs 조회 실패: {type(e).__name__}"})
                break  # 원본 추출로 넘어간다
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
            # 일정은 estkRs로 잡혀도 주관사는 원본에서만 뽑는다(46번).
            # 캐시에 있으면 다운로드 없이, 없으면 예산 안에서 원본을
            # 확인한다. 실패해도 일정 자체는 그대로 둔다.
            entry = cache.get(f.get("rcept_no", ""))
            if entry is not None and not _cache_needs_refresh(entry):
                names = entry.get("leadUnderwriters") or []
            elif doc_budget > 0:
                doc_budget -= 1
                got_doc = _document_extraction(f, diag, cache)
                names = (got_doc or {}).get("leadUnderwriters") or []
            else:
                names = []
            if names:
                for e in got_events:
                    e["leadUnderwriters"] = list(names)
            events += got_events
        elif f.get("rcept_no", "") in cache:
            # 추출했지만 날짜가 없던 원본: 캐시 결과만 사용.
            # 주관사 키가 없는 옛 캐시면 예산 안에서 다시 뽑는다.
            entry = cache[f.get("rcept_no", "")]
            allow = True
            if _cache_needs_refresh(entry):
                allow = doc_budget > 0
                if allow:
                    doc_budget -= 1
            events += ipo_events_from_document(f, end.isoformat(), diag,
                                               cache, allow_download=allow)
        elif doc_budget > 0:
            doc_budget -= 1
            events += ipo_events_from_document(f, end.isoformat(), diag, cache)
        else:
            diag.append({"corpName": f.get("corp_name", ""),
                         "reason": "원본 다운로드 상한 도달로 건너뜀"})
    # 캐시 정리: 접수일이 180일보다 오래된 항목은 버린다
    cutoff = (end - timedelta(days=180)).strftime("%Y%m%d")
    cache = {k: v for k, v in cache.items() if k[:8] >= cutoff}
    DATA.mkdir(exist_ok=True)
    cache_path.write_text(json.dumps(cache, ensure_ascii=False),
                          encoding="utf-8")
    events.sort(key=lambda e: e["date"])
    reason_counts = {}
    for x in diag:
        reason_counts[x["reason"]] = reason_counts.get(x["reason"], 0) + 1
    # 공모 진단 중 실제 제외·미생성 사유만 누락 보고에 옮긴다.
    # 일정 생성 같은 성공 기록은 제외로 세지 않는다.
    for x in diag:
        reason = str(x.get("reason", ""))
        if any(word in reason for word in
               ("제외", "과거", "못 찾음", "상한 도달")):
            record_exclusion("공모 일정 수집", reason, {
                "name": x.get("corpName", ""), "rceptNo": x.get("rceptNo", "")})
    return {"source": "OPEN DART list.json + estkRs.json + document.xml",
            "collectedAt": collected_at_text(), "lookbackDays": days,
            "filingsChecked": checked, "spacSkipped": spac_skipped,
            "docCacheSize": len(cache), "events": events,
            "diagnostics": {"estkStatusCounts": status_counts,
                            "failures": failures,
                            "reasonCounts": reason_counts, "details": diag}}



# ---------- 체크 27번/40번: 공시 목록 (최근 7일 + 1년 월별) ----------
#
# 2026-12-30 실측: 최근 7일 2,872건이 621KB(50페이지)였다.
# 1년치를 한 파일로 만들면 약 15만 건·18MB가 되어 앱이 첫 화면에서
# 읽기엔 크다. 그래서:
# - disclosures.json: 최근 7일 전체 필드 (기존 형식 유지, 첫 화면용)
# - disclosures-YYYY-MM.json: 최근 1년(12개월)을 월별로 나눈 축소 필드
#   (종목명·corpCode 등은 앱이 종목 목록에서 찾는다). 한 달 약 12,300건,
#   약 1.5MB(gzip 약 150KB), 12개 파일 합계 약 18MB. 관심종목 한 종목을
#   골라 오래된 공시를 볼 때 해당 월 파일만 읽으면 된다.
# 증분 수집: 기존 월별 파일이 있으면 마지막 수집일-2일부터만 새로 받아
# 합친다(겹치는 구간은 접수번호로 중복 제거). 보관 기간을 늘린 직후처럼
# 기존 아카이브가 보관 시작일보다 늦게 시작하면 부족한 앞 구간만 따로
# 백필한다. 백필은 30일 구간으로 나눠 받는다(긴 기간 한 번 조회 제한과
# 페이지 상한 회피). 첫 백필은 약 2,600페이지로 호출 한도 20,000/일 안.
# 정정공시는 접수번호가 새로 발급되므로 새 행으로 들어오고, 옛 행은
# 앱의 최종보고서 필터가 거른다.

DISC_KEEP_DAYS = 365
DISC_RECENT_DAYS = 7


def _disc_month(rcept_dt):
    digits = re.sub(r"\D", "", rcept_dt or "")
    return f"{digits[:4]}-{digits[4:6]}" if len(digits) >= 6 else None


def _trim_disc(row):
    return {"stockCode": row["stockCode"],
            "reportName": (row.get("reportName") or "").strip(),
            "rceptNo": row["rceptNo"], "rceptDt": row["rceptDt"]}


def merge_disclosures(existing, new_rows, cutoff_dt, report_stage=None):
    """기존 행 + 새 행을 접수번호로 중복 제거해 합치고 cutoff 이전은 버린다.

    report_stage가 있으면 완전 중복(같은 접수번호)과 보관 기간 만료를
    누락 보고에 기록한다. 정정공시는 접수번호가 달라 중복이 아니다.
    """
    by_no = {}
    for r in list(existing) + list(new_rows):
        rcept_no = r["rceptNo"]
        if rcept_no in by_no and report_stage:
            record_exclusion(report_stage, "완전 중복(같은 접수번호)", {
                "name": r.get("corpName", ""), "stockCode": r.get("stockCode", ""),
                "reportName": r.get("reportName", ""), "rceptNo": rcept_no,
                "rceptDt": r.get("rceptDt", "")})
        by_no[rcept_no] = r
    rows = []
    for r in by_no.values():
        if r["rceptDt"] >= cutoff_dt:
            rows.append(r)
        elif report_stage:
            record_exclusion(report_stage, "보관 기간 만료", {
                "name": r.get("corpName", ""), "stockCode": r.get("stockCode", ""),
                "reportName": r.get("reportName", ""),
                "rceptNo": r.get("rceptNo", ""), "rceptDt": r.get("rceptDt", "")})
    rows.sort(key=lambda r: r["rceptNo"], reverse=True)
    return rows


def split_disclosures_by_month(rows):
    months = {}
    for r in rows:
        m = _disc_month(r["rceptDt"])
        if m:
            months.setdefault(m, []).append(_trim_disc(r))
    return months


def _fetch_disclosure_rows(bgn, end, max_pages, pblntf_ty=None,
                           failures=None):
    """구간 공시 조회. 한 페이지가 끝내 실패하면 모은 만큼만 반환하고
    failures에 남긴다(전체 수집이 죽지 않게)."""
    fmt = lambda d: d.strftime("%Y%m%d")
    rows, page, total_page = [], 1, 1
    while page <= min(total_page, max_pages):
        params = {"bgn_de": fmt(bgn), "end_de": fmt(end),
                  "page_no": page, "page_count": 100}
        if pblntf_ty:
            params["pblntf_ty"] = pblntf_ty
        try:
            d = call_json("list.json", params)
        except Exception as e:
            if failures is not None:
                failures.append(f"{fmt(bgn)}~{fmt(end)} p{page} 조회 실패: "
                                f"{type(e).__name__}")
            break
        if d.get("status") != "000":
            if failures is not None:
                failures.append(f"{fmt(bgn)}~{fmt(end)} p{page} status="
                                f"{d.get('status')} {d.get('message')}")
            break
        total_page = int(d.get("total_page", 1))
        for x in d.get("list", []):
            code = (x.get("stock_code") or "").strip()
            if not code:
                record_exclusion("공시 수집", "종목코드 없음", {
                    "name": x.get("corp_name", ""),
                    "reportName": x.get("report_nm", ""),
                    "rceptNo": x.get("rcept_no", ""),
                    "rceptDt": x.get("rcept_dt", "")})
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
    return rows, page - 1, total_page


def _fetch_disclosure_rows_chunked(bgn, end, chunk_days=30,
                                   max_pages_per_chunk=300):
    """긴 구간을 chunk_days 단위로 나눠 받는다(백필용).
    한 달 공시가 약 12,300건이라 구간당 약 130페이지, 상한 300페이지면
    정기보고서 시즌에도 여유가 있다."""
    rows, pages, total_page, truncated = [], 0, 0, False
    failures = []
    cur = bgn
    while cur <= end:
        chunk_end = min(end, cur + timedelta(days=chunk_days - 1))
        got, fetched, chunk_total = _fetch_disclosure_rows(
            cur, chunk_end, max_pages_per_chunk, failures=failures)
        rows += got
        pages += fetched
        total_page += chunk_total
        truncated = truncated or chunk_total > max_pages_per_chunk
        cur = chunk_end + timedelta(days=1)
    return rows, pages, total_page, truncated, failures


def disclosure_fetch_windows(cutoff, end, last_collected, existing_oldest):
    """이번 실행에서 새로 받아야 할 구간 목록.

    - 기존 아카이브가 없으면 보관 기간 전체를 백필한다.
    - 아카이브가 보관 시작일보다 한참 늦게 시작하면(보관 기간을 늘린
      직후 등) 부족한 앞 구간만 백필한다. 가장 오래된 행이 시작일
      근처(7일 안)면 이미 채워진 것으로 본다.
    - 최근 구간은 마지막 수집일 이틀 전부터 받는다(늦게 등록되는 공시
      대비). 단, 최근 7일 파일이 비지 않게 최소 7일 구간은 항상 받는다.
    """
    if not existing_oldest or not last_collected:
        return [(cutoff, end)]
    windows = []
    if existing_oldest > cutoff + timedelta(days=7):
        windows.append((cutoff, min(end, existing_oldest - timedelta(days=1))))
    recent_bgn = max(cutoff, min(last_collected - timedelta(days=2),
                                 end - timedelta(days=DISC_RECENT_DAYS)))
    windows.append((recent_bgn, end))
    return windows


def collect_disclosures(keep_days=DISC_KEEP_DAYS):
    """최근 7일 파일 + 1년 월별 파일을 만들어 data/에 직접 쓴다.
    반환: 최근 7일 dict(기존 disclosures.json 형식)."""
    end = seoul_today()
    cutoff = end - timedelta(days=keep_days)
    cutoff_dt = cutoff.strftime("%Y%m%d")
    # 기존 월별 파일 읽기 (증분 수집의 바탕)
    existing, last_collected = [], None
    index_path = DATA / "disclosures-index.json"
    if index_path.exists():
        try:
            idx = json.loads(index_path.read_text(encoding="utf-8"))
            last_collected = idx.get("collectedAt")
            for m in idx.get("months", []):
                p = DATA / f"disclosures-{m['month']}.json"
                if p.exists():
                    existing += json.loads(
                        p.read_text(encoding="utf-8")).get("disclosures", [])
        except (ValueError, OSError):
            existing, last_collected = [], None
    existing_oldest = None
    if existing:
        oldest_dt = min(r["rceptDt"] for r in existing)
        existing_oldest = date(int(oldest_dt[:4]), int(oldest_dt[4:6]),
                               int(oldest_dt[6:8]))
    last_date = (parse_collected_date(last_collected)
                 if existing and last_collected else None)
    new_rows, pages, total_page, truncated = [], 0, 0, False
    failures = []
    for bgn, win_end in disclosure_fetch_windows(
            cutoff, end, last_date, existing_oldest):
        got, fetched, win_total, win_trunc, win_fail = \
            _fetch_disclosure_rows_chunked(bgn, win_end)
        new_rows += got
        pages += fetched
        total_page += win_total
        truncated = truncated or win_trunc
        failures += win_fail
    if failures and not new_rows and not existing:
        # 아무것도 못 모았으면 빈 아카이브로 기존 파일을 덮지 않는다
        raise RuntimeError("공시 수집 실패: " + "; ".join(failures[:3]))
    merged = merge_disclosures(existing, new_rows, cutoff_dt,
                               report_stage="공시 병합")
    months = split_disclosures_by_month(merged)
    DATA.mkdir(exist_ok=True)
    index_months = []
    for month in sorted(months):
        payload = {"source": "OPEN DART list.json",
                   "attribution": "출처: 금융감독원 전자공시시스템(Open DART)",
                   "month": month, "count": len(months[month]),
                   "disclosures": months[month]}
        (DATA / f"disclosures-{month}.json").write_text(
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8")
        index_months.append({"month": month, "count": len(months[month])})
    # 보관 기간을 벗어난 옛 월 파일 제거
    for p in DATA.glob("disclosures-????-??.json"):
        if p.stem.replace("disclosures-", "") not in months:
            p.unlink()
    # 실패 구간이 있으면 수집일을 올리지 않아 다음 실행이 다시 시도한다
    index_collected = (last_collected if failures and last_collected
                       else collected_at_text())
    (DATA / "disclosures-index.json").write_text(json.dumps(
        {"source": "OPEN DART list.json",
         "attribution": "출처: 금융감독원 전자공시시스템(Open DART)",
         "collectedAt": index_collected, "keepDays": keep_days,
         "keepMonths": 12, "months": index_months,
         "failures": failures},
        ensure_ascii=False), encoding="utf-8")
    # 최근 7일은 새로 받은 전체 필드 행에서 (기존 형식 유지)
    recent_from = (end - timedelta(days=DISC_RECENT_DAYS)).strftime("%Y%m%d")
    recent = [r for r in new_rows if r["rceptDt"] >= recent_from]
    recent.sort(key=lambda r: r["rceptNo"], reverse=True)
    return {"source": "OPEN DART list.json",
            "attribution": "출처: 금융감독원 전자공시시스템(Open DART)",
            "collectedAt": collected_at_text(), "lookbackDays": DISC_RECENT_DAYS,
            "pagesFetched": pages, "totalPages": total_page,
            "truncated": truncated, "failures": failures,
            "keepDays": keep_days,
            "archiveMonths": index_months, "archiveCount": len(merged),
            "count": len(recent), "disclosures": recent}


# ---------- 체크 40번: 정기공시만 3년 보관 ----------
#
# JH님 결정(2026-12-31): 오래된 공시는 관심종목 한 종목을 골라 보되,
# 정기공시만 3년까지. 사업·반기·분기보고서만 연도별 파일로 모은다.
# 부담 추정: 상장사 약 2,700곳 × 연 4회 × 3년 ≈ 32,400건(+정정).
# 축소 필드 행이 약 110바이트라 전체 약 3.6MB, 연도 파일 하나 약
# 1.2MB(gzip 약 150KB). 앱은 고른 종목이 속한 연도 파일만 읽으면 된다.
# list.json은 정기공시 유형(pblntf_ty=A)으로 좁혀 받는다. 처음 백필은
# 90일 구간으로 나눠 약 330페이지(호출 한도 20,000/일 안), 이후 증분은
# 마지막 수집일 이틀 전부터만 받아 평소 몇 페이지, 정기보고서 시즌에도
# 한 달 약 2,700건이라 30페이지 안쪽이다.

PERIODIC_KEEP_YEARS = 3
PERIODIC_RE = re.compile(r"사업보고서|반기보고서|분기보고서")


def is_periodic_report(report_name):
    """사업·반기·분기보고서인지 제목으로 판별. [기재정정] 접두사 허용.
    감사보고서·영업실적 등 정기공시 유형의 다른 보고서는 제외한다."""
    return bool(PERIODIC_RE.search(re.sub(r"\s+", "", report_name or "")))


def split_periodic_by_year(rows):
    years = {}
    for r in rows:
        digits = re.sub(r"\D", "", r["rceptDt"] or "")
        if len(digits) >= 4:
            years.setdefault(digits[:4], []).append(_trim_disc(r))
    return years


def _fetch_periodic_rows(bgn, end):
    """정기공시 유형만 90일 구간으로 나눠 받고 보고서명으로 다시 거른다.
    구간을 나누는 이유는 긴 기간 한 번 조회가 막히거나 페이지 상한에
    걸리는 경우를 피하기 위해서다."""
    rows, pages, failures = [], 0, []
    cur = bgn
    while cur <= end:
        chunk_end = min(end, cur + timedelta(days=89))
        got, fetched, _ = _fetch_disclosure_rows(cur, chunk_end, 200,
                                                 pblntf_ty="A",
                                                 failures=failures)
        for r in got:
            if is_periodic_report(r["reportName"]):
                rows.append(r)
            else:
                record_exclusion("정기공시 수집", "정기보고서 아님", {
                    "name": r.get("corpName", ""),
                    "stockCode": r.get("stockCode", ""),
                    "reportName": r.get("reportName", ""),
                    "rceptNo": r.get("rceptNo", ""),
                    "rceptDt": r.get("rceptDt", "")})
        pages += fetched
        cur = chunk_end + timedelta(days=1)
    return rows, pages, failures


def collect_periodic(keep_years=PERIODIC_KEEP_YEARS):
    """정기공시 최근 3년을 연도별 파일로 만들어 data/에 직접 쓴다.
    기존 연도 파일이 있으면 마지막 수집일 이틀 전부터만 새로 받아 합친다."""
    end = seoul_today()
    cutoff = end - timedelta(days=365 * keep_years)
    cutoff_dt = cutoff.strftime("%Y%m%d")
    existing, last_collected = [], None
    index_path = DATA / "periodic-index.json"
    if index_path.exists():
        try:
            idx = json.loads(index_path.read_text(encoding="utf-8"))
            last_collected = idx.get("collectedAt")
            for y in idx.get("years", []):
                p = DATA / f"periodic-{y['year']}.json"
                if p.exists():
                    existing += json.loads(
                        p.read_text(encoding="utf-8")).get("disclosures", [])
        except (ValueError, OSError):
            existing, last_collected = [], None
    if existing and last_collected:
        bgn = max(cutoff, (parse_collected_date(last_collected) or end)
                  - timedelta(days=2))
    else:
        bgn = cutoff  # 첫 백필: 3년 전체
    new_rows, pages, failures = _fetch_periodic_rows(bgn, end)
    if failures and not new_rows and not existing:
        raise RuntimeError("정기공시 수집 실패: " + "; ".join(failures[:3]))
    merged = merge_disclosures(existing, new_rows, cutoff_dt,
                               report_stage="정기공시 병합")
    years = split_periodic_by_year(merged)
    DATA.mkdir(exist_ok=True)
    index_years = []
    for year in sorted(years):
        payload = {"source": "OPEN DART list.json (정기공시)",
                   "attribution": "출처: 금융감독원 전자공시시스템(Open DART)",
                   "year": year, "count": len(years[year]),
                   "disclosures": years[year]}
        (DATA / f"periodic-{year}.json").write_text(
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8")
        index_years.append({"year": year, "count": len(years[year])})
    # 보관 기간을 벗어난 옛 연도 파일 제거
    for p in DATA.glob("periodic-????.json"):
        if p.stem.replace("periodic-", "") not in years:
            p.unlink()
    index_collected = (last_collected if failures and last_collected
                       else collected_at_text())
    (DATA / "periodic-index.json").write_text(json.dumps(
        {"source": "OPEN DART list.json (정기공시)",
         "attribution": "출처: 금융감독원 전자공시시스템(Open DART)",
         "collectedAt": index_collected, "keepYears": keep_years,
         "years": index_years, "failures": failures},
        ensure_ascii=False), encoding="utf-8")
    return {"collectedAt": collected_at_text(), "keepYears": keep_years,
            "pagesFetched": pages, "count": len(merged),
            "failures": failures, "years": index_years}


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
            {"name": "대우", "stockCode": "000003", "corpCode": "z"},
            {"name": "코넥스예시", "stockCode": "000004", "corpCode": "k"}]
    krx = {"basDt": "20261229", "rows": [
        {"srtnCd": "028260", "mrktCtg": "KOSPI", "isinCd": "KR7028260008"},
        {"srtnCd": "005930", "mrktCtg": "KOSPI", "isinCd": "KR7005930003"},
        {"srtnCd": "000003", "mrktCtg": "KOSDAQ", "isinCd": "KR7000003000"},
        {"srtnCd": "000004", "mrktCtg": "KONEX", "isinCd": "KR7000004000"}]}
    kept, cdiag = clean_stocks(dart, krx)
    assert [k["name"] for k in kept] == ["대우", "삼성물산", "삼성전자"], kept
    assert kept[2]["market"] == "KOSPI"
    assert cdiag["removedCounts"] == {"delisted": 1, "spac": 1,
                                      "preferred": 1, "etf": 1,
                                      "konex": 1}, cdiag
    kept2, _ = clean_stocks(dart, None)  # 키 없음: 대조 제외만 건너뜀
    assert len(kept2) == 5 and "market" not in kept2[0]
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
    # 스팩 공모 제외 (종목 정제와 같은 기준)
    spac = [{"corp_code": "00000003", "corp_name": "비엔케이제4호기업인수목적",
             "rcept_no": "20261201000003",
             "sbd": "2027년 01월 11일 ~ 2027년 01월 12일", "pymd": "2027년 01월 14일"}]
    diag3 = []
    assert ipo_events_from_estk("비엔케이제4호기업인수목적", spac,
                                "2026-12-30", diag3) == []
    assert "스팩" in diag3[0]["reason"], diag3
    # 공시 병합/월별 분리 (증분 수집)
    old = [{"stockCode": "005930", "reportName": "사업보고서",
            "rceptNo": "20261001000001", "rceptDt": "20261001"},
           {"stockCode": "005930", "reportName": "분기보고서",
            "rceptNo": "20261201000002", "rceptDt": "20261201"}]
    new = [{"corpName": "삼성전자", "stockCode": "005930", "corpCode": "00126380",
            "reportName": "분기보고서  ", "rceptNo": "20261201000002",
            "rceptDt": "20261201", "corpCls": "Y", "rm": ""},
           {"corpName": "삼성전자", "stockCode": "005930", "corpCode": "00126380",
            "reportName": "배당결정", "rceptNo": "20261230000003",
            "rceptDt": "20261230", "corpCls": "Y", "rm": ""}]
    merged = merge_disclosures(old, new, "20261002")  # 보관 시작일 이전 버림+중복 제거
    assert [r["rceptNo"] for r in merged] == ["20261230000003", "20261201000002"], merged
    months = split_disclosures_by_month(merged)
    assert list(months) == ["2026-12"] and len(months["2026-12"]) == 2, months
    assert set(months["2026-12"][0]) == {"stockCode", "reportName",
                                         "rceptNo", "rceptDt"}, months
    # 공시 보관 1년: 백필 구간 계산
    assert DISC_KEEP_DAYS == 365
    _cut, _end = date(2025, 12, 31), date(2026, 12, 31)
    # 아카이브 없음: 전체 백필
    assert disclosure_fetch_windows(_cut, _end, None, None) == [(_cut, _end)]
    # 90일 아카이브만 있음: 부족한 앞 구간 백필 + 최근 구간
    _w = disclosure_fetch_windows(_cut, _end, date(2026, 12, 30),
                                  date(2026, 10, 2))
    assert _w == [(_cut, date(2026, 10, 1)),
                  (date(2026, 12, 24), _end)], _w
    # 1년 아카이브 채워짐: 최근 구간만 (증분)
    _w2 = disclosure_fetch_windows(_cut, _end, date(2026, 12, 30),
                                   date(2026, 1, 3))
    assert _w2 == [(date(2026, 12, 24), _end)], _w2
    # 원본 추출 캐시: 캐시가 있으면 다운로드 없이 일정 생성
    cache = {"20261228000244": {"sbd": ["2027-01-25", "2027-01-26"],
                                 "pymd": ["2027-01-28"],
                                 "leadUnderwriters": ["NH투자증권"],
                                 "evidence": {}, "problems": []}}
    diag4 = []
    ev4 = ipo_events_from_document(
        {"corp_name": "범한메카텍", "corp_code": "x",
         "rcept_no": "20261228000244", "rcept_dt": "20261228"},
        "2026-12-30", diag4, cache)
    assert [e["date"] for e in ev4] == ["2027-01-25", "2027-01-28"], ev4
    assert all(e["leadUnderwriters"] == ["NH투자증권"] for e in ev4), ev4
    # 대표주관회사 추출(46번): 옆 칸 대응, 주식회사 정리
    uw, _ = extract_lead_underwriters(
        [[["모집방법", "일반공모"], ["대표주관회사", "NH투자증권주식회사"],
          ["인수회사", "KB증권, 삼성증권"]]])
    assert uw == ["NH투자증권"], uw  # 인수회사 목록은 뽑지 않음
    # 공동대표주관회사: 여러 행 / 쉼표 나열
    uw2, _ = extract_lead_underwriters(
        [[["공동대표주관회사", "NH투자증권"], ["공동대표주관회사", "KB증권"]]])
    assert uw2 == ["NH투자증권", "KB증권"], uw2
    uw3, _ = extract_lead_underwriters(
        [[["공동대표주관회사", "NH투자증권주식회사, 케이비증권 주식회사 및 삼성증권"]]])
    assert uw3 == ["NH투자증권", "케이비증권", "삼성증권"], uw3
    # 구분/회사명 표: 대표주관회사 행만
    uw4, _ = extract_lead_underwriters(
        [[["구분", "회사명", "인수수량"],
          ["대표주관회사", "미래에셋증권", "1,000"],
          ["공동주관회사", "대신증권", "500"],
          ["인수회사", "키움증권", "100"]]])
    assert uw4 == ["미래에셋증권"], uw4  # 공동주관·인수회사 제외
    # 머리행/값행 대응
    uw5, _ = extract_lead_underwriters(
        [[["대표주관회사", "인수회사"], ["한국투자증권", "신한투자증권"]]])
    assert uw5 == ["한국투자증권"], uw5
    # 한 셀 표기와 증권 없는 이름(DB금융투자)
    uw6, _ = extract_lead_underwriters([[["대표주관회사: DB금융투자"]]])
    assert uw6 == ["DB금융투자"], uw6
    # 라벨이 든 긴 설명문에서는 집지 않음 (투자위험 표 등)
    uw7, _ = extract_lead_underwriters(
        [[["기타 투자위험", "대표주관회사인 NH투자증권은 상장 이후 "
          "유통물량 출회에 따른 위험을 고지합니다. 일반청약자는 "
          "보호예수 물량을 확인하시기 바랍니다. " * 3]]])
    assert uw7 == [], uw7
    # 주관사 표가 없으면 빈 목록 (추측 금지)
    assert extract_lead_underwriters([[["청약기일", "2027년 01월 25일"]]])[0] == []
    # 옛 캐시(주관사 키 없음)는 다시 뽑아야 하고, 빈 목록이면 확인 완료
    assert _cache_needs_refresh({"sbd": [], "pymd": []})
    assert not _cache_needs_refresh({"sbd": [], "leadUnderwriters": []})
    assert not _cache_needs_refresh(None)
    # estkRs 이벤트에 주관사 붙이기 / 없으면 키 자체가 없음
    ev5 = ipo_events_from_estk("예시", rows, "2026-12-30", [],
                               underwriters=["NH투자증권", "KB증권"])
    assert all(e["leadUnderwriters"] == ["NH투자증권", "KB증권"] for e in ev5), ev5
    assert all("leadUnderwriters" not in e for e in ev), ev
    # 정기공시 판별: 사업·반기·분기보고서만, 정정 접두사 허용
    assert is_periodic_report("사업보고서 (2025.12)")
    assert is_periodic_report("[기재정정]분기보고서 (2026.09)")
    assert is_periodic_report("반기 보고서 (2026.06)")
    assert not is_periodic_report("감사보고서")
    assert not is_periodic_report("영업(잠정)실적(공정공시)")
    assert not is_periodic_report("주요사항보고서(유상증자결정)")
    # 정기공시 병합/연도 분리: 3년 이전 버림 + 중복 제거 + 축소 필드
    p_old = [{"stockCode": "005930", "reportName": "사업보고서 (2022.12)",
              "rceptNo": "20230301000001", "rceptDt": "20230301"},
             {"stockCode": "005930", "reportName": "사업보고서 (2025.12)",
              "rceptNo": "20260301000002", "rceptDt": "20260301"}]
    p_new = [{"corpName": "삼성전자", "stockCode": "005930",
              "corpCode": "00126380", "reportName": "사업보고서 (2025.12) ",
              "rceptNo": "20260301000002", "rceptDt": "20260301",
              "corpCls": "Y", "rm": ""},
             {"corpName": "삼성전자", "stockCode": "005930",
              "corpCode": "00126380", "reportName": "분기보고서 (2026.09)",
              "rceptNo": "20261101000003", "rceptDt": "20261101",
              "corpCls": "Y", "rm": ""}]
    p_merged = merge_disclosures(p_old, p_new, "20231231")
    assert [r["rceptNo"] for r in p_merged] == ["20261101000003",
                                                "20260301000002"], p_merged
    p_years = split_periodic_by_year(p_merged)
    assert list(p_years) == ["2026"] and len(p_years["2026"]) == 2, p_years
    assert set(p_years["2026"][0]) == {"stockCode", "reportName",
                                       "rceptNo", "rceptDt"}, p_years
    # 재시도: 시간 초과 뒤 성공하면 결과를 돌려주고 대기는 간격이 늘어난다
    calls, sleeps = {"n": 0}, []
    def flaky():
        calls["n"] += 1
        if calls["n"] < 3:
            raise urllib.error.URLError("timed out")
        return "ok"
    assert with_retry(flaky, sleep=sleeps.append) == "ok"
    assert calls["n"] == 3 and sleeps == [2, 5], (calls, sleeps)
    # 재시도: 끝내 실패하면 마지막 예외를 올린다 (4회 시도)
    calls2 = {"n": 0}
    def always_timeout():
        calls2["n"] += 1
        raise TimeoutError("timed out")
    try:
        with_retry(always_timeout, sleep=lambda s: None)
        raise AssertionError("예외가 올라와야 한다")
    except TimeoutError:
        assert calls2["n"] == HTTP_ATTEMPTS, calls2
    # 재시도: 404 같은 클라이언트 오류는 재시도하지 않는다
    calls3 = {"n": 0}
    def not_found():
        calls3["n"] += 1
        raise urllib.error.HTTPError("u", 404, "nf", None, None)
    try:
        with_retry(not_found, sleep=lambda s: None)
        raise AssertionError("예외가 올라와야 한다")
    except urllib.error.HTTPError:
        assert calls3["n"] == 1, calls3
    # 재시도: 503은 재시도한다
    assert _retryable(urllib.error.HTTPError("u", 503, "x", None, None))
    assert not _retryable(urllib.error.HTTPError("u", 400, "x", None, None))
    # 한국 시간 기준과 기존 날짜만 있는 collectedAt 호환
    assert seoul_now().utcoffset() == timedelta(hours=9)
    assert parse_collected_date("2026-12-31") == date(2026, 12, 31)
    assert parse_collected_date("2026-12-31T18:00:00+09:00") == date(2026, 12, 31)
    assert parse_collected_date("bad") is None
    # 데이터 누락 보고: 단계·이유별 건수와 점검 샘플, 정정은 중복 아님
    reset_exclusion_report()
    record_exclusion_samples("종목 목록 정제", "코넥스", 2,
                             ["예시코넥스(000001)", "다른코넥스(000002)"])
    dup_old = [{"stockCode": "005930", "reportName": "사업보고서",
                "rceptNo": "20270101000001", "rceptDt": "20270101"}]
    dup_new = [{"stockCode": "005930", "reportName": "사업보고서",
                "rceptNo": "20270101000001", "rceptDt": "20270101"},
               {"stockCode": "005930", "reportName": "[기재정정]사업보고서",
                "rceptNo": "20270102000001", "rceptDt": "20270102"},
               {"stockCode": "005930", "reportName": "옛 공시",
                "rceptNo": "20250101000001", "rceptDt": "20250101"}]
    merged_report = merge_disclosures(dup_old, dup_new, "20260101",
                                      report_stage="공시 병합")
    assert len(merged_report) == 2, merged_report
    report = build_exclusion_report(["공모 일정"])
    assert report["stages"]["종목 목록 정제"]["코넥스"]["count"] == 2
    assert report["stages"]["공시 병합"]["완전 중복(같은 접수번호)"]["count"] == 1
    assert report["stages"]["공시 병합"]["보관 기간 만료"]["count"] == 1
    assert 1 <= len(report["reviewSamples"]) <= 20
    assert report["failedStages"] == ["공모 일정"]
    reset_exclusion_report()
    print("self-test ok: 날짜 파싱, 정정 최신본, 종목 정제, KRX 파싱, 원본 표 추출, 대표주관회사 추출, 검증 규칙, 정기공시 판별/병합, 재시도, 한국 시간, 제외 보고")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=90)
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args()
    if args.self_test:
        self_test()
        return
    DATA.mkdir(exist_ok=True)
    reset_exclusion_report()
    # 단계별 격리: 한 단계가 실패해도 나머지는 계속하고, 실패한 단계의
    # 기존 파일은 덮어쓰지 않는다. 전부 실패했을 때만 종료 코드 1.
    done, failed = 0, []

    def run_step(name, fn):
        nonlocal done
        try:
            result = fn()
        except Exception as e:
            failed.append(name)
            print(f"::warning::{name} 수집 실패, 기존 파일 유지: "
                  f"{type(e).__name__}: {e}")
            return None
        done += 1
        return result

    def existing_has_list(filename, key):
        path = DATA / filename
        if not path.exists():
            return False
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (ValueError, OSError):
            return False
        return isinstance(payload.get(key), list) and bool(payload[key])

    def do_stocks():
        stocks = collect_stocks()
        # KRX 대조가 빠진 목록으로 시장구분이 있는 기존 목록을 덮지 않는다.
        if stocks.get("warnings") and existing_has_list("stocks.json", "stocks"):
            print("::warning::전 종목 대조 실패로 기존 stocks.json 유지")
        else:
            (DATA / "stocks.json").write_text(
                json.dumps(stocks, ensure_ascii=False, separators=(",", ":")),
                encoding="utf-8")
        print(f"상장사 {stocks['listedCount']}개 (DART {stocks['dartListedCount']}개에서 정제)"
              f" / 전체 {stocks['totalCorps']}개")
        for w in stocks.get("warnings", []):
            print(f"::warning::{w}")
    run_step("전 종목", do_stocks)

    def do_ipo():
        ipo = collect_ipo(args.days)
        failures = ipo["diagnostics"].get("failures", [])
        if failures and not ipo["events"] \
                and existing_has_list("ipo-events.json", "events"):
            print("::warning::공모 부분 실패와 빈 결과로 기존 ipo-events.json 유지")
        else:
            (DATA / "ipo-events.json").write_text(
                json.dumps(ipo, ensure_ascii=False, indent=1), encoding="utf-8")
        print(f"공모 일정 {len(ipo['events'])}건 (신고서 {ipo['filingsChecked']}건 확인)")
        for f in ipo["diagnostics"].get("failures", []):
            print(f"::warning::공모 부분 실패: {f}")
    run_step("공모 일정", do_ipo)

    def do_disc():
        disc = collect_disclosures()
        # 부분 실패한 최근 7일 결과로 마지막 disclosures.json을 덮지 않는다.
        # 월별 아카이브는 기존 행과 합쳐 쓰므로 데이터가 줄지 않는다.
        if not disc.get("failures") \
                or not existing_has_list("disclosures.json", "disclosures"):
            (DATA / "disclosures.json").write_text(
                json.dumps(disc, ensure_ascii=False, separators=(",", ":")),
                encoding="utf-8")
        print(f"최근 공시 {disc['count']}건 (페이지 {disc['pagesFetched']}/{disc['totalPages']}), "
              f"{disc['keepDays']}일 보관 {disc['archiveCount']}건 {disc['archiveMonths']}")
        for f in disc.get("failures", []):
            print(f"::warning::공시 부분 실패: {f}")
    run_step("공시", do_disc)

    def do_periodic():
        periodic = collect_periodic()
        print(f"정기공시 3년 보관 {periodic['count']}건 {periodic['years']} "
              f"(페이지 {periodic['pagesFetched']})")
        for f in periodic.get("failures", []):
            print(f"::warning::정기공시 부분 실패: {f}")
    run_step("정기공시", do_periodic)

    report = write_exclusion_report(failed)
    print(f"제외 보고 {report['totalExcluded']}건, "
          f"점검 샘플 {len(report['reviewSamples'])}건 "
          "(data/exclusion-report.json)")
    if not done:
        print("::error::모든 수집 단계가 실패했습니다. 기존 데이터는 그대로입니다.")
        sys.exit(1)
    if failed:
        print(f"부분 실패 단계: {', '.join(failed)} (다음 실행에서 재시도)")


if __name__ == "__main__":
    main()
