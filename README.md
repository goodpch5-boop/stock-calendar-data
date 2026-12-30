# 국내주식달력 데이터 수집 저장소

국내주식달력 앱이 사용하는 일정 데이터를 매일 자동으로 수집하는 저장소입니다.

- `collect-dart.py` — OPEN DART에서 공모 청약·납입 일정과 전 종목 목록을 수집합니다.
- `data/stocks.json` — 전 종목 검색용 목록 (종목명, 종목코드)
- `data/ipo-events.json` — 공모 일정
- `privacy.html` — 개인정보처리방침 페이지
- `.github/workflows/collect.yml` — 매일 한국시간 아침 7시 자동 실행

앱은 이 저장소의 `data/` 파일만 내려받아 사용합니다. DART 인증키는 앱에 들어가지 않습니다.

## 처음 설정하는 방법

### 1. DART 인증키를 시크릿에 등록하기

인증키는 코드에 직접 쓰지 않고 깃허브 시크릿에 숨겨 둡니다.

1. 저장소 상단의 **Settings** 탭을 누릅니다.
2. 왼쪽 메뉴에서 **Secrets and variables → Actions**를 누릅니다.
3. **New repository secret** 버튼을 누릅니다.
4. Name에 `DART_API_KEY`라고 입력합니다.
5. Secret에 OPEN DART 인증키를 붙여넣고 **Add secret**을 누릅니다.

한 번 등록하면 이후에는 키가 화면에 다시 보이지 않습니다.

### 2. GitHub Pages 켜기 (데이터·개인정보처리방침 공개용)

1. **Settings → Pages**로 이동합니다.
2. Source에서 **Deploy from a branch**를 고릅니다.
3. Branch는 `main`, 폴더는 `/ (root)`를 고르고 **Save**를 누릅니다.
4. 잠시 뒤 `https://<아이디>.github.io/<저장소이름>/` 주소가 생깁니다.
   - 개인정보처리방침: `.../privacy.html`
   - 종목 목록: `.../data/stocks.json`
   - 공모 일정: `.../data/ipo-events.json`

### 3. 수동으로 한 번 실행해 보기

1. 저장소 상단의 **Actions** 탭을 누릅니다.
2. 왼쪽에서 **DART 일정 수집**을 고릅니다.
3. **Run workflow** 버튼을 눌러 실행합니다.
4. 실행이 끝나면 `data/` 폴더에 실제 데이터가 들어갔는지 확인합니다.
   실패하면 실행 로그에서 어느 단계가 실패했는지 볼 수 있습니다.

## 주의

- 인증키를 코드나 파일에 직접 적지 마세요. 반드시 시크릿으로만 등록합니다.
- 일정 데이터는 공개되어도 무방한 정보만 담습니다.
- 자동 실행은 매일 한국시간 아침 7시입니다. 깃허브 사정에 따라 몇 분 늦어질 수 있습니다.
