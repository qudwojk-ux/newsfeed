#!/usr/bin/env python3
"""뉴스 후보 수집기 — GitHub Actions에서 매일 아침 실행.

언론사 RSS + 구글뉴스 site: 검색 RSS + (선택) 네이버 뉴스 검색 API로
'전날 08:00 KST 이후' 기사 제목·주소·입력시각만 모아 data/news.json에 쓴다.
본문은 저장하지 않는다(제목·링크·시각·매체명 = 공개 메타데이터만).

보안 원칙
- 외부 라이브러리 없음(표준 라이브러리만) → 공급망 위험 없음
- 공개 CORS 프록시를 쓰지 않는다(예전 앱과 달리 서버에서 직접 호출)
- 네이버 키는 환경변수(GitHub Secrets)로만 받고 파일에 남기지 않는다
- 저장소에는 공개 기사 메타데이터만 올린다. 개인·업무 관련 고유명사는 넣지 않는다.
- 응답 크기 상한(5MB), http/https 주소만 허용, 제목 길이·제어문자 정리
"""
import datetime as dt
import email.utils
import html
import json
import os
import re
import sys
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor

KST = dt.timezone(dt.timedelta(hours=9))
UA = "Mozilla/5.0 (compatible; personal-news-digest/1.0)"
TIMEOUT = 15
OUT = os.environ.get("NEWS_OUT", "data/news.json")

# ── 1) 언론사 직접 RSS (예전 '뉴브' 앱에서 쓰던 주소) ─────────────────
RSS = [
    ("연합뉴스", "통신", "https://www.yna.co.kr/rss/news.xml"),
    ("뉴시스", "통신", "https://newsis.com/RSS/realnews.xml"),
    ("KBS", "방송", "https://news.kbs.co.kr/rss/rss.xml"),
    ("MBC", "방송", "https://imnews.imbc.com/rss/news/news_00.xml"),
    ("SBS", "방송", "https://news.sbs.co.kr/news/SRSSFeeds.do?plink=RSSREADER"),
    ("YTN", "방송", "https://www.ytn.co.kr/rss/rss_news.php"),
    ("조선일보", "종합", "https://www.chosun.com/arc/outboundfeeds/rss/?outputType=xml"),
    ("중앙일보", "종합", "https://rss.joins.com/joins_news_list.xml"),
    ("동아일보", "종합", "https://rss.donga.com/total.xml"),
    ("한겨레", "종합", "https://www.hani.co.kr/rss/"),
    ("경향신문", "종합", "https://www.khan.co.kr/rss/rssdata/total_news.xml"),
    ("한국경제", "경제", "https://www.hankyung.com/feed/all-news"),
    ("매일경제", "경제", "https://www.mk.co.kr/rss/30000001/"),
    ("이데일리", "경제", "https://www.edaily.co.kr/rss/rss.xml"),
    ("머니투데이", "경제", "https://www.mt.co.kr/rss/news.xml"),
    ("헤럴드경제", "경제", "https://biz.heraldkorea.co.kr/rss/allArticle.xml"),
    ("아시아경제", "경제", "https://www.asiae.co.kr/rss/latest.xml"),
    ("전자신문", "IT", "https://rss.etnews.com/Section901.xml"),
    ("지디넷코리아", "IT", "https://feeds.feedburner.com/zdkorea"),
    ("블로터", "IT", "https://www.bloter.net/rss/allArticle.xml"),
    ("디지털데일리", "IT", "https://www.ddaily.co.kr/rss/allArticle.xml"),
    ("테크M", "IT", "https://www.techm.kr/rss/allArticle.xml"),
    ("아이티조선", "IT", "https://it.chosun.com/rss/news.xml"),
    ("매일신문", "대구경북", "https://www.imaeil.com/rss/allNews"),
    ("영남일보", "대구경북", "https://www.yeongnam.com/rss/allArticle.xml"),
]

# ── 2) 구글뉴스 site: 검색 — RSS가 없거나 막힌 매체도 '최근 1일' 기사를 고루 받는다 ──
SITES = [
    ("조선일보", "chosun.com"), ("중앙일보", "joongang.co.kr"), ("동아일보", "donga.com"),
    ("한겨레", "hani.co.kr"), ("경향신문", "khan.co.kr"), ("한국일보", "hankookilbo.com"),
    ("서울신문", "seoul.co.kr"), ("국민일보", "kmib.co.kr"), ("세계일보", "segye.com"),
    ("문화일보", "munhwa.com"), ("매일경제", "mk.co.kr"), ("한국경제", "hankyung.com"),
    ("서울경제", "sedaily.com"), ("머니투데이", "mt.co.kr"), ("파이낸셜뉴스", "fnnews.com"),
    ("아시아경제", "asiae.co.kr"), ("헤럴드경제", "heraldcorp.com"), ("이데일리", "edaily.co.kr"),
    ("아주경제", "ajunews.com"), ("이투데이", "etoday.co.kr"), ("조선비즈", "biz.chosun.com"),
    ("뉴스핌", "newspim.com"), ("연합뉴스", "yna.co.kr"), ("뉴스1", "news1.kr"),
    ("뉴시스", "newsis.com"), ("SBS Biz", "biz.sbs.co.kr"), ("노컷뉴스", "nocutnews.co.kr"),
    ("JTBC", "news.jtbc.co.kr"), ("대한금융신문", "kbanker.co.kr"), ("한국금융신문", "fntimes.com"),
    ("매일신문", "imaeil.com"), ("영남일보", "yeongnam.com"), ("대구일보", "idaegu.com"),
    ("경북일보", "kyongbuk.co.kr"), ("대구신문", "idaegu.co.kr"), ("경북매일", "kbmaeil.com"),
]

# ── 3) 이슈 키워드 검색(구글뉴스 + 네이버 공통) ──
#     일반 경제·지역·사건 낱말만 쓴다(특정 회사·기관 이름은 넣지 않는다).
QUERIES = [
    ("신용", "기업회생 OR 법정관리 OR 워크아웃"),
    ("신용", "부도 OR 임금체불 OR 폐업 기업"),
    ("신용", "신용등급 하향 OR 등급 전망 부정적"),
    ("신용", "PF 부실 OR 미분양 OR 경매 낙찰가율"),
    ("신용", "연체율 OR 충당금 OR 부실채권 은행"),
    ("신용", "대출금리 OR 코픽스 OR 가계대출 총량"),
    ("지역", "대구 경제 OR 경북 경제"),
    ("지역", "포항 철강 OR 구미 산단 OR 대구 자동차부품"),
    ("지역", "대구 아파트 OR 대구 미분양 OR 대구 건설사"),
    ("트렌드", "품절 대란 OR 오픈런 OR 팝업스토어 방문객"),
    ("트렌드", "유행 OR 밈 OR 챌린지 조회수"),
    ("연예", "박스오피스 OR 시청률 OR 차트 1위"),
    ("스포츠", "경기 결과 OR 연승 OR 우승 프로"),
]

NAVER_ID = os.environ.get("NAVER_CLIENT_ID", "").strip()
NAVER_SECRET = os.environ.get("NAVER_CLIENT_SECRET", "").strip()

MAX_BYTES = 5 * 1024 * 1024   # 응답 하나당 5MB 상한(비정상 대용량 응답 방어)
CTRL_RE = re.compile(r"[\x00-\x1f\x7f\u200b-\u200f\u2028-\u202e\u2060-\u2064\ufeff]")


def http_get(url, headers=None):
    req = urllib.request.Request(url, headers={"User-Agent": UA, **(headers or {})})
    with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
        data = r.read(MAX_BYTES + 1)
    if len(data) > MAX_BYTES:
        raise ValueError("response too large")
    return data


def safe_url(u):
    u = CTRL_RE.sub("", u or "").strip()
    return u if len(u) <= 2000 and re.match(r"^https?://[^\s\"'<>]+$", u, re.I) else ""


def safe_text(s, n=200):
    # 제어문자·보이지 않는 문자 제거, 길이 상한 — 이상한 제목이 AI 입력을 어지럽히지 않게
    return CTRL_RE.sub("", s or "").strip()[:n]


def gnews_url(q):
    return ("https://news.google.com/rss/search?q=" + urllib.parse.quote(q + " when:1d")
            + "&hl=ko&gl=KR&ceid=KR:ko")


def parse_date(s):
    if not s:
        return None
    s = s.strip()
    try:
        d = email.utils.parsedate_to_datetime(s)
    except (TypeError, ValueError):
        d = None
        for fmt in ("%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
            try:
                d = dt.datetime.strptime(s[:25], fmt)
                break
            except ValueError:
                continue
        if d is None:
            return None
    if d.tzinfo is None:          # 시간대 표시가 없으면 KST로 본다(국내 매체 관행)
        d = d.replace(tzinfo=KST)
    return d.astimezone(KST)


TAG_RE = re.compile(r"<[^>]+>")


def clean(s):
    return safe_text(re.sub(r"\s+", " ", html.unescape(TAG_RE.sub("", s or ""))).strip())


def strip_outlet_suffix(title, outlet):
    # 구글뉴스 제목 끝의 ' - 매체명' 제거
    t = re.sub(r"\s+[-|]\s+[^-|]{1,25}$", "", title).strip()
    return t or title


def parse_rss(xml_bytes, outlet, kind, via, query=None):
    items = []
    try:
        root = ET.fromstring(xml_bytes)
    except ET.ParseError:
        return items
    for it in root.iter("item"):
        title = clean(it.findtext("title"))
        link = safe_url(it.findtext("link"))
        pub = parse_date(it.findtext("pubDate") or it.findtext("{http://purl.org/dc/elements/1.1/}date"))
        src_el = it.find("source")
        o = outlet
        if via == "gnews" and src_el is not None and (src_el.text or "").strip():
            o = safe_text(src_el.text, 30)
        if not title or not link:
            continue
        items.append({
            "t": strip_outlet_suffix(title, o) if via == "gnews" else title,
            "u": link, "o": o, "k": kind,
            "at": pub.strftime("%Y-%m-%d %H:%M") if pub else "",
            "via": via,
        })
    return items


def fetch_rss(entry):
    outlet, kind, url = entry
    try:
        return parse_rss(http_get(url), outlet, kind, "rss"), None
    except Exception as e:  # noqa: BLE001 — 한 매체 실패가 전체를 멈추지 않게
        return [], f"{outlet} RSS: {type(e).__name__}"


def fetch_site(entry):
    outlet, domain = entry
    try:
        return parse_rss(http_get(gnews_url(f"site:{domain}")), outlet, "site", "gnews"), None
    except Exception as e:  # noqa: BLE001
        return [], f"{outlet} 구글뉴스: {type(e).__name__}"


def fetch_query_g(entry):
    kind, q = entry
    try:
        return parse_rss(http_get(gnews_url(q)), "", kind, "gnews", q), None
    except Exception as e:  # noqa: BLE001
        return [], f"구글뉴스 키워드: {type(e).__name__}"


DOMAIN_OUTLET = {d: o for o, d in SITES}


def outlet_from_url(u):
    host = urllib.parse.urlparse(u).netloc.lower()
    for d, o in DOMAIN_OUTLET.items():
        if host == d or host.endswith("." + d):
            return o
    return host.removeprefix("www.") or "네이버뉴스"


def fetch_query_naver(entry):
    kind, q = entry
    q = q.replace(" OR ", " | ")   # 네이버는 | 를 OR로 쓴다
    url = ("https://openapi.naver.com/v1/search/news.json?query=" + urllib.parse.quote(q)
           + "&display=50&sort=date")
    try:
        data = json.loads(http_get(url, {"X-Naver-Client-Id": NAVER_ID,
                                         "X-Naver-Client-Secret": NAVER_SECRET}))
    except Exception as e:  # noqa: BLE001
        return [], f"네이버 키워드: {type(e).__name__}"
    out = []
    for it in data.get("items", []):
        u = safe_url(it.get("originallink")) or safe_url(it.get("link"))
        pub = parse_date(it.get("pubDate"))
        t = clean(it.get("title"))
        if t and u:
            out.append({"t": t, "u": u, "o": outlet_from_url(u), "k": kind,
                        "at": pub.strftime("%Y-%m-%d %H:%M") if pub else "",
                        "via": "naver"})
    return out, None


def norm_url(u):
    p = urllib.parse.urlparse(u)
    host = p.netloc.lower().removeprefix("www.").removeprefix("m.").removeprefix("mobile.")
    return host + p.path.rstrip("/") + ("?" + p.query if "idxno" in p.query or "num=" in p.query
                                        or "newsId" in p.query or "articleId" in p.query
                                        or "news_id" in p.query or "key=" in p.query else "")


def title_key(t):
    return re.sub(r"[^가-힣A-Za-z0-9]", "", re.sub(r"^\[[^\]]{1,12}\]\s*", "", t))[:18]


def dedup(items):
    seen_u, seen_t, out = set(), set(), []
    # 직접 RSS·네이버(원문 주소)를 구글뉴스(우회 주소)보다 먼저 남긴다
    pri = {"rss": 0, "naver": 1, "gnews": 2}
    for it in sorted(items, key=lambda x: (pri.get(x["via"], 3), x["at"] or "0"), reverse=False):
        nu, tk = norm_url(it["u"]), (it["o"], title_key(it["t"]))
        if nu in seen_u or tk in seen_t:
            continue
        seen_u.add(nu)
        seen_t.add(tk)
        out.append(it)
    return out


STOP = set("단독 종합 속보 속보] 포토 오늘 내일 어제 올해 내년 이번 지난 위해 대한 관련 등 및 것 수 '".split())
TOKEN_RE = re.compile(r"[가-힣A-Za-z0-9]{2,}")


def tokens(t):
    toks = set()
    for w in TOKEN_RE.findall(t):
        w = re.sub(r"(은|는|이|가|을|를|에|의|도|로|과|와|서|만|까지|부터|에서|으로)$", "", w)
        if len(w) >= 2 and w not in STOP:
            toks.add(w)
    return toks


def cluster(items):
    """제목 낱말이 3개 이상 겹치거나 겹침 비율 0.5 이상이면 같은 사안으로 묶는다."""
    groups = []  # [token_set, [idx...]]
    for i, it in enumerate(items):
        tk = tokens(it["t"])
        best = None
        for g in groups:
            inter = len(tk & g[0])
            if inter >= 3 or (tk and inter / max(1, min(len(tk), len(g[0]))) >= 0.5 and inter >= 2):
                best = g
                break
        if best:
            best[1].append(i)
            best[0] |= tk
        else:
            groups.append([set(tk), [i]])
    for gid, (_, idxs) in enumerate(groups):
        outlets = {items[i]["o"] for i in idxs}
        for i in idxs:
            items[i]["c"] = gid
            items[i]["n"] = len(outlets)   # 보도 매체 수(이슈성)
    return items


def main():
    now = dt.datetime.now(KST)
    start = (now - dt.timedelta(days=1)).replace(hour=8, minute=0, second=0, microsecond=0)
    if now.hour >= 20:  # 저녁에 돌리면 당일 08시부터
        start = now.replace(hour=8, minute=0, second=0, microsecond=0)

    jobs = [(fetch_rss, e) for e in RSS] + [(fetch_site, e) for e in SITES] \
        + [(fetch_query_g, e) for e in QUERIES]
    if NAVER_ID and NAVER_SECRET:
        jobs += [(fetch_query_naver, e) for e in QUERIES]

    items, errors = [], []
    with ThreadPoolExecutor(max_workers=6) as ex:
        futs = []
        for fn, e in jobs:
            futs.append(ex.submit(fn, e))
            time.sleep(0.3)  # 같은 서버에 몰아치지 않게
        for f in futs:
            got, err = f.result()
            items += got
            if err:
                errors.append(err)

    kept = []
    for it in items:
        if not it["at"]:
            continue
        t = dt.datetime.strptime(it["at"], "%Y-%m-%d %H:%M").replace(tzinfo=KST)
        if start <= t <= now + dt.timedelta(minutes=10):
            kept.append(it)
    kept = dedup(kept)
    kept.sort(key=lambda x: x["at"], reverse=True)
    kept = cluster(kept)

    by_outlet = {}
    for it in kept:
        by_outlet[it["o"]] = by_outlet.get(it["o"], 0) + 1
    top_issues = []
    seen = set()
    for it in sorted(kept, key=lambda x: -x["n"]):  # kept가 최신순이라 같은 매체 수면 최신이 앞
        if it["c"] in seen or it["n"] < 3:
            continue
        seen.add(it["c"])
        top_issues.append({"c": it["c"], "n": it["n"], "t": it["t"]})
        if len(top_issues) >= 40:
            break

    out = {
        "generated": now.strftime("%Y-%m-%d %H:%M"),
        "window": f"{start:%m/%d %H:%M} ~ {now:%m/%d %H:%M}",
        "count": len(kept),
        "naver": bool(NAVER_ID and NAVER_SECRET),
        "outlets": dict(sorted(by_outlet.items(), key=lambda x: -x[1])),
        "issues": top_issues,          # 보도 매체 3곳 이상 사안, 매체 수 순
        "errors": errors[:60],
        "items": kept[:3000],
    }
    os.makedirs(os.path.dirname(OUT) or ".", exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, separators=(",", ":"))
    print(f"{out['generated']} 기사 {out['count']}건 · 매체 {len(by_outlet)}곳 · 오류 {len(errors)}건")
    return 0


if __name__ == "__main__":
    sys.exit(main())
