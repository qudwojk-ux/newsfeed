#!/usr/bin/env python3
"""뉴스 후보 수집기 — GitHub Actions에서 매일 아침 실행.

언론사 RSS + 구글뉴스(주요뉴스·분야별·site: 검색) RSS + (선택) 네이버 뉴스 검색 API로
'전날 08:00 KST 이후' 기사 제목·주소·입력시각만 모아 data/news.json에 쓴다.
본문은 저장하지 않는다(제목·링크·시각·매체명 = 공개 메타데이터만).

v4 (2026-12-01) — '보안·안정성 보강 + 여신경보·지역·트렌드 분리'
- 보안·안정성:
  · 노컷뉴스 평문 http 후보 제거, gn_batch 5MB 상한 적용
  · SG_RE/TS_RE 허용 문자 엄격화 + gn_batch 요청 JSON 안전 직렬화 및 응답 인덱스(row[6]) 1:1 매칭
  · 멀티스레드 상태 기록에 Lock 적용, 네이버 원문 복원 결과를 items·more에도 일괄 반영
  · JSON 항목별 줄바꿈 저장(Git 히스토리 델타 압축 개선, 용량 증가 최소화)
- 목적별 개선(기존 키 100% 하위 호환):
  · credit_alerts(최대 30건): 여신 조기경보(부도·회생·감사의견·자본잠식·횡령·중대재해 등) 전용 버킷
  · 네이버 검색 API용 개별 질의 분리('|' 제거) + 재무·우발채무·생활 화젯거리 키워드 보강
  · ECON_HINT 정책·규제 키워드 보강(실물·금융 입법이 정치로 제외되는 현상 방지)
  · 트렌드 전문지 4곳 SPECIAL 편입, GOSSIP_RE에서 SNS·인스타 제거, sections에 대구경북·트렌드 추가

v5 (2026-12-01) — '오탐 줄이기: 묶기·여신경보·지역·트렌드 판정 정밀화'
- 묶기(cluster): 날짜·시각 낱말(12월·1일·06시 등)과 그날 지나치게 흔한 낱말(AI 등)을
  유사도 계산에서 빼서 서로 다른 기사가 한 사안으로 엉키는 현상을 줄임
- credit_alerts: 사안 안 아무 기사 하나만 걸려도 경보가 되던 방식을 바꿔
  '대표 제목'이 경보 낱말을 포함하거나 2개 이상 기사가 포함할 때만 경보로 판정.
  칼럼·사설·기고, 연예·스포츠 주소, 무상증자·거래정지 해제 같은 호재·해소성 공시,
  해외 증시·가상자산 상장폐지는 제외
- 대구경북·트렌드: 네이버 질의 분류(k=지역/트렌드)만으로 붙던 표시를 없애고 제목 근거로만 판정.
  대구·경북 시군 이름 보강, 사건·사고는 트렌드에서 제외
- 매일신문 RSS 대체 주소 추가(영남일보·경북매일은 확인된 대체 주소가 없어 기존처럼 구글 site: 보충)

v6 (2026-12-07) — '요약문·문화·먹거리·지역 보강'
- og 필드: 언론사 RSS의 <description>·<pubDate>, 네이버 뉴스 검색 API의 description·pubDate를
  {"title","desc","pt"}로 담는다. 기사 페이지에는 따로 접속하지 않는다(배포용 RSS·공식 API 값만).
  사안(issues·section_issues·credit_alerts)의 대표 기사·more와, 헤드라인 작업에서 기사 페이지를
  열 수 없는 매체(조선·중앙·동아·매경·연합·한겨레·MBC)의 items에만 붙여 용량 증가를 줄인다.
- sections["문화"](국가유산·전시·공연·출판 등)·sections["먹거리"](한정판·디저트·내한 맛집 등) 추가
- 대구경북 지역지 RSS 2곳(대경일보·경북도민일보)과 지역 지표·주력 업종 네이버 질의 보강
- v6.1: 첫 실행 점검 반영 — 경북신문 RSS(주소 확인 안 됨) 제외, '영주권'이 대구경북으로 잡히던 오탐 수정,
  먹거리에서 위생·세균·나눔·후원·방송 맛집 소개 제외, 문화에서 연예인 건강·기업 홍보 전시 제외
"""
import base64
import datetime as dt
import email.utils
import html
import json
import os
import re
import sys
import threading
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor

KST = dt.timezone(dt.timedelta(hours=9))
UA = "Mozilla/5.0 (compatible; personal-news-digest/6.0)"
TIMEOUT = 15
OUT = os.environ.get("NEWS_OUT", "data/news.json")
RESOLVE_MAX = 120          # 네이버로 원문 주소를 찾아볼 상위 이슈 수
GDECODE_MAX = 350          # 구글 우회 주소를 원문으로 풀어 볼 최대 건수
GDECODE_SEC = 300          # 구글 풀기에 쓸 최대 시간(초)
GDECODE_BATCH = 10         # 한 번에 묶어 보내는 건수
BROWSER_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/126.0 Safari/537.36")

LOCK = threading.Lock()

# ── 1) 언론사 직접 RSS ─────────────────────────────────────────────
RSS = [
    ("연합뉴스", "통신", ["https://www.yna.co.kr/rss/news.xml"]),
    ("뉴시스", "통신", ["https://newsis.com/RSS/realnews.xml"]),
    ("뉴스1", "통신", ["https://www.news1.kr/rss/S1N1.xml", "https://rss.news1.kr/rss/S1N1.xml"]),
    ("KBS", "방송", ["https://news.kbs.co.kr/rss/rss.xml",
                    "https://news.kbs.co.kr/api/getRss?cate=0"]),
    ("MBC", "방송", ["https://imnews.imbc.com/rss/news/news_00.xml"]),
    ("SBS", "방송", ["https://news.sbs.co.kr/news/newsflashRssFeed.do?plink=RSSREADER",
                    "https://news.sbs.co.kr/news/SectionRssFeed.do?sectionId=02&plink=RSSREADER",
                    "https://news.sbs.co.kr/news/SRSSFeeds.do?plink=RSSREADER"]),
    ("SBS Biz", "방송", ["https://biz.sbs.co.kr/rss/news.xml"]),
    ("YTN", "방송", ["https://www.ytn.co.kr/_ln/rss",
                    "https://www.ytn.co.kr/rss/0102.xml",
                    "https://www.ytn.co.kr/rss/rss_news.php"]),
    ("노컷뉴스", "방송", ["https://rss.nocutnews.co.kr/nocutnews.xml"]),
    ("조선일보", "종합", ["https://www.chosun.com/arc/outboundfeeds/rss/?outputType=xml"]),
    ("중앙일보", "종합", ["https://www.joongang.co.kr/rss/total.xml",
                       "https://rss.joins.com/joins_news_list.xml"]),
    ("동아일보", "종합", ["https://rss.donga.com/total.xml"]),
    ("한겨레", "종합", ["https://www.hani.co.kr/rss/"]),
    ("경향신문", "종합", ["https://www.khan.co.kr/rss/rssdata/total_news.xml"]),
    ("한국일보", "종합", ["https://www.hankookilbo.com/rss/news.xml",
                       "https://rss.hankookilbo.com/daily/dh_main.xml"]),
    ("서울신문", "종합", ["https://www.seoul.co.kr/xml/rss/rss_top_news.xml",
                       "https://www.seoul.co.kr/xml/rss/rss_economy.xml"]),
    ("국민일보", "종합", ["https://www.kmib.co.kr/rss/data/kmibRssAll.xml"]),
    ("세계일보", "종합", ["https://www.segye.com/Articles/RSSList/segye_recent.xml"]),
    ("문화일보", "종합", ["https://www.munhwa.com/rss/all.xml"]),
    ("한국경제", "경제", ["https://www.hankyung.com/feed/all-news"]),
    ("매일경제", "경제", ["https://www.mk.co.kr/rss/30000001/"]),
    ("서울경제", "경제", ["https://www.sedaily.com/rss/newsall",
                       "https://www.sedaily.com/RSS/S1N1.xml"]),
    ("이데일리", "경제", ["https://www.edaily.co.kr/rss/rss.xml"]),
    ("머니투데이", "경제", ["https://rss.mt.co.kr/mt_news.xml",
                        "https://www.mt.co.kr/rss/news.xml"]),
    ("아시아경제", "경제", ["https://www.asiae.co.kr/rss/all.htm",
                        "https://view.asiae.co.kr/rss/all.htm",
                        "https://www.asiae.co.kr/rss/latest.xml"]),
    ("파이낸셜뉴스", "경제", ["https://www.fnnews.com/rss/r20/fn_realnews_all.xml"]),
    ("헤럴드경제", "경제", ["https://biz.heraldcorp.com/rss/google/newsAll",
                        "https://biz.heraldcorp.com/rss/google/economy"]),
    ("이투데이", "경제", ["https://rss.etoday.co.kr/eto/etoday_news_all.xml"]),
    ("아주경제", "경제", ["https://www.ajunews.com/rss/news.xml"]),
    ("뉴스핌", "경제", ["https://www.newspim.com/rss/news.xml"]),
    ("전자신문", "IT", ["https://rss.etnews.com/Section901.xml"]),
    ("지디넷코리아", "IT", ["https://feeds.feedburner.com/zdkorea"]),
    ("블로터", "IT", ["https://www.bloter.net/rss/allArticle.xml"]),
    ("디지털데일리", "IT", ["https://www.ddaily.co.kr/rss/allArticle.xml"]),
    ("테크M", "IT", ["https://www.techm.kr/rss/allArticle.xml"]),
    ("아이티조선", "IT", ["https://it.chosun.com/rss/news.xml"]),
    ("아이뉴스24", "IT", ["https://www.inews24.com/rss/news_all.xml"]),
    ("대한금융신문", "금융", ["https://www.kbanker.co.kr/rss/allArticle.xml"]),
    ("매일신문", "대구경북", ["https://www.imaeil.com/rss/allNews", "https://www.imaeil.com/rss"]),
    ("영남일보", "대구경북", ["https://www.yeongnam.com/rss/allArticle.xml"]),
    ("경북일보", "대구경북", ["https://www.kyongbuk.co.kr/rss/allArticle.xml"]),
    ("대구신문", "대구경북", ["https://www.idaegu.co.kr/rss/allArticle.xml"]),
    ("경북매일", "대구경북", ["https://www.kbmaeil.com/rss/allArticle.xml"]),
    ("대구일보", "대구경북", ["https://www.idaegu.com/rss/allArticle.xml"]),
    ("대경일보", "대구경북", ["https://www.dkilbo.com/rss/allArticle.xml"]),
    ("경북도민일보", "대구경북", ["https://www.hidomin.com/rss/allArticle.xml"]),
    ("더피알", "트렌드", ["https://www.the-pr.co.kr/rss/allArticle.xml"]),
    ("매드타임스", "트렌드", ["https://www.madtimes.org/rss/allArticle.xml"]),
    ("브랜드브리프", "트렌드", ["https://www.brandbrief.co.kr/rss/allArticle.xml"]),
    ("데일리팝", "트렌드", ["https://www.dailypop.kr/rss/allArticle.xml"]),
    ("EBN", "경제", ["https://www.ebn.co.kr/rss/allArticle.xml"]),
]

# ── 2) 구글뉴스 site: 검색 (RSS 실패 매체 보충) ────────────────────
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
    ("JTBC", "news.jtbc.co.kr"), ("KBS", "news.kbs.co.kr"), ("SBS", "news.sbs.co.kr"),
    ("YTN", "ytn.co.kr"), ("MBC", "imnews.imbc.com"),
    ("대한금융신문", "kbanker.co.kr"), ("한국금융신문", "fntimes.com"),
    ("전자신문", "etnews.com"), ("지디넷코리아", "zdnet.co.kr"), ("디지털데일리", "ddaily.co.kr"),
    ("아이뉴스24", "inews24.com"), ("아이티조선", "it.chosun.com"),
    ("스포츠조선", "sports.chosun.com"), ("스포츠서울", "sportsseoul.com"),
    ("일간스포츠", "isplus.com"), ("OSEN", "osen.co.kr"), ("스타뉴스", "starnewskorea.com"),
    ("매일신문", "imaeil.com"), ("영남일보", "yeongnam.com"), ("대구일보", "idaegu.com"),
    ("경북일보", "kyongbuk.co.kr"), ("대구신문", "idaegu.co.kr"), ("경북매일", "kbmaeil.com"),
]

# ── 3) 구글뉴스 '주요 뉴스'·분야별 헤드라인 ────────────────────────
HOT = [
    ("주요", "https://news.google.com/rss?hl=ko&gl=KR&ceid=KR:ko"),
    ("국내", "https://news.google.com/rss/headlines/section/topic/NATION?hl=ko&gl=KR&ceid=KR:ko"),
    ("경제", "https://news.google.com/rss/headlines/section/topic/BUSINESS?hl=ko&gl=KR&ceid=KR:ko"),
    ("국제", "https://news.google.com/rss/headlines/section/topic/WORLD?hl=ko&gl=KR&ceid=KR:ko"),
    ("IT", "https://news.google.com/rss/headlines/section/topic/TECHNOLOGY?hl=ko&gl=KR&ceid=KR:ko"),
    ("연예", "https://news.google.com/rss/headlines/section/topic/ENTERTAINMENT?hl=ko&gl=KR&ceid=KR:ko"),
    ("스포츠", "https://news.google.com/rss/headlines/section/topic/SPORTS?hl=ko&gl=KR&ceid=KR:ko"),
]

# ── 4) 구글뉴스 키워드 검색 (OR 연산자 지원) ──────────────────────
G_QUERIES = [
    ("신용", "기업회생 OR 법정관리 OR 워크아웃"),
    ("신용", "부도 OR 임금체불 OR 폐업 기업"),
    ("신용", "신용등급 하향 OR 등급 전망 부정적"),
    ("신용", "PF 부실 OR 미분양 OR 경매 낙찰가율"),
    ("신용", "연체율 OR 충당금 OR 부실채권 은행"),
    ("신용", "대출금리 OR 코픽스 OR 가계대출 총량"),
    ("신용", "자본잠식 OR 상장폐지 OR 거래정지"),
    ("지역", "대구 경제 OR 경북 경제"),
    ("지역", "포항 철강 OR 구미 산단 OR 대구 자동차부품"),
    ("지역", "대구 아파트 OR 대구 미분양 OR 대구 건설사"),
    ("트렌드", "품절 대란 OR 오픈런 OR 팝업스토어 방문객"),
    ("연예", "박스오피스 OR 시청률 OR 차트 1위"),
    ("스포츠", "경기 결과 OR 연승 OR 우승 프로"),
]

# ── 5) 네이버 뉴스 검색 전용 질의 (단일 구문 — '|' 미사용) ─────────
#     일반 경제·산업·지역·소비 낱말만 쓴다(특정 회사·기관 이름 없음).
NAVER_QUERIES = [
    # 여신 조기경보 (재무·공시·구조조정)
    ("신용", "회생절차 개시"), ("신용", "법정관리 기업"), ("신용", "워크아웃 신청"),
    ("신용", "신용등급 강등"), ("신용", "신용등급 하향"),
    ("신용", "감사의견 거절"), ("신용", "감사의견 한정"),
    ("신용", "자본잠식 기업"), ("신용", "상장폐지 결정"), ("신용", "거래정지 기업"),
    ("신용", "기한이익상실"), ("신용", "유동성 위기 기업"), ("신용", "어음 부도"),
    ("신용", "공장 가동 중단"), ("신용", "구조조정 희망퇴직"), ("신용", "임금체불 기업"),
    # 여신 조기경보 (건설·PF·은행·우발채무)
    ("신용", "건설사 법정관리"), ("신용", "시공사 부도"),
    ("신용", "PF 부실"), ("신용", "브릿지론 대주단"), ("신용", "준공 후 미분양"),
    ("신용", "기업대출 연체율"), ("신용", "부실채권 은행"),
    ("신용", "회사채 발행 금리"), ("신용", "은행 대출 규제"), ("신용", "지방은행 실적"),
    ("신용", "기업 횡령 배임"), ("신용", "분식회계 제재"), ("신용", "국세청 세무조사 기업"),
    ("신용", "공정위 과징금"), ("신용", "중대재해 사업장"), ("신용", "영업정지 처분"),
    # 거시·업황
    ("경제", "수출 실적 품목별"), ("경제", "산업활동동향"), ("경제", "제조업 가동률"),
    ("경제", "관세 품목 협상"), ("경제", "반덤핑 관세"),
    ("경제", "석유화학 구조조정"), ("경제", "철강 수입재"), ("경제", "수주 계약 체결"),
    # 지역 (대구·경북)
    ("지역", "포항 철강"), ("지역", "구미 산단"), ("지역", "대구 자동차부품"),
    ("지역", "대구 경제"), ("지역", "경북 경제"),
    ("지역", "대구 미분양"), ("지역", "대구 아파트"), ("지역", "대구 건설사"),
    ("지역", "대구경북 신공항"),
    ("지역", "한은 대구경북본부"), ("지역", "한은 포항본부"), ("지역", "동북지방통계청"),
    ("지역", "대구 경북 수출"), ("지역", "포항 2차전지"), ("지역", "구미 반도체"),
    ("지역", "대구 섬유"), ("지역", "경북 건설사"),
    # 문화·예술
    ("문화", "국가유산 지정"), ("문화", "유네스코 등재"), ("문화", "전시 관람객"),
    ("문화", "공연 매진"), ("문화", "베스트셀러 순위"), ("문화", "미술품 경매 낙찰"),
    ("문화", "문학상 수상"), ("문화", "뮤지컬 흥행"),
    # 트렌드·화젯거리
    ("트렌드", "편의점 매출 급증"), ("트렌드", "품절 대란"), ("트렌드", "팝업스토어 방문객"),
    ("트렌드", "소비 트렌드 조사"), ("트렌드", "오픈런 인기"),
    ("트렌드", "국내 여행 인기"), ("트렌드", "신차 출시 사전계약"),
    # 먹거리
    ("트렌드", "한정판 완판"), ("트렌드", "한정 메뉴 품절"), ("트렌드", "디저트 열풍"),
    ("트렌드", "내한 맛집 화제"), ("트렌드", "편의점 디저트 인기"), ("트렌드", "K푸드 열풍"),
    ("연예", "박스오피스 1위"), ("스포츠", "프로야구 프로축구 경기 결과"),
]

NAVER_ID = os.environ.get("NAVER_CLIENT_ID", "").strip()
NAVER_SECRET = os.environ.get("NAVER_CLIENT_SECRET", "").strip()

MAX_BYTES = 5 * 1024 * 1024   # 응답 하나당 5MB 상한
OG_DESC_MAX = 160             # og.desc 최대 글자 수
# 헤드라인 작업에서 기사 페이지를 열 수 없는 매체 → items에도 og를 붙인다
OG_ITEM_OUTLETS = {"조선일보", "중앙일보", "동아일보", "매일경제", "연합뉴스", "한겨레", "MBC", "MBC 뉴스"}
CTRL_RE = re.compile(r"[\x00-\x1f\x7f\u200b-\u200f\u2028-\u202e\u2060-\u2064\ufeff]")

# ── 매체 등급(점수 가중치) ──
MAJOR = {"연합뉴스", "뉴시스", "뉴스1", "KBS", "MBC", "SBS", "YTN", "JTBC",
         "조선일보", "중앙일보", "동아일보", "한겨레", "경향신문", "한국일보", "서울신문",
         "국민일보", "세계일보", "문화일보", "매일경제", "한국경제", "서울경제", "머니투데이",
         "파이낸셜뉴스", "아시아경제", "헤럴드경제", "이데일리", "아주경제", "이투데이",
         "조선비즈", "Chosunbiz", "뉴스핌", "SBS Biz", "노컷뉴스", "전자신문"}
SPECIAL = {"지디넷코리아", "디지털데일리", "블로터", "테크M", "아이뉴스24", "아이티조선",
           "스포츠조선", "스포츠서울", "스포츠동아", "스포츠경향", "일간스포츠", "OSEN",
           "스타뉴스", "스포츠투데이", "대한금융신문", "한국금융신문",
           "매일신문", "영남일보", "대구일보", "경북일보", "대구신문", "경북매일",
           "대경일보", "경북도민일보", "경북신문",
           "더피알", "매드타임스", "브랜드브리프", "데일리팝"}

# ── 거르기·점수 낱말 ──
JUNK_RE = re.compile(
    r"\[(사진|포토|포토뉴스|화보|부고|인사|표|알림|게시판|동정|운세|오늘의 운세|날씨|내일날씨|오늘날씨|"
    r"내주날씨|모닝와이드|이 시각 헤드라인|헤드라인|영상|쇼츠|카드뉴스|그래픽|뉴스 ?브리핑|"
    r"오늘의 국회일정|국회일정|정부 주요 일정|증시일정|전국 주요 신문 톱뉴스)[^\]]*\]"
    r"|별세|모친상|부친상|빙모상|빙부상|장인상|장모상|본인상|오늘의 운세|띠별 운세|별자리 운세"
    r"|(강풍|한파|풍랑|대설|건조|호우|폭염|미세먼지|초미세먼지)(주의보|경보)"
    r"|영하 ?\d+도까지|곳곳 비|곳곳 눈|비·눈|눈·비|세계의 날씨|외국환율고시표|검색결과가 없습니다|다시보기|이 시각 헤드라인"
    r"|텔레\s*@|@[A-Za-z0-9_]{4,}|(대출|주식|코인)\s*(디비|DB)|급전|신불자")
KANA_RE = re.compile(r"[぀-ヿ]")
HANGUL_RE = re.compile(r"[가-힣]")
FOREIGN_PATH_RE = re.compile(r"/(jp|en|cn|english|japanese|chinese)(/|-)", re.I)
# SNS·인스타 제외 — 소비 트렌드·화젯거리 기사가 오감점되지 않도록
GOSSIP_RE = re.compile(r"열애|결혼|이혼|재혼|프러포즈|임신|출산|♥|핫피플|Oh!쎈|근황|"
                       r"파경|불화|화보|D라인|품절녀|품절남|웨딩")
# 고위험 여신 조기경보(EWS) 낱말
CREDIT_ALERT_RE = re.compile(
    r"회생절차|기업회생|회생계획|회생 ?신청|회생법원|법정관리|워크아웃|부도|임금체불|폐업|"
    r"등급[^,…·]{0,6}(하향|강등)|등급 전망 ?(하향|부정적)|"
    r"감사의견 거절|감사의견 한정|자본잠식|상장폐지|거래정지|관리종목|기한이익상실|유동성 위기|"
    r"PF ?부실|브릿지론|준공 후 미분양|연체율|부실채권|가동 중단|구조조정|희망퇴직|(?<!금)감원|"
    r"횡령|배임|분식회계|세무조사|과징금|중대재해|영업정지|매각 무산")
# 일반 여신·거시 참고 낱말
CREDIT_RE = re.compile(r"금리|대출|연체|부실|충당금|PF|미분양|경매|회생|법정관리|워크아웃|부도|"
                       r"체불|폐업|신용등급|강등|구조조정|감원|환율|관세|수출|코스피|"
                       r"반도체|철강|석유화학|이차전지|2차전지|조선|건설사|대구|경북|포항|구미")
# 대구·경북 지명(동음이의어가 흔한 곳은 '군·시'까지 붙여서만 인정)
REG_RE = re.compile(r"대구|경북|경상북도|포항|구미|경산|안동|김천|영천|칠곡|영덕|영주(?!권)|문경|예천|"
                    r"울진|울릉|청송|봉화|의성|군위|달서|달성군|수성구|동대구|서대구|엑스코|"
                    r"경주시|경주에서|경주 APEC|황리단길|영양군|상주시|고령군|성주군|청도군|"
                    r"(?<![A-Za-z])TK(?![A-Za-z])")
TREND_RE = re.compile(r"품절 ?대란|오픈런|팝업 ?스토어|팝업|편의점 신상|소비 트렌드|트렌드|"
                      r"MZ|유행|열풍|역주행|챌린지|히트 ?상품|라이프스타일|신차 출시|사전계약|"
                      r"인증샷|핫플|굿즈|한정판|웨이팅|디저트|맛집|여행지|크리스마스|연말 ?모임|인기몰이|"
                      r"캠페인|콜라보|광고|마케팅|홀리데이|시즌 한정")
_TREND_BLOCK = ("금융", "사회", "기업", "IT·테크", "국제")
# 문화·예술(순수예술·국가유산·출판). K팝·방송·영화 흥행은 연예라 제외
CULTURE_RE = re.compile(r"유네스코|국가유산|문화유산|무형유산|기록유산|국보|보물 지정|사적 지정|문화재|"
                        r"박물관|미술관|전시회|특별전|기획전|개인전|비엔날레|아트페어|미술품|경매 낙찰|"
                        r"오페라|뮤지컬|클래식|오케스트라|교향악단|필하모닉|국악|연극|발레|무용|"
                        r"출판|문학상|베스트셀러|소설가|시인|도서전|작가|공예|한지|전통문화")
CULTURE_EXCL_RE = re.compile(r"아이돌|K팝|케이팝|컴백|앨범|시청률|박스오피스|관객 ?수|예능|드라마|"
                             r"건강|불참|열애|결혼|방제|재선충|저축은행|은행 로비|후원|기부")
# 먹거리 화제(트렌드 하위). 실적·수출 통계는 기업·경제라 제외
FOOD_RE = re.compile(r"디저트|빵|베이커리|케이크|쿠키|도넛|푸딩|간식|과자|라면|도시락|떡|탕후루|"
                     r"맛집|먹방|카페 신메뉴|한정 메뉴|시즌 메뉴|메뉴 품절|K푸드|케이푸드|음식|요리|"
                     r"두쫀쿠|머랭|황치즈|편의점 (신상|디저트|도시락)")
FOOD_EXCL_RE = re.compile(r"실적|영업이익|매출액|수출액|수출 실적|식중독|이물질|위생|세균|검출|리콜|회수|"
                          r"가격 인상|나눔|후원|기부|봉사|생생정보|오늘방송|방송맛집|챔피언십|대회|기내")


def trend_outlet_ok(it):
    """트렌드 전문지 RSS 기사라도 금융·사건·기업·IT·국제 낱말이 있으면 트렌드로 보지 않는다."""
    if it.get("k") != "트렌드" or it.get("via") != "rss":
        return False
    t = it["t"]
    if CREDIT_ALERT_RE.search(t) or INCIDENT_RE.search(t) or re.search(r"무죄|유죄|시세조종", t):
        return False
    return not any(rx.search(t) for s, rx in SEC_KW if s in _TREND_BLOCK)


# 칼럼·사설·기고 (여신경보에서 제외)
OPINION_RE = re.compile(r"[\[\(<][^\]\)>]{0,12}(칼럼|사설|기고|시론|논단|기자수첩|데스크|오피니언|"
                        r"포럼|시평|광장|프리즘|분수대|만물상|여적|횡설수설)[^\]\)>]{0,8}[\]\)>]")
OPINION_URL_RE = re.compile(r"/(opinion|column|editorial|oped|commentary)s?(/|$)", re.I)
# 경보 낱말이 있어도 여신 위험이 아닌 '해소·호재·해외·코인' 유형
CALERT_EXCL_RE = re.compile(r"무상증자|거래정지 ?해제|매매거래정지 ?해제|관리종목 ?(지정 )?해제|"
                            r"회생절차 종결|상장폐지 ?(사유 )?해소|환급|"
                            r"나스닥|뉴욕증권거래소|NYSE|해외거래소|코인|토큰|가상자산|위믹스|합병 종결|"
                            r"상폐 ?기준|상장폐지 ?기준|기준 완화|숨통|안도|딛고|상장 도전|출간|\(없음\)")
# 군소 매체 단독 보도는 이 '강한 신호'가 제목에 있을 때만 경보로 인정
STRONG_ALERT_RE = re.compile(r"회생|법정관리|워크아웃|부도|자본잠식|감사의견|기한이익상실|임금체불|"
                             r"영업정지|연체율|부실채권|신용등급|등급 하향|등급 강등|매각 무산|유동성 위기|"
                             r"PF ?부실|브릿지론|분식회계|횡령|배임")
EXCL_RE = re.compile(r"^\s*\[단독\]|\(단독\)|\[단독\]")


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


def strip_tracking(u):
    p = urllib.parse.urlparse(u)
    if not p.query:
        return u
    q = [(k, v) for k, v in urllib.parse.parse_qsl(p.query, keep_blank_values=True)
         if not k.lower().startswith(("utm_", "outurl", "fbclid", "gclid"))]
    return urllib.parse.urlunparse(p._replace(query=urllib.parse.urlencode(q)))


def safe_text(s, n=200):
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
    if d.tzinfo is None:
        d = d.replace(tzinfo=KST)
    return d.astimezone(KST)


TAG_RE = re.compile(r"<[^>]+>")


def clean(s):
    return safe_text(re.sub(r"\s+", " ", html.unescape(TAG_RE.sub("", s or ""))).strip())


def og_desc(raw, title=""):
    """RSS·네이버 요약문 정리: 태그 제거, 제목과 같거나 너무 짧으면 버림, 최대 OG_DESC_MAX자."""
    d = safe_text(re.sub(r"\s+", " ", html.unescape(TAG_RE.sub("", html.unescape(raw or "")))).strip(),
                  OG_DESC_MAX + 40)
    if len(d) < 20 or d == title or d.startswith(title[:30] + " ") and len(d) <= len(title) + 5:
        return ""
    if len(d) > OG_DESC_MAX:
        d = d[:OG_DESC_MAX].rstrip() + "…"
    return d


def og_of(it):
    """수집 단계 값(rss·naver만)으로 og 객체를 만든다. 요약문이 없으면 None."""
    if it.get("via") not in ("rss", "naver") or not it.get("d"):
        return None
    return {"title": it["t"], "desc": it["d"], "pt": it.get("at", "")}


def strip_outlet_suffix(title, outlet):
    t = re.sub(r"\s+[-|]\s+[^-|]{1,25}$", "", title).strip()
    return t or title


def is_cut(t):
    return t.endswith("...") or t.endswith("…") or t.endswith("..")


def parse_rss(xml_bytes, outlet, kind, via, hot=None):
    items = []
    try:
        root = ET.fromstring(xml_bytes)
    except ET.ParseError:
        return items
    for rank, it in enumerate(root.iter("item")):
        title = clean(it.findtext("title"))
        link = safe_url(it.findtext("link"))
        pub = parse_date(it.findtext("pubDate") or it.findtext("{http://purl.org/dc/elements/1.1/}date"))
        src_el = it.find("source")
        o = outlet
        if via == "gnews" and src_el is not None and (src_el.text or "").strip():
            o = safe_text(src_el.text, 30)
        if not title or not link:
            continue
        row = {
            "t": strip_outlet_suffix(title, o) if via == "gnews" else title,
            "u": strip_tracking(link), "o": o, "k": kind,
            "at": pub.strftime("%Y-%m-%d %H:%M") if pub else "",
            "via": via,
        }
        if via == "rss":   # 구글뉴스 RSS의 description은 다른 기사 목록이라 쓰지 않는다
            desc = og_desc(it.findtext("description"), title)
            if desc:
                row["d"] = desc
        if hot:
            row["hot"] = hot
            row["hr"] = rank + 1
        items.append(row)
    return items


RSS_STATUS = {}


def fetch_rss(entry):
    outlet, kind, urls = entry
    last = "empty"
    for n, url in enumerate(urls, 1):
        try:
            got = parse_rss(http_get(url), outlet, kind, "rss")
        except Exception as e:  # noqa: BLE001
            last = type(e).__name__
            continue
        if got:
            with LOCK:
                RSS_STATUS[outlet] = n
            return got, None
        last = "empty"
    with LOCK:
        RSS_STATUS[outlet] = "fail"
    return [], f"{outlet} RSS: {last}"


def fetch_site(entry):
    outlet, domain = entry
    try:
        return parse_rss(http_get(gnews_url(f"site:{domain}")), outlet, "site", "gnews"), None
    except Exception as e:  # noqa: BLE001
        return [], f"{outlet} 구글뉴스: {type(e).__name__}"


def fetch_hot(entry):
    kind, url = entry
    try:
        return parse_rss(http_get(url), "", kind, "gnews", hot=kind), None
    except Exception as e:  # noqa: BLE001
        return [], f"구글 주요뉴스({kind}): {type(e).__name__}"


def fetch_query_g(entry):
    kind, q = entry
    try:
        return parse_rss(http_get(gnews_url(q)), "", kind, "gnews"), None
    except Exception as e:  # noqa: BLE001
        return [], f"구글뉴스 키워드: {type(e).__name__}"


DOMAIN_OUTLET = {d: o for o, d in SITES}
DOMAIN_OUTLET.update({
    "bloter.net": "블로터", "techm.kr": "테크M", "the-pr.co.kr": "더피알",
    "madtimes.org": "매드타임스", "brandbrief.co.kr": "브랜드브리프", "dailypop.kr": "데일리팝",
    "ebn.co.kr": "EBN", "sports.donga.com": "스포츠동아", "sports.khan.co.kr": "스포츠경향",
    "sportsworldi.com": "스포츠월드", "mydaily.co.kr": "마이데일리", "xportsnews.com": "엑스포츠뉴스",
    "newsen.com": "뉴스엔", "tenasia.co.kr": "텐아시아", "spotvnews.com": "스포티비뉴스",
    "joynews24.com": "조이뉴스24", "businesspost.co.kr": "비즈니스포스트", "blockmedia.co.kr": "블록미디어",
    "dt.co.kr": "디지털타임스", "bizwatch.co.kr": "비즈워치",
    "dkilbo.com": "대경일보", "hidomin.com": "경북도민일보", "kbsm.net": "경북신문",
})
OUTLET_DOMAINS = defaultdict(set)
for _d, _o in DOMAIN_OUTLET.items():
    OUTLET_DOMAINS[_o].add(_d)
OUTLET_DOMAINS["조선비즈"].add("chosun.com")
OUTLET_DOMAINS["Chosunbiz"].add("chosun.com")
OUTLET_DOMAINS["헤럴드경제"].add("heraldcorp.com")
OUTLET_DOMAINS["MBC 뉴스"].add("imbc.com")


def outlet_from_url(u):
    host = urllib.parse.urlparse(u).netloc.lower()
    best = ""
    for d, o in DOMAIN_OUTLET.items():
        if (host == d or host.endswith("." + d)) and len(d) > len(best):
            best = d
    return DOMAIN_OUTLET[best] if best else (host.removeprefix("www.") or "네이버뉴스")


NAVER_STAT = {"calls": 0, "fail": 0, "resolve_calls": 0, "resolve_ok": 0}


def naver_search(q, display=50):
    url = ("https://openapi.naver.com/v1/search/news.json?query=" + urllib.parse.quote(q)
           + f"&display={display}&sort=date")
    data = json.loads(http_get(url, {"X-Naver-Client-Id": NAVER_ID,
                                     "X-Naver-Client-Secret": NAVER_SECRET}))
    out = []
    for it in data.get("items", []):
        u = safe_url(it.get("originallink")) or safe_url(it.get("link"))
        pub = parse_date(it.get("pubDate"))
        t = clean(it.get("title"))
        if t and u:
            u = strip_tracking(u)
            row = {"t": t, "u": u, "o": outlet_from_url(u),
                   "at": pub.strftime("%Y-%m-%d %H:%M") if pub else "", "via": "naver"}
            desc = og_desc(it.get("description"), t)
            if desc:
                row["d"] = desc
            out.append(row)
    return out


def fetch_query_naver(entry):
    kind, q = entry
    with LOCK:
        NAVER_STAT["calls"] += 1
    try:
        rows = naver_search(q, 80)
    except Exception as e:  # noqa: BLE001
        with LOCK:
            NAVER_STAT["fail"] += 1
        return [], f"네이버 키워드({q}): {type(e).__name__}"
    for r in rows:
        r["k"] = kind
    return rows, None


# ── 정리·묶기·점수 ────────────────────────────────────────────────

def norm_url(u):
    p = urllib.parse.urlparse(u)
    host = p.netloc.lower().removeprefix("www.").removeprefix("m.").removeprefix("mobile.")
    keep = [kv for kv in p.query.split("&")
            if re.match(r"(idxno|num|newsId|articleId|news_id|key|no|aid|ud|seq)=", kv)]
    return host + p.path.rstrip("/") + ("?" + "&".join(keep) if keep else "")


BRACKET_RE = re.compile(r"^\s*(\[[^\]]{1,15}\]\s*)+")


def title_key(t):
    t = BRACKET_RE.sub("", t)
    t = re.sub(r"(\.{2,}|…)$", "", t)
    return re.sub(r"[^가-힣A-Za-z0-9]", "", t)[:18]


def is_junk(it):
    t, u = it["t"], it["u"]
    if JUNK_RE.search(t) or KANA_RE.search(t) or not HANGUL_RE.search(t):
        return True
    if FOREIGN_PATH_RE.search(urllib.parse.urlparse(u).path):
        return True
    return False


def dedup(items):
    pri = {"rss": 0, "naver": 1, "gnews": 2}
    by_u, by_t, out = {}, {}, []
    for it in sorted(items, key=lambda x: (pri.get(x["via"], 3), x.get("hot") is None)):
        nu, tk = norm_url(it["u"]), (it["o"], title_key(it["t"]))
        loose = title_key(it["t"])
        prev = by_u.get(nu) or by_t.get(tk) or (by_t.get(("*", loose)) if it["via"] == "gnews" else None)
        if prev is not None:
            if is_cut(prev["t"]) and not is_cut(it["t"]) and title_key(prev["t"])[:12] == loose[:12]:
                prev["t"] = it["t"]
            if it.get("hot") and (not prev.get("hot") or it["hr"] < prev.get("hr", 99)):
                prev["hot"], prev["hr"] = it["hot"], it["hr"]
            if prev["o"] in ("", "네이버뉴스") and it["o"]:
                prev["o"] = it["o"]
            if not prev.get("d") and it.get("d") and it["via"] in ("rss", "naver") \
                    and prev["via"] in ("rss", "naver"):
                prev["d"] = it["d"]
            continue
        it = dict(it)
        if is_cut(it["t"]):
            it["cut"] = 1
        by_u[nu] = it
        by_t[tk] = it
        if it["via"] != "gnews":
            by_t.setdefault(("*", loose), it)
        out.append(it)
    return out


STOP = set("""단독 종합 속보 포토 사진 오늘 내일 어제 올해 내년 이번 지난 위해 대한 관련 등 및 것 수
정부 국내 한국 시장 업계 기업 가능성 전망 우려 논란 확대 추진 최대 최고 역대 만에 이후 이상 이하
가운데 속에 앞두고 통해 대해 따라 위한 사실상 결국 다시 하는 했다 한다 있다 없다 나선 나섰다 돌입 본격
의혹 혐의 수사 경찰 검찰 종료 집행 강제수사 압수수색 압색 종합2보 종합보 1보 2보""".split())
TOKEN_RE = re.compile(r"[가-힣A-Za-z0-9.%→]{2,}")
JOSA_RE = re.compile(r"(으로서|으로써|에서는|에게서|이라는|라는|에서|에게|으로|부터|까지|조차|마저|"
                     r"처럼|보다|하고|이며|이고|은|는|이|가|을|를|에|의|도|로|과|와|만|서|란)$")


DATE_TOK_RE = re.compile(r"\d{1,4}(년|월|일|시|분|초|주|주년|분기|차)?|\d+(\.\d+)?%?")


def tokens(t):
    t = BRACKET_RE.sub("", t)
    toks = set()
    for w in TOKEN_RE.findall(t):
        w = w.strip(".")
        if DATE_TOK_RE.fullmatch(w):   # 12월·1일·06시·2026년 같은 날짜 낱말은 묶기 근거에서 제외
            continue
        if not re.fullmatch(r"[0-9.%→]+", w):
            w = JOSA_RE.sub("", w)
        if len(w) >= 2 and w not in STOP:
            toks.add(w)
    return toks


def bigrams(t):
    s = re.sub(r"[^가-힣A-Za-z0-9]", "", BRACKET_RE.sub("", t))
    return {s[i:i + 2] for i in range(len(s) - 1)}


def similar(a_tok, a_bg, b_tok, b_bg, rare=frozenset()):
    inter_set = a_tok & b_tok
    inter = len(inter_set)
    m = max(1, min(len(a_tok), len(b_tok)))
    if inter >= 3 and inter / m >= 0.34:
        return True
    if inter >= 2 and inter / m >= 0.6:
        return True
    dice = 2 * len(a_bg & b_bg) / (len(a_bg) + len(b_bg)) if a_bg and b_bg else 0
    if dice >= 0.5 or (dice >= 0.38 and inter >= 2):
        return True
    if inter >= 2 and inter_set & rare:
        return True
    return False


def merge_groups(groups, toks):
    cores = []
    for g in groups:
        cnt = defaultdict(int)
        for i in g["idx"]:
            for w in toks[i]:
                cnt[w] += 1
        need = max(1, int(0.4 * len(g["idx"]) + 0.5)) if len(g["idx"]) > 2 else 1
        cores.append({w for w, n in cnt.items() if n >= need})
    parent = list(range(len(groups)))

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    index = defaultdict(list)
    for gid, c in enumerate(cores):
        for w in c:
            index[w].append(gid)
    for gid, c in enumerate(cores):
        if len(groups[gid]["idx"]) < 2:
            continue
        seen = set()
        for w in c:
            for h in index[w]:
                if h <= gid or h in seen:
                    continue
                seen.add(h)
                if len(groups[h]["idx"]) < 2:
                    continue
                inter = len(c & cores[h])
                if inter >= 2 and inter / max(1, min(len(c), len(cores[h]))) >= 0.3:
                    parent[find(h)] = find(gid)
    merged = {}
    for gid, g in enumerate(groups):
        r = find(gid)
        if r not in merged:
            merged[r] = {"sig": g["sig"], "idx": []}
        merged[r]["idx"] += g["idx"]
    out = list(merged.values())
    for g in out:
        g["idx"].sort()
    return out


def cluster(items):
    groups = []
    index = defaultdict(set)
    toks = [tokens(it["t"]) for it in items]
    df = defaultdict(int)
    for tk in toks:
        for w in tk:
            df[w] += 1
    # 그날 너무 흔한 낱말(예: AI·반도체·트럼프)은 사안을 가르지 못하므로 유사도 계산에서 뺀다
    common_n = max(40, int(0.012 * len(items)))
    common = {w for w, n in df.items() if n > common_n}
    if common:
        toks = [tk - common for tk in toks]
    rare =frozenset(w for w, n in df.items()
                     if 2 <= n <= 8 and len(w) >= 3 and not re.search(r"[0-9]", w))
    for i, it in enumerate(items):
        tk, bg = toks[i], bigrams(it["t"])
        cand = set()
        for w in tk:
            cand |= index.get(w, set())
        best = None
        for gid in sorted(cand):
            if any(similar(tk, bg, st, sb, rare) for st, sb in groups[gid]["sig"]):
                best = gid
                break
        if best is None:
            best = len(groups)
            groups.append({"sig": [], "idx": []})
        g = groups[best]
        g["idx"].append(i)
        if len(g["sig"]) < 3:
            g["sig"].append((tk, bg))
            for w in tk:
                index[w].add(best)
    groups = merge_groups(groups, toks)
    for gid, g in enumerate(groups):
        outlets = {items[i]["o"] for i in g["idx"]}
        for i in g["idx"]:
            items[i]["c"] = gid
            items[i]["n"] = len(outlets)
    return items, groups


SEC_URL = [("스포츠", r"/sports?/|sports\.|/baseball/|/football/|/golf/"),
           ("연예", r"/entertain|/enter|/star/|/culture/movie|/broadcast/|/music/"),
           ("부동산", r"/realestate|/estate|/land/|/building/"),
           ("국제", r"/international|/world/|/inter/|/global"),
           ("IT·테크", r"/it/|/tech|/science|/it-science"),
           ("금융", r"/finance|/stock|/money|/market"),
           ]
SEC_KW = [
    ("스포츠", r"야구|축구|농구|배구|골프|KBO|MLB|K리그|EPL|프로농구|프로배구|월드컵|올림픽|감독|선수|"
              r"홈런|타율|골 |데뷔골|우승|연승|연패|e스포츠|LCK|롤드컵|KPGA|KLPGA|LPGA|PGA|FA "),
    ("연예", r"박스오피스|시청률|관객|드라마|영화|배우|가수|아이돌|컴백|앨범|차트|콘서트|투어|넷플릭스|"
            r"예능|OTT|빌보드|K팝|케이팝|팬미팅|시상식|엔터"),
    ("부동산", r"아파트|집값|전셋값|전세|월세|분양|청약|미분양|재건축|재개발|PF|건설사|부동산|토지거래|"
              r"토허|공시가|임대|데이터센터 부지|착공"),
    ("금융", r"금융|코스피|코스닥|증시|주가|증권|은행|대출|금리|환율|금융위|금감원|보험|연금|가상자산|"
            r"비트코인|코인|채권|국채|ETF|자사주|공매도|상장|IPO|신용카드|카드사|저축은행|연체"),
    ("국제", r"美|미국|중국|中|日|일본|러시아|우크라|이스라엘|이란|트럼프|EU|유럽|현지시간|뉴욕증시|"
            r"백악관|시진핑|푸틴|대만|북한|김정은|유엔|NATO|OPEC|佛|프랑스|英|영국|獨|독일|인도|베트남|S&P|무디스|피치"),
    ("IT·테크", r"AI|인공지능|엔비디아|오픈AI|챗GPT|구글|애플|메타|MS|마이크로소프트|클라우드|해킹|"
               r"개인정보|유출|통신사|5G|6G|게임|로봇|우주|위성|반도체 공정|HBM|플랫폼|카카오|네이버|"
               r"갤럭시|아이폰|빅테크|데이터센터"),
    ("기업", r"실적|영업이익|영업손실|매출|수주|삼성|SK|현대차|기아|LG|롯데|한화|HD현대|포스코|"
            r"조선|배터리|이차전지|철강|석유화학|유통|노조|파업|인수|합병|M&A|회장|그룹|CEO|"
            r"신용등급|강등|반도체"),
    ("사회", r"경찰|검찰|공소청|중수청|특검|법원|대법원|선고|구형|기소|구속|영장|사고|화재|사망|"
            r"교육|수능|학교|대입|의대|병원|의료|노동|산재|복지|인구|출생|저출생"),
    ("경제", r"수출|수입|물가|성장률|GDP|재정|예산|세제|세금|관세|통상|고용|취업|실업|에너지|전력|"
            r"유가|부총리|재경부|산업부|한은|기준금리|경기"),
]
SEC_KW = [(s, re.compile(p)) for s, p in SEC_KW]
SEC_URL = [(s, re.compile(p, re.I)) for s, p in SEC_URL]
KIND_SEC = {"스포츠": "스포츠", "연예": "연예", "IT": "IT·테크", "국제": "국제", "경제": "경제"}

POLITICS_RE = re.compile(r"여야|국민의힘|국힘|민주당|조국혁신당|개혁신당|원내대표|최고위|윤리심판원|징계|"
                         r"의원|국회의장|본회의|법사위|상임위|청문|인사보고서|후보자|장관 후보|탄핵|"
                         r"대통령실|청와대|비서관|국정원장|선관위|공천|총선|지방선거|전당대회|계파|친명|친청|"
                         r"李대통령|이 대통령|대통령 \"|與|野")
# 실물·금융 정책 및 입법 기사가 정치로 분류되어 탈락하지 않도록 보강
ECON_HINT = re.compile(r"금리|대출|환율|코스피|증시|주가|수출|관세|예산|세제|세금|재정|부동산|집값|"
                       r"아파트|AI|반도체|기업|산업|투자|자본시장|데이터센터|상법|규제|금융|은행|"
                       r"소상공인|자영업|가계부채|최저임금|추경|중대재해|물가|고용|전기요금|원전|공급망|연금|통상|공정위")
INCIDENT_RE = re.compile(r"화재|불길|추락|숨져|숨진|사망|부상|실종|살해|흉기|폭행|성폭행|"
                         r"구속|영장|검거|체포|사기|마약|압수수색|압색|수사|기소|재판|선고|구형|혐의")


def guess_section(it):
    if it.get("hot") in ("스포츠", "연예", "국제", "IT", "경제"):
        return KIND_SEC[it["hot"]]
    if it.get("k") in ("스포츠", "연예"):
        return it["k"]
    t = it["t"]
    pu = urllib.parse.urlparse(it["u"])
    path = pu.netloc + pu.path
    for s, rx in SEC_URL[:2]:
        if rx.search(path):
            return s
    if (re.search(r"/politic", path) or POLITICS_RE.search(t)) and not ECON_HINT.search(t):
        return "정치"
    # 트렌드 전문지 RSS 기사만 kind로 트렌드 처리(네이버 '트렌드' 질의 결과는 제목으로 판정)
    if trend_outlet_ok(it):
        return "트렌드"
    if INCIDENT_RE.search(t) and not SEC_KW[3][1].search(t):
        return "사회"
    for s, rx in SEC_URL[2:]:
        if rx.search(path):
            return s
    for s, rx in SEC_KW:
        if rx.search(t):
            return s
    if TREND_RE.search(t):
        return "트렌드"
    if REG_RE.search(t):   # 질의 분류(k=지역)가 아니라 제목의 지명으로만 판정
        return "대구경북"
    return "사회"


def tier(o):
    return 1.0 if o in MAJOR else 0.7 if o in SPECIAL else 0.35


def score_issues(items, groups, now):
    issues = []
    for gid, g in enumerate(groups):
        mem = [items[i] for i in g["idx"]]
        outlets = {}
        for m in mem:
            outlets[m["o"]] = max(outlets.get(m["o"], 0), tier(m["o"]))
        w = sum(sorted(outlets.values(), reverse=True)[:15])
        ats = sorted(m["at"] for m in mem)
        last = dt.datetime.strptime(ats[-1], "%Y-%m-%d %H:%M").replace(tzinfo=KST)
        age_h = max(0.0, (now - last).total_seconds() / 3600)
        recent = len({m["o"] for m in mem
                      if (now - dt.datetime.strptime(m["at"], "%Y-%m-%d %H:%M").replace(tzinfo=KST))
                      .total_seconds() <= 6 * 3600})
        hot_ranks = [m["hr"] for m in mem if m.get("hot")]
        hot = (12 - min(min(hot_ranks), 10)) * 0.6 if hot_ranks else 0
        hot += 1.5 * min(len({m["hot"] for m in mem if m.get("hot")}), 3)
        excl = 3 if any(EXCL_RE.search(m["t"]) for m in mem) else 0

        sec_votes = defaultdict(float)
        for m in mem:
            sec_votes[m["sec"]] += tier(m["o"])
        sec = max(sec_votes, key=sec_votes.get)

        titles = " ".join(m["t"] for m in mem[:5])
        rep = max(mem, key=lambda m: (tier(m["o"]), m["via"] != "gnews", not m.get("cut"),
                                      bool(EXCL_RE.search(m["t"])), m["at"]))

        def hits(rx):
            """대표 제목이 걸리거나, 서로 다른 매체 2곳 이상 + 사안 기사 절반 이상의 제목이 걸려야 인정."""
            if rx.search(rep["t"]):
                return True
            hit = [m for m in mem if rx.search(m["t"])]
            return len({m["o"] for m in hit}) >= 2 and len(hit) >= 0.5 * len(mem)

        rep_path = urllib.parse.urlparse(rep["u"]).path
        calert = 0
        if (sec not in ("스포츠", "연예") and hits(CREDIT_ALERT_RE)
                and not OPINION_RE.search(rep["t"]) and not OPINION_URL_RE.search(rep_path)
                and not SEC_URL[0][1].search(rep_path) and not SEC_URL[1][1].search(rep_path)
                and not CALERT_EXCL_RE.search(rep["t"])
                and (len(outlets) >= 2 or tier(rep["o"]) >= 0.7 or STRONG_ALERT_RE.search(rep["t"]))):
            calert = 1
        reg = 1 if hits(REG_RE) else 0
        trend = 0
        if sec not in ("정치", "국제") and not calert and not INCIDENT_RE.search(rep["t"]):
            if hits(TREND_RE) or trend_outlet_ok(rep):
                trend = 1
        cult = 0
        if (sec not in ("정치", "스포츠") and not calert and not INCIDENT_RE.search(rep["t"])
                and hits(CULTURE_RE) and not CULTURE_EXCL_RE.search(rep["t"])
                and not OPINION_RE.search(rep["t"]) and not OPINION_URL_RE.search(rep_path)):
            cult = 1
        food = 0
        if (sec not in ("정치", "국제", "스포츠") and not calert and not INCIDENT_RE.search(rep["t"])
                and hits(FOOD_RE) and not FOOD_EXCL_RE.search(rep["t"])
                and not OPINION_RE.search(rep["t"])):
            food = 1

        credit = 3.5 if calert else (2.0 if CREDIT_RE.search(titles) else 0.0)
        gossip = 3.0 if (GOSSIP_RE.search(titles) and not calert and not trend) else 0.0

        s = 2.0 * w + 1.2 * recent + hot + excl + credit - gossip - 0.12 * max(0.0, age_h - 6)
        if len(mem) == 1 and not hot_ranks and not excl and not calert and not trend:
            s -= 1.5

        issues.append({
            "c": gid, "s": round(s, 2), "n": len(outlets), "recent": recent,
            "first": ats[0], "last": ats[-1], "sec": sec,
            "t": rep["t"], "u": rep["u"], "o": rep["o"], "at": rep["at"],
            "g": 1 if rep["via"] == "gnews" else 0,
            **({"hot": min(hot_ranks)} if hot_ranks else {}),
            **({"excl": 1} if excl else {}),
            **({"calert": 1} if calert else {}),
            **({"reg": 1} if reg else {}),
            **({"trend": 1} if trend else {}),
            **({"cult": 1} if cult else {}),
            **({"food": 1} if food else {}),
            **({"og": og_of(rep)} if og_of(rep) else {}),
            "outlets": sorted(outlets, key=lambda o: -outlets[o])[:12],
            "more": [{"t": m["t"], "u": m["u"], "o": m["o"], "at": m["at"],
                      **({"og": og_of(m)} if og_of(m) else {})}
                     for m in sorted(mem, key=lambda m: (tier(m["o"]), m["via"] != "gnews", m["at"]),
                                     reverse=True)
                     if m is not rep][:4],
        })
    issues.sort(key=lambda x: (x["s"], x["last"]), reverse=True)
    return issues


def resolve_with_naver(issues, kept, limit):
    """상위 이슈 대표 기사가 구글 우회 주소면 네이버 검색으로 원문 주소를 찾아 issues·kept에 반영."""
    tried = 0
    replaced = {}
    for iss in issues:
        if tried >= limit:
            break
        if not iss.get("g"):
            continue
        tried += 1
        with LOCK:
            NAVER_STAT["resolve_calls"] += 1
        try:
            rows = naver_search(BRACKET_RE.sub("", iss["t"])[:40], 20)
        except Exception:  # noqa: BLE001
            continue
        want = title_key(iss["t"])[:12]
        for r in rows:
            if title_key(r["t"])[:12] == want and (r["o"] == iss["o"] or not iss["o"]):
                old_u = iss["u"]
                iss["u"], iss["g"] = r["u"], 0
                if r.get("d"):
                    iss["og"] = {"title": r["t"], "desc": r["d"], "pt": r.get("at", "")}
                replaced[old_u] = r["u"]
                with LOCK:
                    NAVER_STAT["resolve_ok"] += 1
                break
        time.sleep(0.1)
    if replaced:
        for it in kept:
            if it["u"] in replaced:
                it["u"], it["via"] = replaced[it["u"]], "naver"
        for iss in issues:
            for m in iss.get("more", []):
                if m["u"] in replaced:
                    m["u"] = replaced[m["u"]]


# ── 구글뉴스 우회 주소 → 원문 주소 풀기 ─────────────────────────────
GDEC = {"tried": 0, "ok": 0, "fail_page": 0, "fail_batch": 0, "fail_domain": 0,
        "offline": 0, "stopped_early": False, "seconds": 0}
GN_ID_RE = re.compile(r"news\.google\.com/(?:rss/)?(?:articles|read)/([A-Za-z0-9_\-]+)")
SG_RE = re.compile(r'data-n-a-sg="([A-Za-z0-9_\-=+/]+)"')
TS_RE = re.compile(r'data-n-a-ts="(\d{8,15})"')
URL_IN_BYTES_RE = re.compile(rb"https?://[\x21-\x7e]+")


def gn_id(u):
    m = GN_ID_RE.search(u or "")
    return m.group(1) if m else ""


def gn_offline(art_id):
    try:
        raw = base64.urlsafe_b64decode(art_id + "=" * (-len(art_id) % 4))
    except Exception:  # noqa: BLE001
        return ""
    if b"AU_yqL" in raw:
        return ""
    m = URL_IN_BYTES_RE.search(raw)
    return m.group(0).decode("ascii", "ignore") if m else ""


def gn_params(art_id):
    for url in (f"https://news.google.com/articles/{art_id}?hl=ko&gl=KR&ceid=KR:ko",
                f"https://news.google.com/rss/articles/{art_id}?hl=ko&gl=KR&ceid=KR:ko"):
        try:
            page = http_get(url, {"User-Agent": BROWSER_UA}).decode("utf-8", "ignore")
        except Exception:  # noqa: BLE001
            continue
        sg, ts = SG_RE.search(page), TS_RE.search(page)
        if sg and ts:
            return sg.group(1), ts.group(1)
    return None


def gn_batch(reqs):
    """reqs: [(art_id, sg, ts)] → 같은 순서의 원문 주소 목록(실패는 '').
    요청 ID(1..N)를 붙여 보내고 응답 row[6]과 1:1 매칭해 배치 누락 시 URL 밀림을 방지한다."""
    inner = []
    id_map = {}
    for idx, (a, s, t) in enumerate(reqs):
        rid = str(idx + 1)
        id_map[rid] = idx
        payload = json.dumps([
            "garturlreq",
            [["X", "X", ["X", "X"], None, None, 1, 1, "US:en", None, 1, None, None, None,
              None, None, 0, 1], "X", "X", 1, [1, 1, 1], 1, 1, None, 0, 0, None, 0],
            a, int(t), s,
        ], separators=(",", ":"))
        inner.append(["Fbv4je", payload, None, rid])
    body = ("f.req=" + urllib.parse.quote(json.dumps([inner], separators=(",", ":")))).encode()
    req = urllib.request.Request(
        "https://news.google.com/_/DotsSplashUi/data/batchexecute",
        data=body,
        headers={"User-Agent": BROWSER_UA,
                 "Content-Type": "application/x-www-form-urlencoded;charset=UTF-8"},
    )
    with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
        raw = r.read(MAX_BYTES + 1)
    if len(raw) > MAX_BYTES:
        raise ValueError("response too large")
    text = raw.decode("utf-8", "ignore")
    out = [""] * len(reqs)
    try:
        rows = json.loads(text.split("\n\n", 1)[1])
    except Exception:  # noqa: BLE001
        return out
    for row in rows:
        if not (isinstance(row, list) and len(row) > 2 and row[0] == "wrb.fr" and isinstance(row[2], str)):
            continue
        rid = str(row[6]) if len(row) > 6 and row[6] is not None else ""
        if rid in id_map:
            pos = id_map[rid]
        elif len(reqs) == 1 and rid in ("", "generic"):
            pos = 0
        else:
            continue
        try:
            val = json.loads(row[2])
            if isinstance(val, list) and len(val) > 1 and isinstance(val[1], str):
                out[pos] = val[1]
        except Exception:  # noqa: BLE001
            continue
    return out


def domain_ok(u, outlet):
    u = safe_url(u)
    if not u:
        return ""
    host = urllib.parse.urlparse(u).netloc.lower().split(":")[0]
    if not host or host.endswith(("google.com", "googleusercontent.com", "goo.gl", "bit.ly")):
        return ""
    doms = OUTLET_DOMAINS.get(outlet)
    if doms and not any(host == d or host.endswith("." + d) for d in doms):
        return ""
    return strip_tracking(u)


def gdecode(targets):
    t0 = time.time()
    pending = []

    def flush():
        if not pending:
            return
        try:
            urls = gn_batch([(a, s, t) for _, a, s, t in pending])
        except Exception:  # noqa: BLE001
            GDEC["fail_batch"] += len(pending)
            pending.clear()
            return
        for (it, _, _, _), u in zip(pending, urls):
            if not u:
                GDEC["fail_batch"] += 1
                continue
            good = domain_ok(u, it["o"])
            if not good:
                GDEC["fail_domain"] += 1
                continue
            it["gu"], it["u"], it["via"] = it["u"], good, "gdec"
            GDEC["ok"] += 1
        pending.clear()

    for it in targets:
        if GDEC["tried"] >= GDECODE_MAX or time.time() - t0 > GDECODE_SEC:
            break
        if GDEC["tried"] >= 20 and GDEC["ok"] == 0 and not pending:
            GDEC["stopped_early"] = True
            break
        aid = gn_id(it["u"])
        if not aid:
            continue
        GDEC["tried"] += 1
        off = gn_offline(aid)
        if off:
            good = domain_ok(off, it["o"])
            if good:
                it["gu"], it["u"], it["via"] = it["u"], good, "gdec"
                GDEC["ok"] += 1
                GDEC["offline"] += 1
                continue
        p = gn_params(aid)
        if not p:
            GDEC["fail_page"] += 1
            continue
        pending.append((it, aid, p[0], p[1]))
        if len(pending) >= GDECODE_BATCH:
            flush()
        time.sleep(0.25)
    flush()
    GDEC["seconds"] = round(time.time() - t0)


def gdecode_targets(kept, issues):
    by_u = {}
    for it in kept:
        if it["via"] == "gnews":
            by_u.setdefault(it["u"], it)
    order, seen = [], set()

    def add(u):
        it = by_u.get(u)
        if it is not None and id(it) not in seen:
            seen.add(id(it))
            order.append(it)

    # 여신 경보 → 상위 사안 → 주요·전문 매체 최신 순으로 우선 복원
    for iss in issues:
        if iss.get("calert") and iss["sec"] not in ("스포츠", "연예"):
            add(iss["u"])
    top = [i for i in issues if i["sec"] != "정치"][:120]
    for iss in top:
        add(iss["u"])
    for iss in top:
        for m in iss.get("more", []):
            add(m["u"])
    for it in kept:
        if it["via"] == "gnews" and (it["o"] in MAJOR or it["o"] in SPECIAL):
            add(it["u"])
    return order


def refresh_issue_urls(issues, kept):
    newu = {}
    for it in kept:
        if it.get("via") == "gdec" and it.get("gu"):
            newu[it["gu"]] = it["u"]
    for iss in issues:
        if iss.get("g") and iss["u"] in newu:
            iss["u"], iss["g"] = newu[iss["u"]], 0
        for m in iss.get("more", []):
            if m["u"] in newu:
                m["u"] = newu[m["u"]]


def build_health(kept, errors):
    via = defaultdict(int)
    for it in kept:
        via[it["via"]] += 1
    total = max(1, len(kept))
    ok_rss = sorted(o for o, s in RSS_STATUS.items() if s != "fail")
    bad_rss = sorted(o for o, s in RSS_STATUS.items() if s == "fail")
    tried = GDEC["tried"]
    rate = GDEC["ok"] / tried if tried else None
    if tried < 10:
        gstat = "idle"
    elif rate < 0.2:
        gstat = "broken"
    elif rate < 0.6:
        gstat = "degraded"
    else:
        gstat = "ok"
    alerts = []
    if gstat == "broken":
        alerts.append(f"구글뉴스 주소 풀기 실패({GDEC['ok']}/{tried}) — 구글 방식 변경 의심, "
                      f"원래 설계대로 동작하지 않음. 우회 주소는 검색으로 대체됨")
    elif gstat == "degraded":
        alerts.append(f"구글뉴스 주소 풀기 성공률 낮음({GDEC['ok']}/{tried}) — 구글 방식 변경 조짐")
    if NAVER_ID and NAVER_SECRET and NAVER_STAT["calls"] and NAVER_STAT["fail"] >= NAVER_STAT["calls"] * 0.5:
        alerts.append(f"네이버 API 실패 {NAVER_STAT['fail']}/{NAVER_STAT['calls']} — 키·한도 확인 필요")
    if not (NAVER_ID and NAVER_SECRET):
        alerts.append("네이버 API 키 없음 — Secrets 확인 필요")
    if len(bad_rss) > len(RSS) // 2:
        alerts.append(f"언론사 RSS 절반 이상 실패({len(bad_rss)}/{len(RSS)})")
    if len(kept) < 800:
        alerts.append(f"수집 기사 수 적음({len(kept)}건)")
    return {
        "via": dict(via),
        "gnews_share": round(100 * via.get("gnews", 0) / total, 1),
        "rss_ok": len(ok_rss), "rss_fail": bad_rss,
        "rss_pick": {o: s for o, s in RSS_STATUS.items() if s != "fail" and s != 1},
        "naver": dict(NAVER_STAT),
        "gdec": {**GDEC, "status": gstat,
                 "rate": round(rate, 3) if rate is not None else None},
        "alerts": alerts,
    }


def check(path):
    try:
        with open(path, encoding="utf-8") as f:
            h = json.load(f).get("health", {})
    except Exception as e:  # noqa: BLE001
        print(f"::error::news.json 을 읽지 못함: {type(e).__name__}")
        return 1
    g = h.get("gdec", {})
    print(f"구글 비중 {h.get('gnews_share')}% · 구글 풀기 {g.get('ok')}/{g.get('tried')} "
          f"({g.get('status')}) · RSS 성공 {h.get('rss_ok')} 실패 {len(h.get('rss_fail', []))} "
          f"· 네이버 {h.get('naver')}")
    if h.get("rss_fail"):
        print("RSS 실패: " + ", ".join(h["rss_fail"]))
    for a in h.get("alerts", []):
        print(f"::error::{a}")
    return 1 if h.get("alerts") else 0


def process(items, now, start):
    kept = []
    for it in items:
        if not it["at"] or is_junk(it):
            continue
        t = dt.datetime.strptime(it["at"], "%Y-%m-%d %H:%M").replace(tzinfo=KST)
        if start <= t <= now + dt.timedelta(minutes=10):
            kept.append(it)
    kept = dedup(kept)
    kept.sort(key=lambda x: x["at"], reverse=True)
    for it in kept:
        it["sec"] = guess_section(it)
    kept, groups = cluster(kept)
    issues = score_issues(kept, groups, now)
    return kept, issues


def build_output(kept, issues, now, start, errors, health=None):
    by_outlet = {}
    for it in kept:
        by_outlet[it["o"]] = by_outlet.get(it["o"], 0) + 1
    score_of = {iss["c"]: iss["s"] for iss in issues}
    for it in kept:
        it["s"] = score_of.get(it["c"], 0)

    top = [iss for iss in issues if iss["sec"] != "정치"][:80]
    credit_alerts = [iss for iss in issues if iss.get("calert") and iss["sec"] not in ("스포츠", "연예")][:30]

    sections = {}
    for sec in ("경제", "금융", "기업", "부동산", "사회", "국제", "IT·테크", "스포츠", "연예"):
        sections[sec] = [iss["c"] for iss in issues if iss["sec"] == sec][:15]
    # 대구경북: 제목에 지명이 있는 사안만(지역 정책·행정통합 같은 지역 정치도 포함)
    sections["대구경북"] = [iss["c"] for iss in issues if iss.get("reg")][:15]
    sections["트렌드"] = [iss["c"] for iss in issues
                        if iss.get("trend")][:15]
    sections["문화"] = [iss["c"] for iss in issues if iss.get("cult")][:15]
    sections["먹거리"] = [iss["c"] for iss in issues if iss.get("food")][:15]

    latest = [{"t": it["t"], "u": it["u"], "o": it["o"], "at": it["at"], "sec": it["sec"],
               "c": it["c"], "n": it["n"]}
              for it in kept if it["o"] in MAJOR and it["sec"] != "정치"][:150]

    top_c = {iss["c"] for iss in top}
    keep_c = {c for v in sections.values() for c in v} | top_c
    for it in kept:
        it.pop("gu", None)
        og = og_of(it) if it["o"] in OG_ITEM_OUTLETS else None
        it.pop("d", None)
        if og:
            it["og"] = og

    return {
        "v": 6,
        "health": health or {},
        "generated": now.strftime("%Y-%m-%d %H:%M"),
        "window": f"{start:%m/%d %H:%M} ~ {now:%m/%d %H:%M}",
        "count": len(kept),
        "naver": bool(NAVER_ID and NAVER_SECRET),
        "outlets": dict(sorted(by_outlet.items(), key=lambda x: -x[1])),
        "credit_alerts": credit_alerts,    # 여신 조기경보 상위 30건
        "issues": top,                     # 점수순 상위 80개 사안(정치 제외)
        "sections": sections,              # 지면별 상위 15개 사안 번호(대구경북·트렌드 포함)
        "section_issues": [iss for iss in issues if iss["c"] in keep_c and iss["c"] not in top_c],
        "latest": latest,                  # 주요 매체 최신 기사 150건(정치 제외)
        "errors": errors[:60],
        "items": kept[:3000],              # 최신순 전체 후보
    }


def dump_json(obj, fp):
    """최상위 키와 배열 요소 단위로만 줄바꿈해 Git 델타 압축 효율을 높이고 용량 증가는 최소화한다."""
    fp.write("{\n")
    keys = list(obj.keys())
    for idx, k in enumerate(keys):
        v = obj[k]
        comma = "," if idx < len(keys) - 1 else ""
        ks = json.dumps(k, ensure_ascii=False)
        if isinstance(v, list) and v:
            fp.write(f"{ks}:[\n")
            for j, el in enumerate(v):
                ec = "," if j < len(v) - 1 else ""
                fp.write(json.dumps(el, ensure_ascii=False, separators=(",", ":")) + ec + "\n")
            fp.write(f"]{comma}\n")
        else:
            fp.write(f"{ks}:" + json.dumps(v, ensure_ascii=False, separators=(",", ":")) + f"{comma}\n")
    fp.write("}\n")


def main():
    now = dt.datetime.now(KST)
    start = (now - dt.timedelta(days=1)).replace(hour=8, minute=0, second=0, microsecond=0)
    if now.hour >= 20:
        start = now.replace(hour=8, minute=0, second=0, microsecond=0)

    def run(jobs):
        got_all, errs = [], []
        with ThreadPoolExecutor(max_workers=6) as ex:
            futs = []
            for fn, e in jobs:
                futs.append(ex.submit(fn, e))
                time.sleep(0.25)
            for f in futs:
                got, err = f.result()
                got_all += got
                if err:
                    errs.append(err)
        return got_all, errs

    # 1단계: 원문 주소 출처(언론사 RSS·네이버 개별 질의) + 구글 주요뉴스
    jobs = [(fetch_hot, e) for e in HOT] + [(fetch_rss, e) for e in RSS]
    if NAVER_ID and NAVER_SECRET:
        jobs += [(fetch_query_naver, e) for e in NAVER_QUERIES]
    items, errors = run(jobs)

    # 2단계: RSS 실패 매체만 구글 site: 보충 + 구글 키워드 검색
    rss_ok = {o for o, s in RSS_STATUS.items() if s != "fail"}
    jobs = [(fetch_site, e) for e in SITES if e[0] not in rss_ok] \
        + [(fetch_query_g, e) for e in G_QUERIES]
    more, errs2 = run(jobs)
    items += more
    errors += errs2

    kept, issues = process(items, now, start)

    # 3단계: 구글 우회 주소 원문 풀기 → 미해결 상위 사안 네이버 복원
    try:
        gdecode(gdecode_targets(kept, issues))
    except Exception as e:  # noqa: BLE001
        errors.append(f"구글 풀기: {type(e).__name__}")
    refresh_issue_urls(issues, kept)
    if NAVER_ID and NAVER_SECRET:
        targets = [i for i in issues if i.get("calert") and i["sec"] not in ("스포츠", "연예")]
        seen_c = {i["c"] for i in targets}
        targets += [i for i in issues if i["sec"] != "정치" and i["c"] not in seen_c]
        resolve_with_naver(targets, kept, RESOLVE_MAX)

    health = build_health(kept, errors)
    out = build_output(kept, issues, now, start, errors, health)
    os.makedirs(os.path.dirname(OUT) or ".", exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as f:
        dump_json(out, f)
    g = health["gdec"]
    print(f"{out['generated']} 기사 {out['count']}건 · 사안 {len(issues)}개 · "
          f"여신경보 {len(out['credit_alerts'])}건 · 매체 {len(out['outlets'])}곳 · "
          f"오류 {len(errors)}건 · 구글 비중 {health['gnews_share']}% · "
          f"구글 풀기 {g['ok']}/{g['tried']}({g['status']}) · RSS {health['rss_ok']}/{len(RSS)}")
    return 0


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--check":
        sys.exit(check(sys.argv[2] if len(sys.argv) > 2 else OUT))
    sys.exit(main())
