# -*- coding: utf-8 -*-
"""
통합 상품 검색 — 자사몰(오즈키즈/비바라비다/루티니스트) + 무신사 + 카카오톡선물하기
실행: py -3.12 app.py  (또는 run.bat)  →  http://127.0.0.1:8090
"""
import asyncio
import re
import time
import webbrowser
from threading import Timer
from urllib.parse import quote

import httpx
from bs4 import BeautifulSoup
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, Response
from fastapi.staticfiles import StaticFiles

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")
BASE_HEADERS = {"User-Agent": UA, "Accept-Language": "ko-KR,ko;q=0.9"}

PORT = 8090
CACHE_TTL = 300          # 검색 결과 캐시 (초)
REQ_TIMEOUT = 12.0       # 소스별 요청 타임아웃

# ──────────────────────────────────────────────────────────────
# 소스 정의
# ──────────────────────────────────────────────────────────────
SOURCES = {
    "ozkiz": {
        "label": "오즈키즈",
        "type": "cafe24",
        "base": "https://ozkiz.com",
        "color": "#ef6aa0",
        "search_page": "https://ozkiz.com/product/search.html?keyword={q}",
    },
    "vlvd": {
        "label": "비바라비다",
        "type": "cafe24",
        "base": "https://vlvd.kr",
        "color": "#111827",
        "search_page": "https://vlvd.kr/product/search.html?keyword={q}",
    },
    "routinist": {
        "label": "루티니스트",
        "type": "cafe24",
        "base": "https://routinist.cafe24.com",
        "color": "#0ea5e9",
        "search_page": "https://routinist.cafe24.com/product/search.html?keyword={q}",
    },
    "musinsa": {
        "label": "무신사",
        "type": "musinsa",
        "base": "https://www.musinsa.com",
        "color": "#000000",
        "search_page": "https://www.musinsa.com/search/goods?keyword={q}",
    },
    "kakao": {
        "label": "카카오톡 선물하기",
        "type": "kakao",
        "base": "https://gift.kakao.com",
        "color": "#fee500",
        "search_page": "https://gift.kakao.com/search/result?query={q}",
    },
}

app = FastAPI(title="통합 상품 검색")

# 소스별 HTTP 클라이언트(쿠키 유지) + Cafe24 워밍업 상태
_clients: dict[str, httpx.AsyncClient] = {}
_warmed: set[str] = set()
_warm_locks: dict[str, asyncio.Lock] = {}
_cache: dict[tuple, tuple[float, dict]] = {}


def get_client(key: str) -> httpx.AsyncClient:
    if key not in _clients:
        _clients[key] = httpx.AsyncClient(
            headers=BASE_HEADERS, timeout=REQ_TIMEOUT, follow_redirects=True)
    return _clients[key]


async def warm_cafe24(key: str, base: str):
    """Cafe24 몰은 첫 방문 쿠키가 없으면 검색 결과를 비워서 주는 경우가 있어 메인을 먼저 방문."""
    if key in _warmed:
        return
    lock = _warm_locks.setdefault(key, asyncio.Lock())
    async with lock:
        if key in _warmed:
            return
        try:
            await get_client(key).get(base + "/", timeout=8.0)
        except Exception:
            pass  # 워밍업 실패는 치명적이지 않음
        _warmed.add(key)


# ──────────────────────────────────────────────────────────────
# Cafe24 파서
# ──────────────────────────────────────────────────────────────
_RE_DETAIL = re.compile(r"/product/detail\.html\?product_no=(\d+)")
_RE_SEO = re.compile(r"^/product/[^/]+/(\d+)/")
_RE_PRICE = re.compile(r"([\d,]{3,})\s*원(?!\s*적립)")
_RE_TOTAL = re.compile(r"상품\s*검색\s*결과[^0-9]{0,80}?([\d,]+)")
_RE_NAME_LABEL = re.compile(r"^\s*상품명\s*:?\s*")
_SKIP_NAME = re.compile(r"^(관심상품|장바구니|OPTION|WISH|ADD|옵션|미리보기)")


def _pid_of(href: str):
    m = _RE_DETAIL.search(href)
    if m:
        return m.group(1)
    m = _RE_SEO.match(href)
    return m.group(1) if m else None


def _item_block(anchor):
    """앵커에서 조상으로 올라가며 '이 상품 하나만 담긴 + 가격 텍스트가 있는' 블록을 찾는다."""
    node = anchor
    for _ in range(8):
        node = node.parent
        if node is None or node.name in ("body", "html"):
            return None
        pids = {p for a in node.find_all("a", href=True)
                if (p := _pid_of(a["href"]))}
        if len(pids) > 1:
            return None  # 더 올라가면 다른 상품까지 포함
        if "원" in node.get_text():
            return node
    return None


def parse_cafe24(html: str, base: str) -> tuple[list[dict], int | None]:
    soup = BeautifulSoup(html, "html.parser")

    total = None
    m = _RE_TOTAL.search(soup.get_text(" ", strip=True)[:20000])
    if m:
        total = int(m.group(1).replace(",", ""))

    # 검색결과 컨테이너로 한정(최근본상품 등 오염 방지) — 상품 앵커가 가장 많은 후보 사용
    scope = soup
    candidates = soup.select(".xans-search-result, .xans-search-listitem, .df-prl, .prdList")
    best_cnt = 0
    for c in candidates:
        cnt = sum(1 for a in c.find_all("a", href=True) if _pid_of(a["href"]))
        if cnt > best_cnt:
            best_cnt, scope = cnt, c

    products: dict[str, dict] = {}
    order: list[str] = []
    for a in scope.find_all("a", href=True):
        pid = _pid_of(a["href"])
        if not pid:
            continue
        if pid not in products:
            href = a["href"]
            products[pid] = {
                "id": pid,
                "url": base + href if href.startswith("/") else href,
                "name": None, "img": None, "price": None, "orig_price": None,
                "discount_rate": None, "soldout": False, "brand": None, "extra": None,
            }
            order.append(pid)
        entry = products[pid]

        txt = _RE_NAME_LABEL.sub("", a.get_text(" ", strip=True)).strip()
        if txt and not _SKIP_NAME.match(txt) and (entry["name"] is None or len(txt) > len(entry["name"])):
            entry["name"] = txt

        if entry["img"] is None:
            img = a.find("img")
            if img is not None:
                src = img.get("src") or img.get("data-src") or ""
                if src and not re.search(r"(icon|btn_|loading|blank)", src):
                    entry["img"] = "https:" + src if src.startswith("//") else src

    # 가격/품절: 상품별 첫 앵커의 블록에서 추출
    seen_anchor: set[str] = set()
    for a in scope.find_all("a", href=True):
        pid = _pid_of(a["href"])
        if not pid or pid in seen_anchor:
            continue
        seen_anchor.add(pid)
        entry = products[pid]
        blk = _item_block(a)
        if blk is None:
            continue
        # ec-data 속성이 가장 정확 (custom=정가, price=판매가)
        tagged = blk.find(attrs={"ec-data-price": True})
        if tagged is not None:
            try:
                entry["price"] = int(str(tagged.get("ec-data-price", "")).replace(",", "") or 0) or None
                orig = int(str(tagged.get("ec-data-custom", "")).replace(",", "") or 0) or None
                entry["orig_price"] = orig if orig and orig != entry["price"] else None
            except ValueError:
                pass
        if entry["price"] is None:
            nums = [int(x.replace(",", "")) for x in _RE_PRICE.findall(blk.get_text(" ", strip=True))]
            nums = [n for n in nums if n >= 100]
            if nums:
                entry["price"] = nums[-1]
                if len(nums) > 1 and nums[0] != nums[-1]:
                    entry["orig_price"] = nums[0]
        blk_text = blk.get_text(" ", strip=True)
        alt_text = " ".join(i.get("alt", "") for i in blk.find_all("img"))
        if "품절" in blk_text or "품절" in alt_text or "SOLD OUT" in (blk_text + alt_text).upper():
            entry["soldout"] = True
        if entry["orig_price"] and entry["price"]:
            entry["discount_rate"] = round((1 - entry["price"] / entry["orig_price"]) * 100)

    items = [products[p] for p in order if products[p]["name"]]
    return items, total


async def search_cafe24(key: str, q: str) -> dict:
    src = SOURCES[key]
    await warm_cafe24(key, src["base"])
    client = get_client(key)
    url = f"{src['base']}/product/search.html?keyword={quote(q)}"
    r = await client.get(url)
    r.raise_for_status()
    items, total = parse_cafe24(r.text, src["base"])
    if not items and "검색결과가 없습니다" not in r.text:
        # 쿠키가 아직 안 먹었을 가능성 → 한 번 재시도
        _warmed.discard(key)
        await warm_cafe24(key, src["base"])
        r = await client.get(url)
        items, total = parse_cafe24(r.text, src["base"])
    return {"items": items, "total": total if total is not None else len(items)}


# ──────────────────────────────────────────────────────────────
# 무신사
# ──────────────────────────────────────────────────────────────
async def search_musinsa(q: str, size: int = 30) -> dict:
    client = get_client("musinsa")
    r = await client.get(
        "https://api.musinsa.com/api2/dp/v1/plp/goods",
        params={"keyword": q, "caller": "SEARCH", "page": 1, "size": size},
    )
    r.raise_for_status()
    data = (r.json().get("data") or {})
    items = []
    for g in data.get("list") or []:
        price = g.get("price")
        normal = g.get("normalPrice")
        extra = None
        if g.get("reviewCount"):
            extra = f"리뷰 {g['reviewCount']:,} · ★{g.get('reviewScore', 0)}"
        items.append({
            "id": str(g.get("goodsNo")),
            "name": g.get("goodsName"),
            "brand": g.get("brandName"),
            "url": g.get("goodsLinkUrl") or f"https://www.musinsa.com/products/{g.get('goodsNo')}",
            "img": g.get("thumbnail"),
            "price": price,
            "orig_price": normal if normal and normal != price else None,
            "discount_rate": g.get("saleRate") or None,
            "soldout": bool(g.get("isSoldOut")),
            "extra": extra,
        })
    total = ((data.get("pagination") or {}).get("totalCount"))
    return {"items": items, "total": total if total is not None else len(items)}


# ──────────────────────────────────────────────────────────────
# 카카오톡 선물하기
# ──────────────────────────────────────────────────────────────
async def search_kakao(q: str, page: int = 0) -> dict:
    client = get_client("kakao")
    r = await client.get(
        "https://gift.kakao.com/a/gift-explorer/v1/search/products",
        params={"query": q, "page": page},
        headers={"Referer": f"https://gift.kakao.com/search/result?query={quote(q)}"},
    )
    r.raise_for_status()
    products = (r.json().get("products") or {})
    items = []
    for c in products.get("contents") or []:
        price = (c.get("price") or {})
        selling = price.get("sellingPrice")
        basic = price.get("basicPrice")
        review = c.get("review") or {}
        wish = c.get("wish") or {}
        extras = []
        if review.get("reviewCount"):
            extras.append(f"리뷰 {review['reviewCount']:,}")
        if wish.get("wishCount"):
            extras.append(f"위시 {wish['wishCount']:,}")
        items.append({
            "id": str(c.get("id")),
            "name": c.get("name"),
            "brand": (c.get("brand") or {}).get("name"),
            "url": f"https://gift.kakao.com/product/{c.get('id')}",
            "img": (c.get("image") or {}).get("imageUrl"),
            "price": selling,
            "orig_price": basic if basic and basic != selling else None,
            "discount_rate": price.get("discountRate") or None,
            "soldout": False,
            "extra": " · ".join(extras) if extras else None,
        })
    total = products.get("totalCount")
    return {"items": items, "total": total if total is not None else len(items)}


# ──────────────────────────────────────────────────────────────
# API
# ──────────────────────────────────────────────────────────────
async def run_source(key: str, q: str) -> dict:
    src = SOURCES[key]
    started = time.monotonic()
    out = {
        "source": key,
        "label": src["label"],
        "color": src["color"],
        "search_page": src["search_page"].format(q=quote(q)),
        "ok": True, "error": None, "total": 0, "items": [],
    }
    cache_key = (key, q)
    hit = _cache.get(cache_key)
    if hit and time.monotonic() - hit[0] < CACHE_TTL:
        cached = dict(hit[1])
        cached["elapsed_ms"] = 0
        cached["cached"] = True
        return cached
    try:
        if src["type"] == "cafe24":
            res = await search_cafe24(key, q)
        elif src["type"] == "musinsa":
            res = await search_musinsa(q)
        else:
            res = await search_kakao(q)
        out["items"] = res["items"]
        out["total"] = res["total"]
    except Exception as e:
        out["ok"] = False
        out["error"] = f"{type(e).__name__}: {e}"[:200]
    out["elapsed_ms"] = int((time.monotonic() - started) * 1000)
    if out["ok"]:
        _cache[cache_key] = (time.monotonic(), dict(out))
    return out


# 상품 썸네일 프록시 — CDN hotlink 차단/브라우저 제약과 무관하게 이미지를 띄우기 위함
_IMG_HOSTS = re.compile(
    r"(\.|^)(cafe24img\.com|poxo\.com|cafe24\.com|echosting\.cafe24\.com|"
    r"msscdn\.net|musinsa\.com|kakaocdn\.net|kakao\.com|daumcdn\.net)$")


@app.get("/img")
async def img_proxy(u: str):
    try:
        host = httpx.URL(u).host or ""
    except Exception:
        raise HTTPException(400, "잘못된 URL")
    if not _IMG_HOSTS.search(host):
        raise HTTPException(403, "허용되지 않은 이미지 호스트")
    client = get_client("_img")
    try:
        r = await client.get(u)
        r.raise_for_status()
    except Exception:
        raise HTTPException(502, "이미지 로드 실패")
    ct = r.headers.get("content-type", "image/jpeg")
    if not ct.startswith("image/"):
        raise HTTPException(502, "이미지가 아닌 응답")
    return Response(content=r.content, media_type=ct,
                    headers={"Cache-Control": "public, max-age=86400"})


@app.get("/api/sources")
async def api_sources():
    return [
        {"key": k, "label": v["label"], "color": v["color"],
         "search_page": v["search_page"]}
        for k, v in SOURCES.items()
    ]


@app.get("/api/search")
async def api_search(q: str = Query(..., min_length=1), source: str | None = None):
    q = q.strip()
    if not q:
        raise HTTPException(400, "검색어가 비어 있습니다.")
    if source:
        if source not in SOURCES:
            raise HTTPException(404, f"알 수 없는 소스: {source}")
        return await run_source(source, q)
    results = await asyncio.gather(*(run_source(k, q) for k in SOURCES))
    return {"query": q, "results": list(results)}


@app.get("/")
async def index():
    return FileResponse("static/index.html")

app.mount("/static", StaticFiles(directory="static"), name="static")


if __name__ == "__main__":
    import uvicorn
    import os

    # 인터넷 서버(Render)가 정해주는 포트 번호를 쓰고, 없으면 기존 PORT를 씁니다.
    current_port = int(os.environ.get("PORT", PORT))

    # [중요] 인터넷 서버(클라우드) 환경이 아닐 때(내 컴퓨터일 때)만 자동으로 브라우저를 켭니다.
    if "PORT" not in os.environ:
        Timer(1.2, lambda: webbrowser.open(f"http://127.0.0.1:{current_port}")).start()

    # host를 "0.0.0.0"으로 바꿔야 전 세계(휴대폰 포함)에서 접속 요청을 받을 수 있습니다!
    uvicorn.run(app, host="0.0.0.0", port=current_port)
