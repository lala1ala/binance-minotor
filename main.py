import os
import sys
import json
import time
import random
import logging
import threading
import requests
from datetime import datetime, timedelta, timezone
from typing import List, Dict, Optional
from concurrent.futures import ThreadPoolExecutor, as_completed
import firebase_admin
from firebase_admin import credentials
from firebase_admin import firestore
import tradfi_filter
import radar_digest
from warmup_check import usable

# 配置日志
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


def _join(*parts) -> str:
    """用 " | " 连接非空段。

    2026-11-03 加入：位置补算失败时不再输出「杠杆位:?」，而是整段省略。
    没有这个函数，省略后会在行内留下 " | | " 或行首双空格。
    """
    return " | ".join(str(p) for p in parts if p)


# ==================== 低位区「重复标注」 ====================
def low_zone_mark(sym: str, ledger_state) -> str:
    """低位区那栏的重复标注，回答「这个币今天是第几次被扫到」。

    ledger_state = (today_counts, prev_symbols)，来自 ledger_writer.read_marks()：
      today_counts  {TOKEN: 今天账本里已记到的确认次数}
      prev_symbols  昨天出现在账本里的 TOKEN 集合

    口径：本次确认后 = 今日第 (已记次数 + 1) 次，与 write_low_zone 累加 X 列一致。
      ⭐新  今日首现，且昨天不在榜
      📌续  今日首现，但昨天也在榜（黏在榜上，不是新冒出来的）
      🔁×N  今日第 N 次（N≥2）
    传 None（读表失败）时返回空串，即不打标注。
    """
    if ledger_state is None:
        return ""
    counts, prev_syms = ledger_state
    tok = sym[:-4] if sym.endswith("USDT") else sym
    n = counts.get(tok, 0) + 1
    if n == 1:
        return " 📌续" if tok in prev_syms else " ⭐新"
    return f" 🔁×{n}"


# ==================== 配置 ====================
class Config:
    def __init__(self):
        # 从环境变量获取密钥
        self.bot_token = os.environ.get("TELEGRAM_BOT_TOKEN")
        self.chat_id = os.environ.get("TELEGRAM_CHAT_ID")
        self.firebase_creds_json = os.environ.get("FIREBASE_CREDENTIALS")
        
        # 验证配置
        if not all([self.bot_token, self.chat_id, self.firebase_creds_json]):
            raise ValueError("缺少必要的环境变量: TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID, FIREBASE_CREDENTIALS")

# ==================== Firebase 管理 ====================
class FirebaseManager:
    def __init__(self, creds_json):
        if not firebase_admin._apps:
            cred_dict = json.loads(creds_json)
            cred = credentials.Certificate(cred_dict)
            firebase_admin.initialize_app(cred)
        self.db = firestore.client()

# ==================== OI 监控核心逻辑 ====================
class OIMonitor:
    # ---- 网络策略参数 ----
    # 原实现最坏情况：5s 直连 + 10 个代理 × 5s = 55s / 请求，乘以约 600 次请求 ≈ 9 小时
    DIRECT_TIMEOUT = 8         # 直连超时（秒）
    PROXY_TIMEOUT = 6          # 单个代理超时（秒）
    MAX_PROXY_RETRIES = 8      # 单请求最多试几个代理（2026-10-12 由 3 改 8：
                               # 实测 monosans 池健康率约 25%，3 个全挂概率 42%；
                               # 8 个全挂降到 10%。找到 1 个活代理后整个扫描复用它）
    MAX_WORKERS = 8            # 并发取数线程数
    SCAN_BUDGET_SECONDS = 600  # 单次扫描总时间预算（10 分钟），到点就用已有数据出报告
    ENRICH_BUDGET_SECONDS = 240  # 位置补算的**独立**预算，不再与扫描共用（见 enrich_positions 调用处）
    # 主报告幂等窗口：距上次成功推送不足这么多分钟，本轮整轮跳过（不扫描、不推送、不写表）。
    # 原因：GitHub schedule 会丢班，外部定时器（Cloudflare Worker）会额外触发 dispatch 兜底，
    # 两边撞车时会把同一时段推两遍、账本「扫描确认次数」也会重复 +1。
    # 设 90 分钟的逻辑：正常间隔 120 分钟；若上一班延迟触发，两者间隔可能缩到 30~60 分钟，
    # 90 分钟足以挡住「同一班次的重复」，又不会误杀真正的下一班（120 分钟）。
    REPORT_MIN_GAP_MINUTES = 90
    TELEGRAM_MAX_LEN = 4000    # Telegram 单条消息上限，超出自动分片

    # ---- 低位闸门参数（来自「买得便宜」的核心口径）----
    # 一年低点分位 pos = (现价 − 365日最低) / (365日最高 − 365日最低)
    #   pos → 0 = 贴近一年最低（便宜）；pos → 1 = 贴近一年最高（贵）
    YEAR_LOW_POS_MAX = 0.25    # pos <= 0.25 视为「低位区」
    YEAR_DD_MIN = -60.0        # 距一年高点回撤 <= -60% 作为二次确认（更严格才同时要求）
    YEAR_LOOKBACK_DAYS = 365   # 回看天数
    YEAR_MIN_BARS = 60         # 少于 60 根日线就不下结论（次新币不参与判定）

    # ---- OI 存量分位闸门 ----
    # 这是 419 条历史信号回测里**唯一**能把信号从噪音中分出来的维度（见 get_oi_position 注释）。
    #   oi_pos = 当前 OI 在最近 N 天 OI 序列中的分位（0 = 窗口最低，1 = 窗口最高）
    #   oi_pos 越低 = 杠杆水位越低 = 这个币还没被堆杠杆
    OI_POS_DAYS = 30           # OI 分位窗口（天）。币安 openInterestHist 最多只提供 30 天
    OI_POS_MAX = 0.25          # oi_pos <= 0.25 视为「杠杆低位」
    OI_POS_MIN_BARS = 14       # 少于 14 根不下结论

    # 「价格平静」口径：用户明确要求「OI 和价格同向、但涨跌不超过 5% 也可纳入信号」。
    # 所以不是"价格不涨"才算好，而是 |涨跌| <= 5% 且 OI 在累积就值得看。
    FLAT_PRICE_PCT = 5.0
    OI_GROWTH_MIN = 1.0        # OI 累积门槛（%）。对「低位区」用的是 24h 变化（oi_chg_1d）

    def __init__(self, bot_token, chat_id):
        self.bot_token = bot_token
        self.chat_id = chat_id
        self.proxies = []
        self.proxy_index = 0
        # 直连健康状态：None=未知 / True=可用 / False=已连续失败
        self._direct_ok = None
        self._direct_fail_streak = 0
        # 记住最近一次成功的代理，后续请求优先复用，省掉反复试探
        self._good_proxy = None
        # 并发场景下保护上面几个共享状态
        self._lock = threading.Lock()

    def get_public_proxies(self):
        """从公共源获取最新代理列表"""
        with self._lock:
            if self.proxies:
                return
        try:
            logger.info("正在获取公共代理列表...")
            # 使用 reliable 的 GitHub 代理列表源
            url = "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/http.txt"
            resp = requests.get(url, timeout=5)
            if resp.status_code == 200:
                # 2026-10-12 修复：该列表按 IP 段排序（连续多行属同一集群）。
                # 原来只取前 50 个 = 押注列表头部的一两个小集群；实测连续两天
                # 头部 85.8.47.x 集群整体死亡 → 每班必挂。改为从全列表随机抽样，
                # 保证候选分散在不同网段。
                lines_all = [l.strip() for l in resp.text.splitlines() if l.strip() and ":" in l]
                n = min(60, len(lines_all))
                all_proxies = random.sample(lines_all, n) if n else []
                with self._lock:
                    self.proxies = [{"http": f"http://{p}", "https": f"http://{p}"} for p in all_proxies]
                logger.info(f"成功获取 {len(all_proxies)} 个代理")
        except Exception as e:
            logger.error(f"获取代理失败: {e}")

    @staticmethod
    def _try_request(url, timeout, proxy=None):
        """单次请求：成功返回解析后的 JSON，失败返回 None。

        把"什么算失败"集中在一处：非 200、币安限流/受限时返回的
        {"code":...,"msg":...} 错误体、以及任何网络异常。
        """
        try:
            resp = requests.get(url, proxies=proxy, timeout=timeout)
            if resp.status_code != 200:
                return None
            data = resp.json()
            if isinstance(data, dict) and 'code' in data:
                return None
            return data
        except Exception:
            return None

    def request_with_retry(self, url, timeout=None, allow_proxy=True):
        """带降级重试的请求封装。

        按成本从低到高依次尝试：
          1. 直连 —— 连续失败 3 次后，本次运行不再为每个请求白等一次超时
          2. 复用上一次成功的那个代理
          3. 最多再试 MAX_PROXY_RETRIES 个候选代理

        单请求最坏耗时：5 + 10×5 = 55s  →  8 + 3×6 = 26s。
        """
        timeout = timeout or self.DIRECT_TIMEOUT

        # --- 1. 直连 ---
        if self._direct_ok is not False:
            data = self._try_request(url, timeout=timeout)
            if data is not None:
                with self._lock:
                    self._direct_ok = True
                    self._direct_fail_streak = 0
                return data
            with self._lock:
                self._direct_fail_streak += 1
                if self._direct_fail_streak >= 3 and self._direct_ok is not False:
                    logger.warning("直连连续失败 3 次，本次运行改为代理优先")
                    self._direct_ok = False

        if not allow_proxy:
            return None

        # --- 2. 复用上次成功的代理 ---
        with self._lock:
            good = self._good_proxy
        if good is not None:
            data = self._try_request(url, timeout=timeout, proxy=good)
            if data is not None:
                return data
            with self._lock:
                self._good_proxy = None

        # --- 3. 候选代理 ---
        self.get_public_proxies()
        with self._lock:
            candidates = list(self.proxies[:self.MAX_PROXY_RETRIES])
        for i, proxy in enumerate(candidates, 1):
            logger.info(f"尝试代理 [{i}/{len(candidates)}]...")
            data = self._try_request(url, timeout=timeout, proxy=proxy)
            if data is not None:
                with self._lock:
                    self._good_proxy = proxy
                return data

        # 全都失败
        return None

    def get_real_oi_growth(self, symbol: str, *, include_ls=True):
        """返回 (当前OI, 2h变化%, 24h变化%, LS)。

        为什么同时要两个窗口（2026-09-13 用 41 天真实数据回测得出）:

            信号组                        前瞻7d超额中位   胜率
            全体基线                        +0.88%        54%
            OI 2h 涨>1% 且 |24h价|<=5%      +1.05%        57%
            OI 24h 涨>1% 且 |24h价|<=5%     +2.02%        57%   ← 采用
            OI 2h 涨>2%（不限价格）          +0.48%        52%   ← 低于基线，是噪音
            OI 24h 涨>2%（不限价格）         +1.55%        56%

        更关键的对照 —— 「OI 涨」与「价格平静」是**交集**才有效:
            只价格平静(OI不涨)  +0.78% / 53%     只 OI 涨(价格不平静)  +0.91% / 55%
            两个都满足(24h)     +2.02% / 57%

        结论: 2h 窗口的 OI 脉冲单独看是**负 alpha**，日级窗口才是「累积」。
        但 2h 仍保留 —— 「2h OI 爆增榜」要的就是脉冲，两类信号各有用途。
        样本 n≈200~285、每币 168h 冷却去重叠，证据强度: 中等（非决定性）。
        """
        try:
            # 获取当前OI
            oi_resp = self.request_with_retry(f"https://fapi.binance.com/fapi/v1/openInterest?symbol={symbol}")
            if not oi_resp or 'openInterest' not in oi_resp:
                return 0, 0, 0, 1.0
            oi_now = float(oi_resp['openInterest'])

            # 一次请求拿 25 个点的小时级 OI，同时算 2h 与 24h 变化
            # （原来是 period=2h&limit=2 只拿 2h；换成 1h/25 后请求数不变，多出 24h 维度）
            hist_url = f"https://fapi.binance.com/futures/data/openInterestHist?symbol={symbol}&period=1h&limit=25"
            hist_resp = self.request_with_retry(hist_url)

            # 注意：空列表也要挡住，否则下面的索引会抛 IndexError
            if not isinstance(hist_resp, list) or len(hist_resp) != 25:
                return 0, 0, 0, 1.0
            if min(float(hist_resp[k]['sumOpenInterest']) for k in (-3, 0)) <= 0:
                return 0, 0, 0, 1.0
            oi_2h_ago = float(hist_resp[-3]['sumOpenInterest'])
            oi_24h_ago = float(hist_resp[0]['sumOpenInterest'])
            oi_chg_2h = (oi_now - oi_2h_ago) / oi_2h_ago * 100
            oi_chg_1d = (oi_now - oi_24h_ago) / oi_24h_ago * 100

            # The main scan requests LS only after it knows which rows use it.
            ls_ratio = self.get_ls_ratio(symbol) if include_ls else None
            return oi_now, oi_chg_2h, oi_chg_1d, ls_ratio
        except Exception as e:
            logger.error(f"Error fetching {symbol}: {e}")
            return 0, 0, 0, 1.0

    def get_light_oi(self, symbol: str) -> float:
        """轻量获取当前 OI（合约张数）"""
        try:
            oi_resp = self.request_with_retry(f"https://fapi.binance.com/fapi/v1/openInterest?symbol={symbol}")
            if oi_resp and 'openInterest' in oi_resp:
                return float(oi_resp['openInterest'])
        except Exception as e:
            logger.error(f"Error fetching light OI {symbol}: {e}")
        return 0.0

    def get_year_position(self, symbol: str) -> Optional[Dict]:
        """一年低点分位：判断这个币现在贵不贵。

        之前整套系统只看 OI 增幅和 2h 涨跌，**完全不知道标的处在一年里的什么位置**，
        所以经常把「已经涨过一大截」的币当成机会推出去。这个方法补上这一维。

        返回:
            pos      0~1，越小越便宜
            dd       距一年高点的回撤%（负数）
            low365 / high365 / days / is_cheap

        ★ 2026-09-22 口径修正：高/低点只取**已收盘**的 365 根日线（剔除今天这根
          未收盘的），当前价仍取最新价。原因两条：
            ① 若把今天的盘中最高算进「一年高点」，就等于引入当日未来信息，
               回填历史时无法复现（同一天早上算和晚上算结果不一样）；
            ② 账本 Y 列「DD(距1年高点%)」按同一口径回填的，两边必须一致。
          影响面：只有「正在创新高」的币会变（原来的 dd 略偏负），其余不变。
        """
        try:
            url = (f"https://fapi.binance.com/fapi/v1/klines"
                   f"?symbol={symbol}&interval=1d&limit={self.YEAR_LOOKBACK_DAYS + 1}")
            resp = self.request_with_retry(url)
            if not isinstance(resp, list) or len(resp) < self.YEAR_MIN_BARS + 1:
                return None
            prior = resp[:-1]                    # 剔除当天这根未收盘的
            highs = [float(k[2]) for k in prior]
            lows = [float(k[3]) for k in prior]
            close = float(resp[-1][4])
            hi, lo = max(highs), min(lows)
            if hi <= lo or close <= 0:
                return None
            pos = (close - lo) / (hi - lo)
            return {
                "pos": pos,
                "dd": (close - hi) / hi * 100,
                "low365": lo,
                "high365": hi,
                "days": len(prior),
                "is_cheap": pos <= self.YEAR_LOW_POS_MAX,
            }
        except Exception as e:
            logger.error(f"一年低点分位计算失败 {symbol}: {e}")
            return None

    def get_oi_position(self, symbol: str) -> Optional[Dict]:
        """OI 存量分位：这个币的杠杆水位，处在最近一段时间的什么位置。

        ⚠️ 状态：**实验性，证据薄弱，未经独立验证。**

        这一维的来历和更正（重要，别再引用错误数字）：
        最初是从信号账本里 `OI分位` 一列反推的，那一列看着很漂亮
        （低分位 +2.5%、高分位 −4.6% 的"断崖"）。但后续复核发现该列
        **无法用任何公开数据复现**：抽 19 条逐条比对，币安日线 OI 分位
        与记录值全部不符（DASH 记录 85% 实测 0%、SCRT 记录 0% 实测 46%）；
        该列 71% 的取值落在 1/30 网格上，说明它确实是某个 30 点窗口的分位，
        但口径与数据源均未知（币安只保留 30 天历史，也无法追溯核验）。
        因此**原结论作废**。

        用币安自算、可复现的口径重做（样本限制在 2026-08-14 之后，
        因为更早的日线 OI 已超出币安 30 天保留期）：

            筛选条件                    样本   7d 超额中位   胜率
            基线（同窗口全部）          140     +0.18%      51%
            bn_pos <= 10%                10     +2.67%      60%
            bn_pos <= 25%                20     +1.08%      55%
            bn_pos >= 90%                48     +2.38%      56%  ← 断崖不存在
            bn_pos 50-70%                20     +2.52%      65%
            bn_pos<=20% 且 |价|<=5       11     +3.21%      73%
            bn_pos<=25% 且 |价|<=5       17     +3.21%      65%

        结论：**"高分位一定差"不成立**（90-100% 那档反而是 +2.38%）。
        只微弱支持"低分位 + 价格平静 略好于基线"，但子样本 n<20，
        只能算方向性提示，不足以当硬闸门。所以 25% 这个阈值是暂定值，
        需要继续累积样本后再定，不要当成已验证的结论。

        返回: pos / value / low / high / days / is_low
        """
        try:
            url = (f"https://fapi.binance.com/futures/data/openInterestHist"
                   f"?symbol={symbol}&period=1d&limit={self.OI_POS_DAYS}")
            resp = self.request_with_retry(url)
            if not isinstance(resp, list) or len(resp) < self.OI_POS_MIN_BARS:
                return None
            vals = [float(x['sumOpenInterest']) for x in resp]
            cur = vals[-1]
            lo, hi = min(vals), max(vals)
            if hi <= lo or cur <= 0:
                # 窗口内 OI 完全不动：无所谓高低，按最低位处理
                return {"pos": 0.0, "value": cur, "low": lo, "high": hi,
                        "days": len(vals), "is_low": True}
            n = len(vals)
            below = sum(1 for v in vals if v < cur)
            above = sum(1 for v in vals if v > cur)
            # 平局用 (below + (n-below-above)/2) / n 处理，避免除数偏差
            pos = (below + (n - below - above) / 2.0) / n if (below + above) < n else below / n
            return {
                "pos": pos,
                "value": cur,
                "low": lo,
                "high": hi,
                "days": n,
                "is_low": pos <= self.OI_POS_MAX,
            }
        except Exception as e:
            logger.error(f"OI 存量分位计算失败 {symbol}: {e}")
            return None

    def get_ls_ratio(self, symbol: str) -> Optional[float]:
        """大户多空持仓比（topLongShortPositionRatio, 2h）。

        用于区分「OI 涨 + 价格跌」到底是**多头在逢跌吸筹**还是**空头在加仓**——
        只看 OI 与价格两个量是分不开的，这是判读里最容易搞错的一处。
        """
        try:
            url = (f"https://fapi.binance.com/futures/data/topLongShortPositionRatio"
                   f"?symbol={symbol}&period=2h&limit=1")
            resp = self.request_with_retry(url)
            if isinstance(resp, list) and resp:
                return float(resp[0]['longShortRatio'])
        except Exception as e:
            logger.error(f"LS 获取失败 {symbol}: {e}")
        return None

    def enrich_positions(self, symbols: List[str], deadline: Optional[float] = None) -> Dict[str, Dict]:
        """只为候选币补算「两个位置」：价格一年分位 + OI 存量分位。

        不给全部 ~150 个币算：每个币要多 2 次请求（365 根日线 + 30 天 OI），
        payload 不小。只对已经进入候选池的币算，请求量从 ~300 降到 ~40。

        返回 {symbol: {"yp": 一年分位 or None, "oip": OI 分位 or None}}
        """
        symbols = [s for s in dict.fromkeys(symbols) if s]  # 去重保序
        if not symbols:
            return {}

        def _one(t):
            s = t["symbol"]
            return {"symbol": s, "yp": self.get_year_position(s), "oip": self.get_oi_position(s)}

        out = self._run_concurrent([{"symbol": s} for s in symbols], _one, deadline=deadline)
        return {s: {"yp": d.get("yp"), "oip": d.get("oip")} for s, d in out.items()}

    def _collect_one(self, ticker: Dict, premium: Optional[Dict]) -> Optional[Dict]:
        """采集单个交易对的全部指标（供并发调用）。失败返回 None。"""
        s = ticker['symbol']
        try:
            oi_val, oi_chg, oi_chg_1d, ls = self.get_real_oi_growth(s, include_ls=False)
            if oi_val <= 0 or not premium:
                return None
            funding = float(premium['lastFundingRate']) * 100
            return {
                "symbol": s,
                "price": float(ticker['lastPrice']),
                "price_chg": float(ticker['priceChangePercent']),
                "oi_value": oi_val,
                "oi_chg": oi_chg,          # 2h 变化：给「2h OI 爆增榜」用
                "oi_chg_1d": oi_chg_1d,    # 24h 变化：给「低位区」闸门用（回测显示日级才有效）
                "ls": ls,
                "funding": funding,
            }
        except Exception as e:
            logger.error(f"采集 {s} 失败: {e}")
            return None

    def _light_one(self, ticker: Dict, premium: Optional[Dict]) -> Optional[Dict]:
        """轻量采集单个交易对（升温模式：只要 OI + 价格 + 费率）。"""
        s = ticker['symbol']
        try:
            oi = self.get_light_oi(s)
            price = float(ticker['lastPrice'])
            if not usable({'oi':oi, 'price':price}):
                return None
            return {
                "symbol": s, "price": price, "oi_value": oi,
                "price_chg": float(ticker['priceChangePercent']),
                "oi_chg": 0, "oi_chg_1d": 0, "ls": None,
                "funding": float(premium['lastFundingRate']) * 100 if premium else None,
            }
        except Exception as e:
            logger.error(f"轻量采集 {s} 失败: {e}")
            return None

    def _run_concurrent(self, tickers: List[Dict], worker, deadline: Optional[float] = None) -> Dict[str, Dict]:
        """并发执行 worker(ticker)，返回 {symbol: data_point}。

        - 并发度 MAX_WORKERS，远低于币安 fapi 的权重上限（2400/分钟），不会触发限流
        - 总耗时受 deadline 约束：到点即停止等待，用已拿到的数据出报告，
          而不是像原来那样把 600 次串行请求一路拖到 4~5 小时
        - deadline 可传入共享的绝对时间，让「扫描 + 候选补位」共用同一个总预算，
          避免两段各自 600s 叠加撞上 workflow 的 20 分钟硬上限
        """
        results: Dict[str, Dict] = {}
        total = len(tickers)
        if not total:
            return results

        deadline = deadline if deadline is not None else (time.monotonic() + self.SCAN_BUDGET_SECONDS)
        started = time.monotonic()
        budget = max(0, round(deadline - started))
        logger.info(f"并发采集 {total} 个交易对（并发度 {self.MAX_WORKERS}，预算 {budget}s）...")

        pool = ThreadPoolExecutor(max_workers=self.MAX_WORKERS)
        try:
            futures = {pool.submit(worker, t): t['symbol'] for t in tickers}
            for done, fut in enumerate(as_completed(futures), 1):
                symbol = futures[fut]
                try:
                    row = fut.result()
                except Exception as e:
                    logger.error(f"{symbol} 采集异常: {e}")
                    row = None
                if row is not None:
                    results[symbol] = row
                if done % 25 == 0:
                    logger.info(f"  进度 {done}/{total}，已成功 {len(results)}")
                if time.monotonic() > deadline:
                    logger.warning(
                        f"已达 {budget}s 预算，停止等待剩余 {total - done} 个交易对"
                    )
                    break
        finally:
            # 不等未完成的任务；单请求本身有超时，残留线程最多再跑 26s 就会自己结束
            pool.shutdown(wait=False, cancel_futures=True)

        logger.info(f"并发采集结束：{len(results)}/{total} 成功，耗时 {time.monotonic() - started:.1f}s")
        return results

    def tradfi_exclusions(self):
        """要被排除的传统资产（股票上链/商品/外汇/盘前）合约集合。

        判据与实现见 tradfi_filter 模块：在线读币安 exchangeInfo 的 TradFi 标签，
        取数失败时退到静态兜底清单。模块级缓存，一次运行只取一次。
        """
        if getattr(self, "_tradfi_excl", None) is None:
            self._tradfi_excl = tradfi_filter.excluded_symbols(self.request_with_retry)
        return self._tradfi_excl

    def market_list(self, endpoint, timeout=None):
        url = "https://fapi.binance.com/fapi/v1/" + endpoint
        for attempt in range(2):
            result = self.request_with_retry(url, timeout=timeout)
            if isinstance(result, list) and result and all(isinstance(r, dict) and r.get('symbol') for r in result):
                return result
            if not attempt:
                logger.warning("Invalid %s response, retrying after 10s", endpoint)
                time.sleep(10)
        return None

    def scan_and_collect(self, threshold: float = 10_000_000, ledger_state=None) -> Dict:
        """扫描市场并返回结构化数据和报告文本

        ledger_state: 可选，(today_counts, prev_symbols)
          today_counts  {TOKEN: 今天账本里已记到的扫描确认次数}
          prev_symbols  昨天出现在账本里的 TOKEN 集合
        只为给「低位区」栏打重复标注用（⭐新 / 📌续 / 🔁×N）。
        传 None 或读表失败时不打标注，其余行为完全不变。
        """
        logger.info("开始币安OI扫描...")
        # 获取Ticker和Funding
        t_resp = self.market_list("ticker/24hr")
        p_resp = self.market_list("premiumIndex") if t_resp else None
        
        if not t_resp or not isinstance(t_resp, list):
            logger.error("主扫描无法获得有效的 24h ticker 列表")
            msg = "⚠️ 扫描失败: 币安API连接错误 (24h ticker)"
            if isinstance(t_resp, dict): msg += f"\n`{str(t_resp)[:100]}...`"
            return {
                "message": msg,
                "coins": {},
                "all_metrics": [],
                "timestamp": datetime.now().isoformat()
            }
        
        if not p_resp or not isinstance(p_resp, list):
             logger.error("主扫描无法获得有效的 premiumIndex 列表")
             return {
                "message": f"⚠️ 扫描失败: 资金费率API连接错误",
                "coins": {},
                "all_metrics": [],
                "timestamp": datetime.now().isoformat()
            }

        premiums = {p['symbol']: p for p in p_resp}

        # 排除传统资产（股票上链/商品/外汇/盘前）：用户不关注股票，且它们成交额大，
        # 不排除会常年挤进各榜单、并写进账本污染样本。
        skip = self.tradfi_exclusions()
        if skip:
            logger.info("已排除传统资产合约 %d 个（股票/商品/外汇/盘前）", len(skip))

        # 筛选USDT活跃交易对：24h成交额 > $10M（约150个，覆盖主要活跃合约）
        active_tickers = [
            t for t in t_resp
            if t['symbol'].endswith("USDT") and float(t['quoteVolume']) > threshold
            and t['symbol'] not in skip
        ]
        active_tickers.sort(key=lambda x: float(x['quoteVolume']), reverse=True)

        total = len(active_tickers)

        # 并发取数（原来是完全串行的 for 循环：约 600 次请求，最坏每次 55s，合计 4~5 小时）
        # 先拿 OI，随后独立补采缺失项和候选币的 LS 与位置。
        overall_deadline = time.monotonic() + self.SCAN_BUDGET_SECONDS
        collected = self._run_concurrent(
            active_tickers,
            lambda t: self._collect_one(t, premiums.get(t['symbol'])),
            deadline=overall_deadline,
        )
        # Independent retry budget even when the first pass spent its full 600s.
        # The report workflow allows 30 min. Leave enrichment its own 240s.
        missing = [t for t in active_tickers
                   if t['symbol'] not in collected and t['symbol'] in premiums]
        if missing:
            retry = self._run_concurrent(
                missing, lambda t: self._collect_one(t, premiums[t['symbol']]),
                deadline=time.monotonic() + 90)
            collected.update(retry)
            logger.info('补采恢复 %d/%d', len(retry), len(missing))
        if not collected:
            return {'message': f'⚠️ 扫描失败: 数据完整度: 0/{total}', 'all_metrics': []}
        # 按 24h 成交额降序还原顺序，保证报告内容与原实现一致、可复现
        all_metrics = [collected[t['symbol']] for t in active_tickers if t['symbol'] in collected]

        # 筛选逻辑
        # 横盘+大户多（原名「低位埋伏」，2026-09-14 改名）：
        #   价格未暴涨(-2%到5%) + OI增加(24h窗口) + 大户多。
        # **改名原因**：本判定式里没有杠杆位条件，栏名带「低位」会与「低位区」混淆——
        # 实测会出现杠杆位 95~98% 的标的，与报告底部「杠杆位≥90% 不属于低位」自相矛盾。
        # 现在「低位」一词只归「低位区」（杠杆位 ≤25%）专用。
        # OI 判定已从 2h 改为 24h：回测显示 2h 脉冲单独看是负 alpha（详见 get_real_oi_growth）
        possible = [d for d in all_metrics if -2 < d['price_chg'] < 5 and d['oi_chg_1d'] > 1.5]
        top_oi = sorted(all_metrics, key=lambda x: x['oi_chg'], reverse=True)[:5]
        ext_neg = sorted([d for d in all_metrics if d['funding'] < 0], key=lambda x: x['funding'])[:3]
        ext_pos = sorted([d for d in all_metrics if d['funding'] > 0], key=lambda x: x['funding'], reverse=True)[:3]

        # LS is used only by these three boards. Missing LS must not erase OI,
        # qualify a row for the large-holder board, or appear as a neutral ratio.
        needs_ls = {d['symbol']: d for d in top_oi + ext_neg + ext_pos + possible}
        ratios = self._run_concurrent(
            list(needs_ls.values()), lambda d: self.get_ls_ratio(d['symbol']),
            deadline=time.monotonic() + 120)
        for sym, row in needs_ls.items():
            row['ls'] = ratios.get(sym)
        missing_ls = len(needs_ls) - len(ratios)
        logger.info("大户多空比 取到 %d/%d，主扫描 OI 样本 %d", len(ratios), len(needs_ls), len(all_metrics))
        accumulation = [d for d in possible if d['ls'] is not None and d['ls'] > 1.2]

        def ls_text(row):
            return f"LS:{row['ls']:.2f}" if row['ls'] is not None else 'LS:缺失'

        # ---- 两个位置：只给候选币补算，避免 ~300 次额外请求 ----
        # 候选池 = 横盘+大户多 + OI爆增 + 「OI 24h 累积且价格平静」的形状
        quiet = [d for d in all_metrics
                 if d['oi_chg_1d'] > self.OI_GROWTH_MIN
                 and abs(d['price_chg']) <= self.FLAT_PRICE_PCT]
        quiet.sort(key=lambda x: x['oi_chg'], reverse=True)
        candidate_syms = ([d['symbol'] for d in accumulation]
                          + [d['symbol'] for d in top_oi]
                          + [d['symbol'] for d in quiet[:30]])
        # 2026-11-03 修复「满屏问号」：补算改用**独立预算**，不再与扫描共用 overall_deadline。
        # 原实现共用 600s，扫描一旦跑满（实测 run 41473209487：605.2s、89/109），
        # 剩余预算为负 → 补算 100% 被跳过 → 整篇报告都是「杠杆位:? 价位:?」。
        # 现在扫描最多 600s + 补算最多 240s = 840s，仍在 workflow 的 20 分钟超时内。
        pos_map = self.enrich_positions(
            candidate_syms, deadline=time.monotonic() + self.ENRICH_BUDGET_SECONDS
        )
        enrich_ok = bool(pos_map)
        if candidate_syms and not enrich_ok:
            logger.warning("位置补算未返回任何结果：本轮杠杆位/价位将整段省略")
        for d in all_metrics:
            pm = pos_map.get(d['symbol']) or {}
            yp, oip = pm.get('yp'), pm.get('oip')
            d['year_pos'] = yp['pos'] if yp else None
            d['year_dd'] = yp['dd'] if yp else None
            d['is_cheap'] = bool(yp and yp['is_cheap'])
            d['oi_pos'] = oip['pos'] if oip else None
            d['oi_low'] = oip['low'] if oip else None
            d['oi_high'] = oip['high'] if oip else None
            d['is_oi_low'] = bool(oip and oip['is_low'])

        def pos_tag(d):
            """位置标签，两个维度分开显示：杠杆位:8%🟢 价位:12%🟢

            2026-11-03：算不出来就**整段省略**，不再打「?」。
            满屏问号对用户零信息量（用户 11-03 原话：「都是问号 你发你妈呢」）。
            真正的缺数据情况由报告底部的一行汇总提示，不逐行污染。
            """
            parts = []
            if d.get('oi_pos') is not None:
                parts.append(f"杠杆位:{d['oi_pos'] * 100:.0f}%"
                             + ("🟢" if d.get('is_oi_low') else ""))
            if d.get('year_pos') is not None:
                parts.append(f"价位:{d['year_pos'] * 100:.0f}%"
                             + ("🟢" if d.get('is_cheap') else ""))
            return " ".join(parts)

        # 用户核心口径：杠杆水位低 + OI 在缓慢累积 + 价格没怎么动
        # （|涨跌| <= 5%，含小幅上涨；这才是"悄悄建仓"的形状）
        #
        # 闸门 = 杠杆位低（OI 存量分位 <= 25%）+ OI 在增 + 价格没怎么动。
        # 注意：这条闸门的证据**很薄**，详见 get_oi_position() 的说明——
        # 原先引用的"低分位 +2.5% / 高分位 −4.6% 断崖"来自一个不可复现的列，
        # 已作废。用币安自算口径重测后只剩方向性提示（低位+价格平静 n=17、
        # 中位 +3.21% / 胜率 65%，对基线 +0.18% / 51%），且高分位那档并不差。
        # 所以这里按"宁可少推、别推噪音"处理：门槛保持 25%，但不宣称已验证。
        # 价位（一年分位）仍会显示在标签里（用户关心"近一年新低附近"），
        # 但没有历史样本可以验证它，所以不拿它当闸门。
        low_zone = [
            d for d in all_metrics
            if d.get('is_oi_low')
            and d['oi_chg_1d'] > self.OI_GROWTH_MIN
            and abs(d['price_chg']) <= self.FLAT_PRICE_PCT
        ]
        low_zone.sort(key=lambda x: x['oi_chg_1d'], reverse=True)
        low_zone_syms = {d['symbol'] for d in low_zone}

        # 反向提示：OI 已在高位的币，别当低位机会
        high_leverage = [d for d in all_metrics
                         if d.get('oi_pos') is not None and d['oi_pos'] >= 0.90]

        # 构造报告文本
        beijing_time = radar_digest.now_bj()
        msg = f"🛰️ **【{beijing_time.strftime('%H:%M')} 真实持仓扫描 (GHA版)】**\n"
        # 把数据完整度写进报告：以前报告残缺时你完全看不出来
        msg += f"📊 数据完整度: {len(all_metrics)}/{total}"
        if missing_ls:
            msg += f" · LS缺失 {missing_ls} 个"
        if total and len(all_metrics) < total:
            msg += " ⚠️ 部分交易对取数失败，榜单可能不完整"
        msg += "\n"

        # ① 最符合口味的一栏放在最前面：杠杆低位 + OI 累积 + 价格平静
        # 标题里的窗口必须写准（原为含糊的「OI静默累积」，实际用的是 2h 变化 ── 已修）
        # 「重复标注」口径：本次确认后，它是今天第几次被 2h 扫描扫到。
        # = 账本里今天的次数 + 1（与 write_low_zone 累加 X 列完全一致）。
        # 顺便区分「昨天也在榜」——那说明这币是黏在榜上，不是新冒出来的。
        msg += f"\n🟢 **低位区·OI日级累积 (杠杆位≤25% + OI 24h增>{self.OI_GROWTH_MIN:.0f}% + |24h涨跌|≤{self.FLAT_PRICE_PCT:.0f}%)**\n"
        if not low_zone:
            msg += "• 暂无匹配\n"
        marked = False
        for d in low_zone[:8]:
            mk = low_zone_mark(d['symbol'], ledger_state)
            marked = marked or bool(mk)
            dd = f"DD{d['year_dd']:+.0f}%" if d.get('year_dd') is not None else ""
            msg += (f"• `{d['symbol']}`{mk}: "
                    + _join(pos_tag(d), dd,
                            f"OI:24h {d['oi_chg_1d']:+.1f}% (2h {d['oi_chg']:+.1f}%)",
                            f"价:{d['price_chg']:+.1f}%") + "\n")
        if marked:
            msg += ("   ⭐新=今日首现 ｜ 📌续=昨天也在榜 ｜ 🔁×N=今日第N次"
                    "（重复≠加分，看 OI 增幅/价格涨幅的配比）\n")

        msg += "\n💎 **横盘 + 大户多 (OI 24h增>1.5% + LS>1.2 + 涨跌 −2%~+5%)**\n"
        if not accumulation: msg += "• 暂无匹配\n"
        for d in accumulation:
            msg += (f"• `{d['symbol']}`: "
                    + _join(pos_tag(d), f"OI:24h {d['oi_chg_1d']:+.1f}%",
                            ls_text(d)) + "\n")

        msg += "\n📈 **2h OI 爆增榜**（脉冲，不是累积；回测显示单独看是负 alpha）\n"
        for d in top_oi:
            msg += (f"• `{d['symbol']}`: "
                    + _join(pos_tag(d), f"OI:+{d['oi_chg']:.1f}%",
                            ls_text(d)) + "\n")

        msg += "\n☢️ **极端费率**\n"
        for d in ext_neg:
            msg += f"• `{d['symbol']}` (负): `{d['funding']:.3f}%` | {ls_text(d)}\n"
        for d in ext_pos:
            msg += f"• `{d['symbol']}` (正): `{d['funding']:.3f}%` | {ls_text(d)}\n"

        # 覆盖提示：以前的报告完全不体现"推荐得对不对位"，容易被追高
        if top_oi:
            chased = [d for d in top_oi if d.get('oi_pos') is not None and not d['is_oi_low']]
            if chased:
                msg += (f"\n⚠️ 上面 OI 爆增榜里有 {len(chased)} 个杠杆位不在低位（"
                        + "、".join(f"{d['symbol']} {d['oi_pos']*100:.0f}%" for d in chased)
                        + "），属于右侧追高，注意区分\n")
        if high_leverage:
            # 措辞已按复检结果收紧：高分位那档实测并不差（+2.38%），
            # 所以只说"不是低位"，不再宣称它会被罚。
            # 2026-09-14 两处修正：
            #   ① 该计数只覆盖「算过杠杆位的候选币」（oi_pos 只对候选币补算，其余为 None），
            #      不是全市场 —— 原措辞读起来像全市场，已改明。
            #   ② 原写「低位埋伏」在本次改名后不存在了，此处应指「低位区」口径。
            msg += (f"📉 本次算过杠杆位的候选币中，有 {len(high_leverage)} 个 ≥90%；"
                    "杠杆已堆在近期高位，不属于「低位区（杠杆位≤25%）」的形状\n")

        # 补算整体失败的提示：只出现一次，不逐行打「?」
        if candidate_syms and not enrich_ok:
            msg += ("\n⚠️ 本轮位置补算未完成，杠杆位/价位已省略"
                    "（OI、费率、LS 等指标不受影响）\n")

        return {
            "message": msg,
            "all_metrics": all_metrics,
            "low_zone": [d['symbol'] for d in low_zone],
            # 低位区的结构化明细：只留落表需要的字段，供 ledger_writer 追加写入账本
            # ★ 2026-09-22 加入 year_dd：原先只送了 year_pos / is_cheap，
            #   「距一年高点回撤」在源头就被丢掉，导致账本里只有「杠杆贵不贵」
            #   没有「价格贵不贵」。两项都算好了（get_year_position 同一次返回），
            #   白名单漏一个字段就白算一趟。
            "low_zone_rows": [
                {k: d.get(k) for k in (
                    "symbol", "price", "price_chg", "oi_chg_1d",
                    "oi_pos", "is_oi_low", "year_pos", "year_dd", "is_cheap")}
                for d in low_zone
            ],
            "timestamp": datetime.now().isoformat()
        }

    def scan_light(self, threshold: float = 5_000_000) -> List[Dict]:
        """轻量扫描：只取 OI + 价格 + 费率（不取CVD/多空比），用于每日升温快照"""
        logger.info("开始轻量 OI 扫描（升温模式）...")
        t_resp = self.market_list("ticker/24hr", timeout=20)
        p_resp = self.request_with_retry("https://fapi.binance.com/fapi/v1/premiumIndex", timeout=15) if t_resp else None

        if not t_resp or not isinstance(t_resp, list):
            logger.error("轻量扫描失败：ticker API 错误")
            return []

        premiums = {p['symbol']: p for p in p_resp} if isinstance(p_resp, list) else {}

        # 同 report 模式：传统资产一并排除
        skip = self.tradfi_exclusions()

        active_tickers = [
            t for t in t_resp
            if t['symbol'].endswith("USDT") and float(t['quoteVolume']) > threshold
            and t['symbol'] not in skip
        ]
        active_tickers.sort(key=lambda x: float(x['quoteVolume']), reverse=True)

        # 并发取数：升温模式每币 1 次请求，串行同样会被降级路径拖慢
        collected = self._run_concurrent(
            active_tickers,
            lambda t: self._light_one(t, premiums.get(t['symbol'])),
        )
        all_metrics = [collected[t['symbol']] for t in active_tickers if t['symbol'] in collected]

        self.warmup_expected = len(active_tickers)
        logger.info(f"轻量扫描有效价格和OI {len(all_metrics)}/{len(active_tickers)} 个币")
        return all_metrics

    def _split_message(self, text: str) -> List[str]:
        """按行分片，保证每片不超过 Telegram 单条消息上限。"""
        limit = self.TELEGRAM_MAX_LEN
        if len(text) <= limit:
            return [text]
        chunks, buf = [], ""
        for line in text.split("\n"):
            if len(buf) + len(line) + 1 > limit:
                chunks.append(buf)
                buf = ""
            buf += line + "\n"
        if buf:
            chunks.append(buf)
        return chunks

    def send_telegram(self, text):
        if getattr(self, "channel", None) is not None:
            return self.channel.accept(text)
        for part in radar_digest.chunks(text.replace("**","").replace("`","")):
            radar_digest.post(self, part)
        if "扫描失败" in text or "负费率合约取数失败" in text:
            raise RuntimeError("scan failed")

# ==================== OI 持续升温追踪 ====================
class WarmupTracker:
    """追踪「OI 缓慢累积」并分类，输出符合「买得便宜」口味的候选。

    2026-09-13 改造（P0-3），四处关键变化：

    1. **窗口 5 天 → 30 天**。"缓慢累积"是周级现象；5 天窗口量到的只是噪音，
       也正是「持续升温」这条规则占了全部信号 57% 却没人发现的原因。
    2. **价格语义反转**。原实现把「价格同步上涨」当作 ✅共振确认加分 ——
       这跟用户口味是相反的。用户要的是「OI 在累积、价格没怎么动」，
       所以**价格平静才是加分项**，价格猛涨反而是风险。
    3. **新增价格平静度与 OI-平静比**（OI 涨得多 / 价格振幅小，比值越大越像悄悄建仓）。
    4. **追高判定**从「距 5 日低点」改为「距窗口低点」，并按用户确认的口径分类：
         · 底部启动（低位 + OI 增 + 价格平静）→ **要**
         · 温和共振（OI 增 + |涨跌| ≤ 5%）→ **要**（用户明确要求纳入）
         · 风险标记（FOMO 追高 / 背离）→ **要**（有信息价值）
         · 超跌 → **降级**（用户：超跌不一定会涨）

    多空比只作背景信息，不能确认资金方向。
    """

    COLLECTION = 'oi_warmup_tracker'
    DOC_ID = 'daily_snapshots'
    MAX_DAYS = 30          # 原为 5 天
    MIN_DAYS = 5           # 至少 5 天才出结论；窗口未满 30 天时逐步生效
    FLAT_PRICE_PCT = 5.0   # |涨跌| <= 5% 视为「价格平静」（用户口径）
    CHASE_HIGH_PCT = 15.0  # 距窗口低点涨幅 > 15% 视为追高
    MIN_OI_GROWTH = 0.5    # 窗口累计 OI 涨幅下限（%）
    MAX_ENRICH = 40        # 最多给多少个候选补算 OI分位/一年分位/LS（控请求量：上限 40×3）

    def __init__(self, db):
        self.db = db
        self.doc_ref = self.db.collection(self.COLLECTION).document(self.DOC_ID)

    def store_daily_snapshot(self, all_metrics: List[Dict], expected=None) -> None:
        """存储当天所有币种快照，按天聚合（保留最后一次），仅保留最近 MAX_DAYS 天"""
        if not all_metrics:
            return

        captured = radar_digest.now_bj()
        date_str = captured.date().isoformat()
        day_data = {m['symbol']: {'oi':m['oi_value'], 'price':m['price'], 'fr':m.get('funding')}
                    for m in all_metrics if usable({'oi':m.get('oi_value'), 'price':m.get('price')})}
        if not day_data:
            raise ValueError('no valid OI/price observations')
        snapshots = self.get_history()
        new = dict(date=date_str, data=day_data, expected=expected or len(all_metrics),
                   captured=captured.timestamp())
        for i, previous in enumerate(snapshots):
            if previous['date'] == date_str:
                if sum(usable(v) for v in previous['data'].values()) > len(day_data):
                    logger.warning("More complete snapshot already saved for %s",date_str)
                    return
                snapshots[i] = new
                break
        else:
            snapshots.append(new)

        # 按日期排序，仅保留最近MAX_DAYS天
        snapshots.sort(key=lambda x: x.get('date', ''))
        snapshots = snapshots[-self.MAX_DAYS:]

        self.doc_ref.set({'snapshots': snapshots})
        logger.info(f"OI升温快照已存储，当前保留 {len(snapshots)} 天")

    def get_history(self) -> List[Dict]:
        doc = self.doc_ref.get()
        if doc.exists:
            return doc.to_dict().get('snapshots', [])
        return []

    def detect_oi_sustained_growth(self, snapshots: List[Dict]) -> List[Dict]:
        """检测 OI 缓慢累积，并计算价格平静度与位置。

        触发条件：窗口内 OI 至少 2 天环比上涨、末日 > 首日、累计涨幅 >= MIN_OI_GROWTH。
        排序依据是 **OI-平静比**（OI 涨幅 ÷ 价格振幅）而不是 OI 涨幅本身 ——
        OI 涨得多但价格也涨得多的，是右侧追高；OI 涨得多而价格很平的，才是要的形态。
        """
        snapshots = sorted(snapshots, key=lambda x: x.get('date', ''))
        recent = snapshots[-self.MAX_DAYS:]
        if len(recent) < self.MIN_DAYS:
            return []

        latest_data = recent[-1].get('data', {})
        results = []

        for symbol in latest_data:
            if not usable(latest_data[symbol]):
                continue
            oi_series, price_series, fr_series, dates = [], [], [], []

            for s in recent:
                d = s.get('data', {})
                if usable(d.get(symbol)):
                    dates.append(datetime.fromisoformat(s['date']).date())
                    oi_series.append(d[symbol].get('oi', 0) or 0)
                    price_series.append(d[symbol].get('price', 0) or 0)
                    fr_series.append(d[symbol].get('fr'))

            if len(oi_series) < self.MIN_DAYS or len(price_series) < self.MIN_DAYS:
                continue

            first_oi, last_oi = oi_series[0], oi_series[-1]
            if first_oi <= 0 or last_oi <= first_oi:
                continue

            oi_change = (last_oi - first_oi) / first_oi * 100
            if oi_change < self.MIN_OI_GROWTH:
                continue

            up_days = sum(1 for i in range(1, len(oi_series))
                          if dates[i] - dates[i-1] == timedelta(days=1)
                          and oi_series[i] > oi_series[i-1])
            if up_days < 2:
                continue

            p_first, p_last = price_series[0], price_series[-1]
            if p_first <= 0:
                continue
            price_chg = (p_last - p_first) / p_first * 100
            p_low, p_high = min(price_series), max(price_series)

            # 价格平静度：窗口内振幅，越小越"平"
            calm = (p_high - p_low) / p_low * 100 if p_low > 0 else 0.0
            # 距窗口低点涨幅：越大说明越接近"已经涨过"
            dist_low = (p_last - p_low) / p_low * 100 if p_low > 0 else 0.0
            # OI-平静比：越大越像"悄悄建仓"
            oi_calm_ratio = oi_change / max(calm, 0.5)

            # 初分类（未含 LS / 一年分位）
            if price_chg > self.FLAT_PRICE_PCT:
                kind, tag = "fomo", "🔴FOMO危险区"
            elif price_chg >= 0:
                kind, tag = "mild", "🟢温和共振"
            elif price_chg >= -self.FLAT_PRICE_PCT:
                kind, tag = "diverge", "⚪OI增·价微跌"
            else:
                kind, tag = "oversold", "💎超跌区间"

            results.append({
                "symbol": symbol,
                "up_days": up_days,
                "total_days": len(dates),
                "oi_change": oi_change,
                "price_chg": price_chg,
                "price_range": calm,
                "dist_low": dist_low,
                "oi_calm_ratio": oi_calm_ratio,
                "chase_high": dist_low > self.CHASE_HIGH_PCT,
                "funding": fr_series[-1] if fr_series else 0.0,
                "kind": kind,
                "tag": tag,
                "ls": None,
                "direction": "",
                "year_pos": None,
                "year_dd": None,
                "is_cheap": False,
                "oi_pos": None,
                "oi_low": None,
                "oi_high": None,
                "is_oi_low": False,
            })

        results.sort(key=lambda x: x['oi_calm_ratio'], reverse=True)
        return results

    def enrich_candidates(self, monitor, results: List[Dict]) -> List[Dict]:
        """补充分位。缺少分位的候选保留在原组，不能归为低位。"""
        if not results:
            return results
        # Optional metadata cannot hold up the daily signal. Bound its own stage.
        top = sorted(results, key=lambda r:r['kind'] not in ('mild','diverge'))[:self.MAX_ENRICH]
        try:
            positions = monitor.enrich_positions(
                [r['symbol'] for r in top], deadline=time.monotonic() + 150)
        except Exception as exc:
            logger.warning('Optional positions unavailable: %s',type(exc).__name__)
            positions = {}
        for r in top:
            pair = positions.get(r['symbol'], {})
            oip, yp = pair.get('oip'), pair.get('yp')
            if oip:
                r.update(oi_pos=oip['pos'], oi_low=oip['low'], oi_high=oip['high'],
                         is_oi_low=oip['is_low'])
            if yp:
                r.update(year_pos=yp['pos'], year_dd=yp['dd'], is_cheap=yp['is_cheap'])
        # A position ratio alone cannot label trades as accumulation or shorting.
        falling = [r for r in top if r['kind']=='diverge'][:6]
        if falling:
            try:
                ratios = monitor._run_concurrent(
                    falling, lambda r: monitor.get_ls_ratio(r['symbol']),
                    deadline=time.monotonic()+45)
                for r in falling:
                    if r['symbol'] in ratios:
                        r['direction'] = f"LS {ratios[r['symbol']]:.2f}"
            except Exception as exc:
                logger.warning("Optional LS unavailable: %s", type(exc).__name__)
        for r in results:
            if (r['is_oi_low'] and r['kind'] in ('mild', 'diverge')
                    and abs(r['price_chg']) <= self.FLAT_PRICE_PCT):
                r['kind'] = 'bottom_start'
                r['tag'] = "🟢底部启动"
                if r['is_cheap']:
                    r['tag'] = "🟢底部启动+价格低位"
        results.sort(key=lambda x: (x['kind'] != 'bottom_start', -x['oi_calm_ratio']))
        return results


    def format_oi_sustained_growth_message(self, results: List[Dict]) -> str:
        """按用户确认的优先级分栏输出（要的在前，降级的在后并标注）。"""
        if not results:
            return ""

        def pos_str(r):
            """2026-11-03：算不出来就整段省略，不再输出「杠杆位:?」。"""
            parts = []
            if r.get('oi_pos') is not None:
                parts.append(f"杠杆位:{r['oi_pos'] * 100:.0f}%"
                             + ("🟢" if r.get('is_oi_low') else ""))
            if r.get('year_pos') is not None:
                parts.append(f"价位:{r['year_pos'] * 100:.0f}%"
                             + ("🟢" if r.get('is_cheap') else ""))
            return " ".join(parts)

        def line(r, extra=""):
            return "• `{}`: ".format(r['symbol']) + _join(
                pos_str(r),
                f"OI累计{r['oi_change']:+.1f}%（{r['total_days']}次观测）",
                f"价{r['price_chg']:+.1f}%",
                f"振幅{r['price_range']:.1f}%",
                extra,
            )

        groups = [
            ("bottom_start", "🟢 **【底部启动】低位 + OI 累积 + 价格平静**", lambda r: ""),
            ("mild", "🟢 **【OI 温和累积】价格平静（|涨跌| ≤ 5%）**", lambda r: ""),
            ("diverge", "⚪ **【OI 增 · 价格微跌】需分多空**", lambda r: r.get('direction', "")),
            ("fomo", "🔴 **【风险标记】OI 增但价格已冲高（右侧）**", lambda r: "追高"),
            ("oversold", "💎 **【超跌区间】仅供参考 —— 超跌不必然反弹**", lambda r: ""),
        ]

        parts = []
        for kind, title, extra_fn in groups:
            rows = [r for r in results if r['kind'] == kind]
            if not rows:
                continue
            parts.append(f"{title}（{len(rows)}）")
            for r in rows[:6]:
                parts.append(line(r, extra_fn(r)))
            parts.append("")

        parts.append("位=一年低点分位(越小越便宜) | 振幅=窗口内价格波动幅度 | "
                     "同 OI 涨幅下振幅越小越像「悄悄建仓」")
        return "\n".join(parts).rstrip()

    def oi_sustained_growth_scan(self, all_metrics: List[Dict], monitor=None) -> str:
        """存储每日快照 → 检测 OI 缓慢累积 → 补 OI分位/一年分位/LS → 生成消息片段"""
        self.store_daily_snapshot(all_metrics, getattr(monitor, "warmup_expected", None))
        snapshots = self.get_history()
        results = self.detect_oi_sustained_growth(snapshots)
        if not results:
            return ""
        if monitor is not None:
            results = self.enrich_candidates(monitor, results)
        return self.format_oi_sustained_growth_message(results)

# ==================== 主入口 ====================
def main():
    try:
        mode = sys.argv[1] if len(sys.argv) > 1 else 'report'
        config = Config()
        monitor = OIMonitor(config.bot_token, config.chat_id)
        try:
            db = FirebaseManager(config.firebase_creds_json).db
            monitor.channel = radar_digest.Channel(monitor, db)
        except Exception as exc:
            if mode == 'digest':
                raise
            logger.warning("摘要存储未就绪，回退直发 %s", type(exc).__name__)
        if mode == 'digest':
            monitor.channel.flush(radar_digest.now_bj(), scheduled=True)
            return
        if getattr(monitor, "channel", None):
            try:
                monitor.channel.flush(radar_digest.now_bj())
            except Exception as exc:
                logger.error("摘要补发失败，将重试 %s",type(exc).__name__)

        if mode == 'warmup':
            # ---- 幂等闸：当天已发过就跳过（2026-11-03 新增）----
            # 为什么加在这里而不是复用下面 report 的闸门：warmup 分支自己 return，
            # 根本走不到下面那道 90 分钟闸。而现在 Cloudflare 会在 '22 1 * * *'
            # 额外兜底触发一次，不拦就是同一天两条一模一样的升温报告。
            # FORCE_WARMUP=1 可强制重发（手动排查用）。
            try:
                from opps_writer import last_warmup_date, mark_warmup_sent
            except Exception as e:  # noqa: BLE001
                last_warmup_date = mark_warmup_sent = None
                logger.warning(
                    f"[warmup] 幂等状态模块不可用，本轮不设闸: {type(e).__name__}: {e}"
                )

            bj_day = (datetime.now(timezone.utc) + timedelta(hours=8)).strftime("%Y-%m-%d")
            if last_warmup_date and os.getenv("FORCE_WARMUP", "").strip() != "1":
                try:
                    last_day = last_warmup_date()
                    if last_day == bj_day:
                        logger.info(
                            f"[warmup] 今天（{bj_day}）已发过升温报告，本轮跳过"
                            f"（强制重发请设 FORCE_WARMUP=1）"
                        )
                        return
                except Exception as e:  # noqa: BLE001
                    logger.warning(f"[warmup] 幂等闸异常，本轮照跑: {type(e).__name__}: {e}")

            # 升温历史和摘要分开保存。
            fb = FirebaseManager(config.firebase_creds_json)
            # 升温模式：轻扫 >$5M 池子，存快照并检测「OI 缓慢累积」
            # 检测后会只给候选币补算 LS 与一年低点分位（~40 次请求，不给全部 150 个）
            all_metrics = monitor.scan_light(threshold=5_000_000)
            if not all_metrics:
                monitor.send_telegram("⚠️ 扫描失败: 升温轻量扫描无可用数据")
                return
            warmup_msg = WarmupTracker(fb.db).oi_sustained_growth_scan(all_metrics, monitor=monitor)
            if warmup_msg:
                monitor.send_telegram(warmup_msg)
                logger.info("OI 持续升温已入队或直发成功")
                # 只有推送成功才记日期：推送抛异常就走不到这里 → 不记录 → 下一班能补发。
                try:
                    if mark_warmup_sent:
                        mark_warmup_sent(bj_day)
                except Exception as e:  # noqa: BLE001
                    logger.warning(f"[warmup] 记录发送日期失败: {type(e).__name__}: {e}")
            else:
                logger.info("本次无 OI 持续升温候选")
            return

        if mode == 'opps':
            # ①③ 两个新信号，独立入口 + 独立 workflow（opps.yml）。
            # 为什么不塞进 report 模式：主扫描本身已有 600s 预算，加上账本写入
            # 已经接近 workflow 的 20 分钟上限；再挂两个扫描会把主推送拖进 timeout。
            # 这里每次调用都单独 try，一个失败不影响另一个，更不影响主推送。

            squeeze_failed = False
            # ③ 小市值爆空扫描（daidaibtc 2025-02-25）：首次命中才推
            try:
                from squeeze_scan import run as run_squeeze
                n = run_squeeze(monitor)
                logger.info(f"[opps] 爆空扫描完成，首次命中 {n} 个")
            except Exception as e:
                squeeze_failed = True
                logger.error(f"[opps] 爆空扫描失败 {type(e).__name__}: {e}", exc_info=True)

            # ① 负费率持续性 + 低位（daidaibtc 2025-03-31）
            # 每 2 小时都写表；日报在北京 09:00 之后发，0 命中也发
            # —— 用户要的是「知道它今天跑了没有」。
            #
            # 2026-11-03 修复「日报丢班」：原来只有 workflow 的 '7 1 * * *' 一轮
            # 带 OPPS_DIGEST=1，GitHub 把这个班次丢掉就一整天没有日报（11-03 实测已发生，
            # 且连 00:37Z 一起丢）。现在改成「时间闸门 + 当天去重」：
            # 09:00 之后任何一班发现今天还没发过，就发。状态存 Sheet 的 opps_state 页，
            # 跨机器可用，不依赖本机文件。
            try:
                from funding_lowzone import run as run_funding
                from opps_writer import last_digest_date, mark_digest_sent

                bj_now = datetime.now(timezone.utc) + timedelta(hours=8)
                bj_day = bj_now.strftime("%Y-%m-%d")
                force = os.getenv("OPPS_DIGEST", "0").strip() == "1"  # 手动触发可强发
                last_sent = last_digest_date()

                if last_sent is None:
                    # 状态读不到：退回保守逻辑（只信 workflow 注入），
                    # 否则 Sheet 故障时每 2 小时刷一条日报。
                    due = force
                    logger.warning("[opps] 日报状态读取失败，本轮只按 OPPS_DIGEST 判断")
                else:
                    due = bj_now.hour >= 9 and last_sent != bj_day

                notify = due or (force and os.getenv("GITHUB_EVENT_NAME") == "workflow_dispatch")
                n = run_funding(monitor, notify=notify)

                if notify:
                    ok = mark_digest_sent(bj_day)
                    logger.info(f"[opps] 日报已入队或直发（{bj_day}），状态写入{'成功' if ok else '失败'}")
                else:
                    logger.info(
                        f"[opps] 不发日报：北京 {bj_now:%H:%M}，"
                        f"上次发送 {last_sent or '无记录'}"
                    )
                logger.info(
                    f"[opps] 负费率观察完成，记录 {n} 个"
                    f"（{'日报轮' if notify else '仅记录'}）"
                )
            except Exception as e:
                logger.error(f"[opps] 负费率观察失败 {type(e).__name__}: {e}", exc_info=True)
                raise
            if squeeze_failed:
                raise RuntimeError('squeeze scan or delivery failed')
            return

        # 报告模式：全指标扫描 >$10M 池子

        # ---- 幂等闸：距上次成功推送不足 REPORT_MIN_GAP_MINUTES 就整轮跳过 ----
        # GitHub schedule 会丢班（实测交付约 3.7/12），外部定时器（Cloudflare Worker）
        # 会额外 dispatch 兜底；两边撞车时若不加闸，会同一时段推两条，
        # 账本的「扫描确认次数」也会重复 +1。
        # 放在扫描之前：跳过时省掉 600s 扫描预算，也不污染账本。
        # FORCE_REPORT=1 可强制跑（手动排查用）。
        # 状态用 Unix 时间戳而非本地时间：跨时区、跨机器一致（设备无关原则）。
        try:
            from opps_writer import last_report_ts, mark_report_sent
        except Exception as e:  # noqa: BLE001
            last_report_ts = mark_report_sent = None
            logger.warning(f"[report] 幂等状态模块不可用，本轮不设闸: {type(e).__name__}: {e}")

        if last_report_ts and os.getenv("FORCE_REPORT", "").strip() != "1":
            try:
                last_ts = last_report_ts()
                if last_ts is None:
                    logger.warning("[report] 读上次推送时间失败，本轮照跑（宁可重复，不漏推）")
                elif last_ts > 0:
                    gap_min = (time.time() - last_ts) / 60.0
                    if gap_min < monitor.REPORT_MIN_GAP_MINUTES:
                        logger.info(
                            f"[report] 距上次推送 {gap_min:.0f} 分钟 < "
                            f"{monitor.REPORT_MIN_GAP_MINUTES} 分钟，本轮整轮跳过"
                            f"（判定为重复触发；强制跑请设 FORCE_REPORT=1）"
                        )
                        return
            except Exception as e:  # noqa: BLE001
                logger.warning(f"[report] 幂等闸异常，本轮照跑: {type(e).__name__}: {e}")

        # 先「只读」一遍账本，拿到①今天已记到的确认次数 ②昨天在榜的币，
        # 供低位区打重复标注（⭐新 / 📌续 / 🔁×N）。推送在前、落表在后，
        # 所以推送时得先看现状再推算。读失败只是没标注，不影响扫描与推送。
        ledger_state = None
        try:
            from ledger_writer import read_marks
            _, today_counts, prev_syms = read_marks()
            ledger_state = (today_counts, prev_syms)
            logger.info(f"[ledger] 标注用状态：今日已记录 {len(today_counts)} 个，"
                        f"昨日在榜 {len(prev_syms)} 个")
        except Exception as e:
            logger.warning(f"[ledger] 读账本失败，本次不打重复标注: {type(e).__name__}: {e}")

        scan_result = monitor.scan_and_collect(threshold=10_000_000, ledger_state=ledger_state)
        monitor.send_telegram(scan_result['message'])
        logger.info("OI 报告已入队或直发成功")

        # 只有推送成功才记时刻。推送抛异常时走不到这里 → 不记录 → 下一班能补推。
        try:
            if mark_report_sent:
                mark_report_sent(time.time())
        except Exception as e:  # noqa: BLE001
            logger.warning(f"[report] 记录推送时刻失败: {type(e).__name__}: {e}")

        # ★ 把「低位区」信号追加写入 Google Sheet 账本。
        #   只写前 10 列 + X「扫描确认次数」+ Y「DD(距1年高点%)」+ Z「价位分位%」，
        #   结果列（24h/48h/7d）留空，由云端每日回填任务补。
        #   整段包在 try 里：写表失败绝不影响 Telegram 报告。
        try:
            from ledger_writer import write_low_zone
            n_rows, detail = write_low_zone(
                scan_result.get('low_zone_rows'),
                all_metrics=scan_result.get('all_metrics'),
            )
            logger.info(f"[ledger] {detail}")
        except Exception as e:
            logger.error(f"[ledger] 写入失败 {type(e).__name__}: {e}")


    except Exception as e:
        logger.error(f"执行出错: {e}", exc_info=True)
        raise

if __name__ == "__main__":
    main()
