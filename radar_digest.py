"""Radar channel digest. Input is the complete formatted message before splitting."""
import logging
import os
import re
from warmup_check import observation
from collections import defaultdict
from datetime import datetime, timezone, timedelta

BJ = timezone(timedelta(hours=8))
LOG = logging.getLogger(__name__)
BOARDS = {
    "低位区·OI日级累积": "低位OI", "横盘 + 大户多": "横盘大户多",
    "2h OI 爆增榜": "2h OI", "极端费率": "极端费率",
    "【底部启动】": "底部启动", "【OI 温和累积】": "温和累积",
    "【OI 增 · 价格微跌】": "增仓微跌", "【超跌区间】": "超跌",
    "【风险标记】": "冲高", "负费率低位 · 每日观察": "负费率低位",
    "小市值爆空候选": "爆空首次",
}

def parse(raw):
    rows = []
    group = None
    for line in raw.replace('**','').replace('`','').splitlines():
        line = line.strip()
        match = re.match(r'^(?:•|\d+\.)\s+([^\s:：]+)', line)
        if not match:
            group = next((v for k,v in BOARDS.items() if k in line), group)
            continue
        if not group or '暂无匹配' in line:
            continue
        name = match[1].removesuffix('USDT').upper()
        if not name or not re.fullmatch(r'\w+', name):
            raise ValueError('unrecognized symbol')
        fresh = '⭐新' in line or '🆕' in line or group == '爆空首次'
        rows.append((name, group, fresh, line[match.end():].lstrip(':： ')))
    return rows

def end_at(t):
    t = t.astimezone(BJ)
    morning = t.replace(hour=10, minute=0, second=0, microsecond=0)
    evening = morning + timedelta(hours=12)
    return morning if t <= morning else evening if t <= evening else morning+timedelta(days=1)

def summary(events, previous=(), watch=()):
    prior = defaultdict(set)
    for event in previous:
        for s,b,_,_ in parse(event['text']):
            prior[s].add(b)
    groups = defaultdict(list)
    quality, failures, total = [], 0, 0
    warnings = []
    funding_seen = False
    for event in sorted(events, key=lambda e:e['ts']):
        text = event['text']
        tm = datetime.fromtimestamp(event['ts'],BJ).strftime('%H:%M')
        if '扫描失败' in text or '负费率合约取数失败' in text:
            failures += 1
            cause = next((label for label in ('资金费率API','币安API','升温','负费率合约') if label in text), '扫描')
            warnings.append(f'{tm} {cause}失败')
        if '负费率低位 · 每日观察' in text:
            funding_seen = True
        m = re.search(r'数据完整度[:：]\s*(\d+/\d+)', text)
        if m:
            got, expected = map(int, m[1].split('/'))
            note = f'（缺 {expected-got}）' if got < expected else ''
            ls = re.search(r'LS缺失 (\d+)', text)
            if ls:
                note += ' LS缺失 '+ls[1]
            quality.append(tm+' '+m[1]+note)
        for s,b,new,detail in parse(text):
            groups[s].append((b,new,detail,tm))
            total += 1
    focus, other = [], []
    for symbol, entries in groups.items():
        now = dict.fromkeys(e[0] for e in entries)
        added = set(now) - prior[symbol]
        cross = added and len(prior[symbol] | set(now)) > 1
        fresh = any(e[1] for e in entries)
        warm = bool({'温和累积','底部启动'} & set(now))
        labels = list(now)
        earlier = sorted(prior[symbol]-set(now))
        prefix = '自选 ' if symbol in watch else '新 ' if fresh else ''
        line = f"• {prefix}{symbol}　"+' / '.join(labels)
        if earlier:
            line += "（早报 " + " / ".join(earlier) + "）"
        # Preserve every observation, including multiple times on one board.
        for board, _, detail, tm in entries:
            line += f"\n   {tm} {board}　{detail}"
        if symbol in watch or cross or fresh or warm:
            focus.append((symbol not in watch, not warm, not fresh, symbol, line))
        else:
            other.append((symbol,line))
    focus.sort()
    return dict(total=total, count=len(groups), symbols=[x[3] for x in focus],
                lines=[x[4] for x in focus], quality=quality, failures=failures,
                warnings=warnings, funding_seen=funding_seen, other=other, records=dict(groups),
                watched=[s for s in groups if s in watch])


FOLD = '📂 全部明细（点开查看）'


SECTIONS = {
    '底部启动':'🟢 长窗口 · OI 低位启动',
    '温和累积':'🟢 长窗口 · OI 增，首尾价涨 0~5%',
    '低位OI':'🟢 低位 OI · 24h',
    '增仓微跌':'⚪ 长窗口 · OI 增，价微跌',
    '横盘大户多':'🔵 横盘 · 大户多空比偏高',
    '负费率低位':'🟣 持续负费率 · 价格低位',
    '爆空首次':'💥 小市值首次命中',
    '2h OI':'📈 OI 增幅榜 · 2h',
    '极端费率':'🟠 极端费率',
    '冲高':'🔴 长窗口 · 价格已冲高',
    '超跌':'💎 长窗口 · 超跌',
}


def by_board(stats):
    boards = defaultdict(list)
    for sym, entries in stats['records'].items():
        for board, fresh, detail, tm in entries:
            boards[board].append((tm,sym,detail))
    lines = []
    for board, title in SECTIONS.items():
        entries = boards.pop(board, [])
        if not entries:
            continue
        times = {t for t,_,_ in entries}
        label = ' · '+min(times) if len(times)==1 else ''
        lines += ['', f"{title}（{len(entries)}）{label}"]
        for tm, sym, detail in entries:
            when = '' if len(times)==1 else tm+' '
            lines.append(f'• {when}{sym}USDT　{detail}')
    if boards or sum(s.startswith('• ') for s in lines) != stats['total']:
        # Never lose a row when the scanner gains a board before its title is mapped.
        return stats['lines'] + [v for _,v in stats['other']]
    return lines


def format_summary(end, stats):
    name = '早报' if end.hour == 10 else '晚报'
    header = [f"📡 Radar {end:%m-%d} {name} · 北京时间 {end:%H:%M} 截止"]
    if stats.get('observation'):
        header += ['',stats['observation'],'']
    header.append('主扫描 '+('，'.join(stats['quality']) or '未收到')+f" · 失败 {stats['failures']} 次")
    if stats['warnings']:
        header.append('⚠️ '+'，'.join(stats['warnings']))
    if not stats['quality'] or stats['failures'] or any('缺' in q for q in stats['quality']):
        header.append('⚠️ 数据不全，未列出不代表没有信号。')
    if end.hour == 10 and not stats['funding_seen']:
        header.append('负费率日报未入本期，晚到记录归入下一期。')
    header.append(f"其余榜单共 {stats['total']} 行 · {stats['count']} 个币" if stats.get('observation')
                  else f"收录 {stats['total']} 行 · {stats['count']} 个币")
    lines = by_board(stats)
    if stats['total'] > 20:
        leading = [s for s in stats['symbols'] if any(
            b in ('底部启动','温和累积','低位OI','爆空首次') or new
            for b,new,_,_ in stats['records'][s])]
        # Only new/longer-window observations and the watchlist go above the fold.
        front = list(dict.fromkeys(list(stats.get('watched',())) + leading))
        index = [s for s in stats['records'] if s not in front]
        head = ['']
        if front:
            head.append('优先查看　'+' · '.join(front))
        if index:
            head.append('其他上榜　'+' · '.join(index))
        lines = head + ['', FOLD] + (lines[1:] if lines and not lines[0] else lines)
    elif not lines:
        lines = ['本期没有收到可列出的榜单记录。']
    return '\n'.join(header+lines)


def units(text):
    return len(text.encode('utf-16-le')) // 2


def parts_for(text):
    if '\n'+FOLD+'\n' not in text:
        return list(chunks(text))
    intro, body = text.split('\n'+FOLD+'\n',1)
    result = list(chunks(intro))
    for block in chunks(body, 3250):
        section = FOLD+'\n'+block
        if len(result) == 1 and units(result[-1]+'\n'+section) <= 3800:
            result[-1] += '\n'+section
        else:
            result.append(section)
    return result


def chunks(text, limit=3500):
    buf = ''
    for line in text.splitlines(keepends=True):
        if buf and len((buf+line).encode('utf-16-le'))//2 > limit:
            yield buf.rstrip()
            buf = ''
        while len(line.encode('utf-16-le'))//2 > limit:
            yield line[:limit//2]
            line = line[limit//2:]
        buf += line
    if buf.strip():
        yield buf.rstrip()

def post(monitor, text):
    import requests
    try:
        url = f'https://api.telegram.org/bot{monitor.bot_token}/sendMessage'
        payload = {'chat_id':monitor.chat_id, 'text':text}
        if FOLD+'\n' in text:
            start = text.index(FOLD+'\n') + len(FOLD)+1
            payload['entities'] = [{'type':'expandable_blockquote',
                'offset':units(text[:start]), 'length':units(text[start:])}]
        response = requests.post(url, json=payload, timeout=20)
        if response.status_code == 400 and 'entities' in payload:
            response = requests.post(url, json={'chat_id':monitor.chat_id,
                'text':text.replace(FOLD,'📂 全部明细')}, timeout=20)
        ok = response.status_code == 200 and response.json().get('ok') is True
    except Exception:
        raise RuntimeError('Telegram delivery not confirmed') from None
    if not ok:
        raise RuntimeError('Telegram rejected message')
    return response.json().get('result',{}).get('message_id')

def now_bj():
    return datetime.now(BJ)

class Channel:
    def __init__(self, monitor, db):
        self.monitor = monitor
        self.db = db
        self.store = db.collection('radar_digest_v1')
        self.watch = {s.upper().removesuffix('USDT') for s in
                      re.split(r'[,，\s]+',os.getenv('RADAR_WATCH','')) if s}
        self.key = str(monitor.chat_id)

    def ref(self, end):
        return self.store.document(f'{self.key}_{end:%Y%m%d_%H}')

    def accept(self, raw):
        now = now_bj()
        failure = '扫描失败' in raw or '负费率合约取数失败' in raw
        instant = '小市值爆空候选' in raw
        try:
            rows = parse(raw)
            if not rows and not failure and not any(k in raw for k in ('真实持仓扫描','负费率低位 · 每日观察')):
                raise ValueError('unknown report format')
            # Map fields allow merge writes by independent Actions jobs.
            import uuid
            self.ref(end_at(now)).set({'events':{'r'+uuid.uuid4().hex:{
                'ts':now.timestamp(),'text':raw}}},merge=True)
        except Exception as exc:
            LOG.warning("Digest storage unavailable (%s), direct delivery",type(exc).__name__)
            instant = True
        if instant:
            for part in chunks(raw.replace('**','').replace('`','')):
                post(self.monitor,part)
        if failure:
            raise RuntimeError('Radar scan failed; do not advance success marker')

    def flush(self,now,scheduled=False):
        # The newest closed window and up to 48h of unsent windows.
        latest = end_at(now+timedelta(microseconds=1))-timedelta(hours=12)
        for offset in (3,2,1,0):
            end = latest-timedelta(hours=12*offset)
            self._deliver(end,now,allow_empty=scheduled and offset==0)

    def daily_evidence(self, end):
        # Independent of the optional enrichment job. Old snapshots without a
        # timestamp are only eligible for the evening window.
        try:
            doc = self.db.collection('oi_warmup_tracker').document('daily_snapshots').get()
            snapshots = (doc.to_dict() or {}).get('snapshots',[])
            today = next((r for r in snapshots if r['date']==end.date().isoformat()),{})
            if end.hour == 10 and not today.get('captured'):
                return '⚪ 今日升温快照尚未确认，晚报再核对。'
            return observation(snapshots, end)
        except Exception as exc:
            LOG.warning("Daily observation unavailable: %s", type(exc).__name__)
            return '⚪ 升温快照读取失败，无法判定。'

    def _deliver(self,end,now,allow_empty=False):
        from firebase_admin import firestore
        import uuid
        ref = self.ref(end)
        owner = uuid.uuid4().hex
        @firestore.transactional
        def claim(tx):
            data = ref.get(transaction=tx).to_dict() or {}
            if (not data.get('events') and not data.get('parts') and not allow_empty) or data.get('sent') or data.get('lease',0)>now.timestamp():
                return None
            lease = {'lease':now.timestamp()+600,'owner':owner}
            if not data:
                tx.set(ref,lease,merge=True)
            else:
                tx.update(ref,lease)
            data.setdefault('events',{})
            return data
        data = claim(self.db.transaction())
        if not data:
            return
        @firestore.transactional
        def update(tx,values):
            record = ref.get(transaction=tx).to_dict() or {}
            if record.get('owner')!=owner:
                raise RuntimeError('digest claim expired')
            tx.update(ref,values)
        try:
            previous = {}
            if end.hour == 22:
                previous = self.ref(end-timedelta(hours=12)).get().to_dict() or {}
            stats = summary(data['events'].values(), previous.get('events',{}).values(), self.watch)
            if 'parts' not in data:
                stats['observation'] = self.daily_evidence(end)
            parts = data.get('parts') or parts_for(format_summary(end,stats))
            if 'parts' not in data:
                update(self.db.transaction(),{'parts':parts})
            for i,part in enumerate(parts):
                if i < data.get('done',0):
                    continue
                post(self.monitor,part)
                update(self.db.transaction(),{'done':i+1})
            update(self.db.transaction(),{'sent':True,'lease':0})
        except Exception:
            update(self.db.transaction(),{'lease':0})
            raise
