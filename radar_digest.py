"""Radar channel digest. Input is the complete formatted message before splitting."""
import logging
import os
import re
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
    for event in sorted(events, key=lambda e:e['ts']):
        text = event['text']
        tm = datetime.fromtimestamp(event['ts'],BJ).strftime('%H:%M')
        if '扫描失败' in text or '负费率合约取数失败' in text:
            failures += 1
        m = re.search(r'数据完整度[:：]\s*(\d+/\d+)', text)
        if m:
            quality.append(tm+' '+m[1])
        for s,b,new,detail in parse(text):
            groups[s].append((b,new,detail,tm))
            total += 1
    focus = []
    for symbol, entries in groups.items():
        now = dict.fromkeys(e[0] for e in entries)
        added = set(now) - prior[symbol]
        cross = added and len(prior[symbol] | set(now)) > 1
        fresh = any(e[1] for e in entries)
        warm = bool({'温和累积','底部启动'} & set(now))
        if not (symbol in watch or cross or fresh or warm):
            continue
        labels = sorted(prior[symbol]-set(now))+list(now)
        prefix = '自选 ' if symbol in watch else '新 ' if fresh else ''
        line = f"• {prefix}{symbol}　"+' / '.join(labels)
        selected = next((e for e in reversed(entries) if e[0] in ('温和累积','底部启动')), entries[-1])
        if selected[2]:
            line += f"\n   {selected[3]} {selected[0]}　{selected[2]}"
        focus.append((symbol not in watch, not warm, not fresh, symbol, line))
    return dict(total=total, count=len(groups), symbols=[x[3] for x in sorted(focus)],
                lines=[x[4] for x in sorted(focus)], quality=quality, failures=failures)

def format_summary(end, stats):
    name = '早报' if end.hour == 10 else '晚报'
    header = [f"📡 Radar {end:%m-%d} {name} · 北京时间 {end:%H:%M} 截止",
              f"可见 {stats['total']} 行 · {stats['count']} 个币 · 重点 {len(stats['symbols'])} 项",
              '主扫描 '+('，'.join(stats['quality']) or '未收到')+f" · 失败 {stats['failures']} 次",
              '按当日榜名合并，未见不代表退出。']
    lines = stats['lines'] or ['本时段无符合首页规则的可见记录。']
    return '\n'.join(header+['']+lines)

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
        response = requests.post(
            f'https://api.telegram.org/bot{monitor.bot_token}/sendMessage',
            json={'chat_id':monitor.chat_id,'text':text}, timeout=20)
        ok = response.status_code == 200 and response.json().get('ok') is True
    except Exception:
        raise RuntimeError('Telegram delivery not confirmed') from None
    if not ok:
        raise RuntimeError('Telegram rejected message')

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

    def flush(self,now):
        # The newest closed window and up to 48h of unsent windows.
        latest = end_at(now+timedelta(microseconds=1))-timedelta(hours=12)
        for offset in (3,2,1,0):
            end = latest-timedelta(hours=12*offset)
            self._deliver(end,now)

    def _deliver(self,end,now):
        from firebase_admin import firestore
        import uuid
        ref = self.ref(end)
        owner = uuid.uuid4().hex
        @firestore.transactional
        def claim(tx):
            data = ref.get(transaction=tx).to_dict() or {}
            if not data.get('events') or data.get('sent') or data.get('lease',0)>now.timestamp():
                return None
            tx.update(ref,{'lease':now.timestamp()+600,'owner':owner})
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
            parts = data.get('parts') or list(chunks(format_summary(end,stats)))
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
