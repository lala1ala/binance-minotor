"""Compare daily observation rules. No trading decisions or external writes."""
from datetime import date, timedelta
import math


def usable(row):
    if not isinstance(row, dict):
        return False
    return all(type(row.get(k)) in (float, int) and math.isfinite(row[k]) and row[k] > 0
               for k in ('oi', 'price'))


def calendar(snapshots, end, days):
    index = {x['date']: x['data'] for x in snapshots}
    return [index.get((end - timedelta(days=i)).isoformat(), {})
            for i in reversed(range(days))]


def compare(snapshots, end):
    """Count observed sets only. Missing markets can change Top25 ranks."""
    last5 = calendar(snapshots, end, 5)
    days = [{s: p for s, p in row.items() if usable(p)} for row in last5]
    ranks = [set(sorted(d, key=lambda s: (-d[s]['oi']*d[s]['price'], s))[:25]) for d in days]
    full = set.intersection(*(set(d) for d in days))
    top = {s for s in full if sum(s in v for v in ranks) >= 3
           and days[-1][s]['oi'] > days[0][s]['oi']}
    recent = days[-3:]
    present = set.intersection(*(set(d) for d in recent))
    growing = {s for s in present if recent[0][s]['oi'] < recent[1][s]['oi'] < recent[2][s]['oi']}
    gentle = {s for s in growing if 1 < recent[-1][s]['price']/recent[0][s]['price'] <= 1.05}
    not_chased = {s for s in gentle if
                   max(d[s]['price'] for d in recent)/min(d[s]['price'] for d in recent) <= 1.05}
    first = {s for s in not_chased if s in days[-4] and days[-4][s]['oi'] >= days[-3][s]['oi']}
    return dict(last5_sizes=[len(d) for d in last5], valid5=[len(d) for d in days],
                observed5=len(full), observed3=len(present), rising=len(growing),
                gentle=len(gentle), tight=len(not_chased), onset=len(first),
                top3of5=len(top) if min(map(len,days))>=25 else None,
                both=len(top & not_chased) if min(map(len,days))>=25 else None), not_chased


def audit(snapshots, detect):
    """Only non-identifying coverage and signal counts go to job logs."""
    end = date.fromisoformat(snapshots[-1]['date'])
    stats, sample = compare(snapshots, end)
    old = detect(snapshots)
    mild = {item['symbol'] for item in old if item['kind']=='mild'}
    stats.update(asof=end.isoformat(), stored=len(snapshots),
                 days_in_last30=sum(bool(d) for d in calendar(snapshots,end,30)),
                 legacy=len(old), mild=len(mild), overlap=len(mild & sample),
                 wide=sum(item['kind']=='mild' and item['price_range']>5 for item in old))
    return stats


def observation(snapshots, end):
    """A separate diagnostic. Never infer an exit, or a day of growth across a gap."""
    target = next((s for s in snapshots if s['date'] == end.date().isoformat()), None)
    if target is None or target.get('captured', 0) > end.timestamp():
        return '⚪ 多日升温 · 截止时缺当日快照，无法判定。'
    stats, names = compare(snapshots, end.date())
    n = stats['valid5'][-1]
    universe = target.get('expected') or stats['last5_sizes'][-1]
    lines = [f"🔎 近3个自然日 · 观察用｜今日有效 {n}/{universe}"]
    if not stats['observed3']:
        return '\n'.join(lines+['三天没有共同有效样本，无法判定。'])
    lines.append(f"三日齐全 {stats['observed3']} → OI逐日增 {stats['rising']} → 价涨(0,5%] {stats['gentle']} → 振幅≤5% {len(names)}")
    if n < universe:
        lines.append(f"⚠️ 今日缺 {universe-n} 个有效样本，仅看已覆盖部分。")
    days = calendar(snapshots, end.date(), 4)
    def is_start(sym):
        return usable(days[0].get(sym)) and days[0][sym]['oi'] >= days[1][sym]['oi']
    for sym in sorted(names, key=lambda s:(not is_start(s), s)):
        start, last = days[1][sym], days[3][sym]
        label = ('起点未知' if not usable(days[0].get(sym)) else
                 '第3个观测日' if is_start(sym) else '延续')
        change = (last['oi']/start['oi']-1)*100
        price = (last['price']/start['price']-1)*100
        lines.append(f"• {sym} {label}｜OI {change:+.1f}%｜价 {price:+.1f}%｜名义约 ${last['oi']*last['price']/1e6:.2f}M")
    return '\n'.join(lines)
