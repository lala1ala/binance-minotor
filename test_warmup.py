from datetime import date, timedelta
import unittest
from warmup_check import compare, usable


def history():
    return [dict(date=f'2026-12-{day:02d}',data={'X':dict(price=100+day,oi=100+day)})
            for day in range(1,6)]


class Timeline(unittest.TestCase):
    def test_calendar_gap(self):
        rows=history()
        del rows[-2]
        a, active=compare(rows,date(2026,12,5))
        self.assertEqual(a['observed3'],0)
        self.assertFalse(active)

    def test_zero_price_or_oi(self):
        self.assertFalse(usable({'oi':0,'price':3}))
        self.assertFalse(usable({'oi':4,'price':float('nan')}))
        self.assertFalse(usable({'oi':3}))

    def test_not_onset_if_already_growing(self):
        a,active=compare(history(),date(2026,12,5))
        self.assertEqual(active,{'X'})
        self.assertEqual(a['onset'],0)

    def test_choppy_rebound(self):
        rows=history()
        rows[-2]['data']['X']['price']=145
        a,active=compare(rows,date(2026,12,5))
        self.assertEqual(a['gentle'],1)
        self.assertFalse(active)

    def test_top25_is_separate_from_rising(self):
        rows=history()
        for row in rows:
            row['data'].update({str(i):dict(oi=1000+i,price=100) for i in range(25)})
        a,active=compare(rows,date(2026,12,5))
        self.assertEqual(a['top3of5'],0)
        self.assertEqual(active,{'X'})

    def test_genuine_third_day(self):
        from warmup_check import observation
        from datetime import datetime,timezone
        rows=history()
        rows[1]['data']['X']['oi']=105
        rows[-1]['expected']=2
        end=datetime(2026,12,5,22,tzinfo=timezone.utc)
        text=observation(rows,end)
        self.assertIn('第3个观测日',text)
        self.assertIn('今日有效 1/2',text)
        rows[-1]['captured']=end.timestamp()+1
        self.assertIn('无法判定',observation(rows,end))
