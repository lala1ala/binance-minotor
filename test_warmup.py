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
