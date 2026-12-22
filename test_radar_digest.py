"""No live database, credentials, API or Telegram required."""
import copy
import importlib
import sys
import types
import unittest
from unittest.mock import Mock, patch

import radar_digest as rd


class Store:
    def __init__(self):
        self.records = {}

    def collection(self, key):
        return self

    def transaction(self):
        return self

    def set(self, ref, values, merge=False):
        ref.set(values, merge=merge)

    def update(self, ref, values):
        ref.set(values, merge=True)

    def document(self, key):
        data = self.records.setdefault(key, {})
        class Ref:
            def get(self, **kwargs):
                return types.SimpleNamespace(to_dict=lambda:copy.deepcopy(data))
            def set(self, values, merge=False):
                for k,v in values.items():
                    if k=='events':
                        data.setdefault(k,{}).update(v)
                    else:
                        data[k]=v
        return Ref()


class Tests(unittest.TestCase):
    def setUp(self):
        self.db = Store()
        self.t = rd.datetime(2026,12,21,10,tzinfo=rd.BJ)
        self.raw = '🟢 **【OI 温和累积】**\n• `TESTUSDT`: OI累计+4%'
        self.http = Mock()
        self.http.post.return_value.status_code=200
        self.http.post.return_value.json.return_value={'ok':True}
        admin = types.SimpleNamespace(credentials=Mock(),
                    firestore=types.SimpleNamespace(transactional=lambda f:f))
        modules = patch.dict(sys.modules, {'requests':self.http,'firebase_admin':admin,
                            'tradfi_filter':Mock(), 'opps_writer':Mock()})
        modules.start()
        self.addCleanup(modules.stop)
        self.main = importlib.import_module('main')
        self.monitor = self.main.OIMonitor('fake','channel')
        self.c = rd.Channel(self.monitor,self.db)
        self.monitor.channel=self.c

    def put(self,text):
        with patch.object(rd,'now_bj',return_value=self.t-rd.timedelta(minutes=5)):
            self.monitor.send_telegram(text)

    def test_midnight(self):
        self.assertEqual(rd.end_at(self.t+rd.timedelta(hours=14)),self.t+rd.timedelta(days=1))
        self.assertEqual(rd.end_at(self.t),self.t)
        self.assertEqual(rd.end_at(self.t+rd.timedelta(seconds=1)),self.t+rd.timedelta(hours=12))

    def test_coalesce(self):
        self.put(self.raw)
        self.put(self.raw)
        self.c.flush(self.t-rd.timedelta(seconds=1))
        self.http.post.assert_not_called()
        self.c.flush(self.t)
        self.c.flush(self.t+rd.timedelta(hours=2))
        self.http.post.assert_called_once()
        self.assertIn('2 行 · 1 个币',self.http.post.call_args.kwargs['json']['text'])

    def test_retry_after_telegram_rejection(self):
        self.put(self.raw)
        self.http.post.return_value.json.return_value={'ok':False}
        with self.assertRaises(RuntimeError):
            self.c.flush(self.t)
        self.http.post.return_value.json.return_value={'ok':True}
        self.c.flush(self.t)
        self.assertEqual(self.http.post.call_count,2)
        self.assertTrue(self.c.ref(self.t).get().to_dict()['sent'])

    def test_competing_job(self):
        self.put(self.raw)
        self.c.ref(self.t).set({'lease':self.t.timestamp()+600},merge=True)
        self.c.flush(self.t)
        self.http.post.assert_not_called()
        self.c.flush(self.t+rd.timedelta(minutes=11))
        self.http.post.assert_called_once()

    def test_fallback(self):
        with patch.object(self.c,'ref',side_effect=ConnectionError):
            self.put(self.raw)
        self.http.post.assert_called_once()

    def test_urgent(self):
        self.put('💥 **小市值爆空候选（首次命中）**\n• `TEST`: 3')
        self.http.post.assert_called_once()

    def test_bad_scan_not_success(self):
        with self.assertRaises(RuntimeError):
            self.put('⚠️ 扫描失败: 币安API连接错误')
        self.http.post.assert_not_called()
        self.c.flush(self.t)
        self.assertIn('失败 1 次',self.http.post.call_args.kwargs['json']['text'])

    def test_cross(self):
        first=[dict(text='📈 2h OI 爆增榜\n• TESTUSDT: +2%',ts=1)]
        second=[dict(text='☢️ 极端费率\n• TESTUSDT (负): -1%',ts=2)]
        self.assertFalse(rd.summary(second)['symbols'])
        self.assertEqual(rd.summary(second,first)['symbols'],['TEST'])
        self.assertEqual(rd.summary(second,watch=['TEST'])['symbols'],['TEST'])

    def test_retry_only_missing(self):
        m=self.monitor
        ticks=[dict(symbol=s,quoteVolume=2e7,lastPrice='5',priceChangePercent='1') for s in ['AAUSDT','BBUSDT']]
        m.tradfi_exclusions=lambda:set()
        m.request_with_retry=Mock(side_effect=[ticks,[dict(symbol=t['symbol'],lastFundingRate='0.01') for t in ticks]])
        calls=[]
        def fetch(s, *, include_ls):
            self.assertFalse(include_ls)
            calls.append(s)
            if s=='BBUSDT' and calls.count(s)==1:
                return (0,0,0,1)
            return (1,2,3,1.3)
        m.get_real_oi_growth=fetch
        m.get_ls_ratio=Mock(return_value=1.3)
        m.enrich_positions=Mock(return_value={})
        result=m.scan_and_collect()
        self.assertEqual(calls.count('AAUSDT'),1)
        self.assertEqual(calls.count('BBUSDT'),2)
        self.assertIn('2/2', result['message'])
        self.assertEqual(len(rd.parse(result['message'])),6)

    def test_incomplete_oi(self):
        self.monitor.request_with_retry=Mock(side_effect=[{'openInterest':1},[{'sumOpenInterest':2}]*3])
        self.assertIsNone(self.monitor._collect_one({'symbol':'AAUSDT'}, {'lastFundingRate':1}))

    def test_funding_failure(self):
        mod=importlib.import_module('funding_lowzone')
        with patch.object(mod,'scan',return_value=([],0)):
            with self.assertRaises(RuntimeError):
                mod.run(self.monitor,notify=True)

    def test_chunks(self):
        self.assertTrue(all(len(s.encode('utf-16-le'))<=7000 for s in rd.chunks('📡'*5100)))

    def test_short_report_has_all_details(self):
        a = '📈 2h OI 爆增榜\n• TESTUSDT: OI:+12%\n• SECONDUSDT: OI:+2%\n☢️ 极端费率\n• TESTUSDT (正): 0.198%'
        s = rd.summary([dict(text=a,ts=1)])
        self.assertEqual(s['symbols'],['TEST'])
        msg = rd.format_summary(self.t,s)
        for token in ('SECOND','+12%','+2%','0.198%'):
            self.assertIn(token,msg)
        self.assertNotIn(rd.FOLD,msg)

    def test_long_report_names_and_detail(self):
        a = '📈 2h OI 爆增榜\n'+'\n'.join(
            f'• SYM{i}USDT: OI:+{i}% ' + 'x'*90 for i in range(80))
        s = rd.summary([dict(text=a,ts=1)])
        parts = rd.parts_for(rd.format_summary(self.t,s))
        self.assertGreater(len(parts),1)
        for part in parts:
            self.assertLessEqual(rd.units(part),3800)
        all_text = '\n'.join(parts)
        for i in range(80):
            self.assertIn(f'SYM{i}',all_text.split(rd.FOLD)[0])
            self.assertEqual(all_text.count(f'OI:+{i}%'),1)
        rd.post(self.monitor,parts[-1])
        e = self.http.post.call_args.kwargs['json']['entities'][0]
        self.assertEqual(e['type'],'expandable_blockquote')
        self.assertEqual(e['offset']+e['length'],rd.units(parts[-1]))

    def test_short_no_featured(self):
        s=rd.summary([dict(text='📊 数据完整度: 38/111\n📈 2h OI 爆增榜\n• TESTUSDT: +2%',ts=1)])
        self.assertFalse(s['symbols'])
        msg=rd.format_summary(self.t,s)
        self.assertIn('TEST',msg)
        self.assertIn('缺 73',msg)

    def test_no_ls_keeps_oi_and_filters_large_holder_board(self):
        m=self.monitor
        ticks=[dict(symbol=f'T{i}USDT',quoteVolume=2e7,lastPrice='5',priceChangePercent='1') for i in range(12)]
        m.tradfi_exclusions=lambda:set()
        m.request_with_retry=Mock(side_effect=[ticks,[dict(symbol=t['symbol'],lastFundingRate='0') for t in ticks]])
        m.get_real_oi_growth=Mock(return_value=(1,2,1,None))
        m.get_ls_ratio=Mock(return_value=None)
        m.enrich_positions=Mock(return_value={})
        result=m.scan_and_collect()
        self.assertEqual(m.get_ls_ratio.call_count,5)
        self.assertEqual(len(result['all_metrics']),12)
        self.assertIn('LS缺失 5',result['message'])
        self.assertIn('LS:缺失',result['message'])
        self.assertEqual({r[1] for r in rd.parse(result['message'])},{'2h OI'})
        self.assertIn('LS缺失 5',rd.summary([dict(text=result['message'],ts=1)])['quality'][0])

    def test_retry_has_separate_budget(self):
        m=self.monitor
        m.SCAN_BUDGET_SECONDS=1
        ticks=[dict(symbol='TESTUSDT',quoteVolume=2e7,lastPrice='5',priceChangePercent='1')]
        m.tradfi_exclusions=lambda:set()
        m.request_with_retry=Mock(side_effect=[ticks,[dict(symbol='TESTUSDT',lastFundingRate='0')]])
        m._run_concurrent=Mock(return_value={})
        result=m.scan_and_collect()
        self.assertEqual(m._run_concurrent.call_count,2)
        self.assertIn('扫描失败',result['message'])

    def test_unavailable_light_oi_not_a_success(self):
        self.monitor.get_light_oi=Mock(return_value=0)
        self.assertIsNone(self.monitor._light_one(dict(symbol='AAUSDT',lastPrice='2',priceChangePercent='0'),None))

    def test_market_entry_recovers(self):
        ticker = [{'symbol':'AAUSDT'}]
        self.monitor.request_with_retry = Mock(side_effect=[None,ticker])
        with patch.object(self.main.time,'sleep'):
            self.assertEqual(self.monitor.market_list('ticker/24hr'),ticker)
        self.assertEqual(self.monitor.request_with_retry.call_count,2)

    def test_optional_enrichment_cannot_block(self):
        from test_warmup import history
        tracker = self.main.WarmupTracker(self.db)
        self.monitor.enrich_positions=Mock(side_effect=TimeoutError)
        found=tracker.detect_oi_sustained_growth(history())
        self.assertEqual(1,len(found))
        data=tracker.enrich_candidates(self.monitor,found)
        self.assertIn('X',tracker.format_oi_sustained_growth_message(data))
        self.assertIsNone(data[0]['oi_pos'])

    def test_calendar_data_without_completed_enrichment(self):
        from test_warmup import history
        self.db.document('daily_snapshots').set({'snapshots':history()})
        end=rd.datetime(2026,12,5,22,tzinfo=rd.BJ)
        self.c.flush(end,scheduled=True)
        self.c.flush(end,scheduled=True)
        self.http.post.assert_called_once()
        msg=self.http.post.call_args.kwargs['json']['text']
        self.assertIn('三日齐全 1',msg)
        self.assertIn('主扫描 未收到',msg)

    def test_grouped_report(self):
        rows = '📈 2h OI 爆增榜\n• TESTUSDT: +9%\n• SECONDUSDT: +6%\n☢️ 极端费率\n• TESTUSDT (正): 0.123%'
        stats = rd.summary([dict(text=rows,ts=1)])
        msg = rd.format_summary(self.t, stats)
        self.assertEqual(msg.count('OI 增幅榜'),1)
        self.assertEqual(msg.count('TESTUSDT'),2)
        self.assertEqual(msg.count('00:00'),0)
        self.assertEqual(msg.count('08:00'),2)
