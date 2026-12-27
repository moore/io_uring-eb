"""Independent checks of event accounting, rate windows and paired effects."""
from copy import deepcopy
import unittest

from adaptive_client import AUTO, AUTO16, FULL, LIMITS, PERIOD_NS, STEPS, check_trace, decide, schedule, suite
from adaptive_report import contrasts, intervals, recovery_ms, summarize_rates, transitions


def fixture():
    test=suite("steady")[4]
    low=dict(live=8,batch=1)
    high=dict(live=32,batch=16)
    # A synthetic generator has two streams and 1000 starts per 20 ms.
    first=dict(end_ns=PERIOD_NS,offered=1000,good=800,sent=1000,writes=1000,
               largest_write=1,live_at_write=8,queue_ns=0,pace=low,next=high)
    last=dict(end_ns=2_020_000_000,offered=1000,good=880,sent=992,writes=62,
              largest_write=16,live_at_write=32,queue_ns=9000,pace=high,next=high)
    client=dict(client_trace=[dict(count=2, windows=[deepcopy(first),deepcopy(last)]) for _ in range(4)],
                peak_live_per_stream=32,largest_write_gets=16,request_writes=4248,partial_writes=0)
    phases=[dict(offered=8000,hits=6500,misses=220,sent=7968,queue_ns=36000,queue_expired=0)]
    return test,dict(client=client,phases=phases)


class AdaptiveClientTests(unittest.TestCase):
    def test_pairs_cover_all_modes_with_the_same_work(self):
        jobs=list(schedule("sustained",5))
        self.assertEqual(len(jobs),40)
        for rep in range(1,6):
            single=[(t,p) for t,p,_,n in jobs if n==rep]
            self.assertEqual({t.case.loads for t,_ in single},{(200000,)*11})
            self.assertEqual({t.server.target for t,_ in single},{0,700})
            self.assertEqual(len({(t.fixed,p.name) for t,p in single}),8)
        self.assertEqual(AUTO.args()[:-2],FULL.args()[:-1])
        self.assertEqual(suite("steady")[-1].server.target,175)

    def test_limits_experiment_changes_only_slots_and_groups(self):
        self.assertEqual(len(list(schedule("limits",5))),40)
        self.assertEqual({(p.live,p.size) for p in LIMITS},
                         {(8,8),(16,8),(16,16),(24,8),(24,16),(32,8),(32,16)})
        for p in LIMITS:
            self.assertEqual((p.total,p.backlog,p.wait,p.switches),(256,16,1000,("--full-refill",)))
        rows=[dict(case="limits200",server="feedback",policy=p.name,rep=1,interval="steady",
                   goodput=p.live*p.size,p99_us=100) for p in LIMITS]
        effects={r["comparison"]:r["delta_on_time_s"] for r in contrasts(rows)}
        self.assertEqual(effects["extra_group_benefit_at_32_vs_16"],(32-16)*(16-8))
        self.assertEqual(effects["live32_minus_24_at_group8"],64)

    def test_decisions_respect_prior_mode_stalls_and_deadline(self):
        test,t=fixture()
        w=t["client"]["client_trace"][0]["windows"][0]
        initial=w["pace"]
        self.assertEqual(decide(AUTO,2000,initial,w,PERIOD_NS),w["next"])
        self.assertEqual(decide(AUTO,500,initial,w,PERIOD_NS),dict(live=12,batch=4))
        self.assertEqual(decide(AUTO,2000,w["next"],dict(w,good=0),PERIOD_NS)["live"],16)
        near=dict(w,offered=360,good=360,sent=360,writes=360)
        self.assertEqual(decide(AUTO,2000,initial,near,PERIOD_NS),initial)
        self.assertEqual(decide(AUTO,2000,w["next"],near,PERIOD_NS)["batch"],4)

    def test_lower_ceiling_changes_one_flag_and_is_audited(self):
        self.assertEqual(len(list(schedule("ceiling",5))),30)
        self.assertEqual(AUTO.args()[:2],["--max-live","32"])
        self.assertEqual(AUTO16.args(),["--max-live","16"]+AUTO.args()[2:])
        test,t=fixture()
        with self.assertRaises(ValueError):
            check_trace(test,AUTO16,t)
        for lane in t["client"]["client_trace"]:
            w,last=lane["windows"]
            w["next"]=last["pace"]=last["next"]=dict(live=16,batch=16)
            last["live_at_write"]=16
        t["client"]["peak_live_per_stream"]=16
        check_trace(test,AUTO16,t)
        self.assertEqual(intervals(dict(case="capsteps")),intervals(dict(case="steps")))

    def test_server_mode_comparison_reuses_the_selected_client(self):
        jobs=list(schedule("server",5))
        self.assertEqual(len(jobs),10)
        for rep in range(1,6):
            pair=[(t,p) for t,p,_,i in jobs if i==rep]
            self.assertEqual({p for t,p in pair},{AUTO16})
            self.assertEqual({t.case.loads for t,p in pair},{(200000,)*31})
            self.assertEqual({t.server.target for t,p in pair},{0,700})
        base=dict(case="server200",policy="auto16",rep=1,interval="steady",p99_us=1550)
        estimate,=contrasts([dict(base,server="feedback",goodput=177000),
                             dict(base,server="fixed",goodput=178000)])
        self.assertEqual(estimate["comparison"],"auto16_feedback_minus_fixed")
        self.assertEqual(estimate["delta_on_time_s"],-1000)

    def test_decisions_and_counts_are_audited(self):
        test,t=fixture()
        check_trace(test,AUTO,t)
        for i,k,v in [(0,"next",dict(live=24,batch=16)),(0,"live_at_write",9),
                      (0,"end_ns",0),(0,"sent",999),(1,"largest_write",17),(1,"good",999),
                      (1,"queue_ns",1),(1,"writes",61),(1,"end_ns",100_000_000)]:
            bad=deepcopy(t)
            bad["client"]["client_trace"][0]["windows"][i][k]=v
            with self.subTest(field=k),self.assertRaises(ValueError):
                check_trace(test,AUTO,bad)
        t["client"]["client_trace"][1]["count"]+=1
        with self.assertRaises(ValueError):
            check_trace(test,AUTO,t)

    def test_recovery_must_be_at_matching_load_and_within_one_second(self):
        ps=[dict(start_ms=i*500,goodput=r*1000,p99_us=80) for i,r in enumerate(STEPS)]
        bins=[dict(start_ms=4000+i*100,ms=100,goodput=60000,p99_us=200) for i in range(12)]
        t=dict(case="steps",phases=ps,bins=bins)
        self.assertEqual(intervals(t)["overload"],[6,7])
        self.assertEqual(recovery_ms(t),200)
        bins[0]["p99_us"]=600
        self.assertEqual(recovery_ms(t),300)
        for row in bins[:9]:
            row["goodput"]=50000
        self.assertIsNone(recovery_ms(t))

    def test_transitions_group_equal_rates_and_keep_the_slowest_generator(self):
        low,high=dict(live=8,batch=1),dict(live=32,batch=16)
        def lane(ms):
            return dict(windows=[dict(end_ns=1_000_000_000,pace=low,next=high),
                                 dict(end_ns=ms*1_000_000,pace=high,next=low)])
        phases=[dict(start_ms=i*500,ms=500,load=r*1000)
                for i,r in enumerate((20,20,300,300,20,20))]
        bins=[dict(start_ms=i,goodput=123,p99_us=50) for i in (1000,2000)]
        t=dict(client=dict(client_trace=[lane(2020),lane(2032)]),phases=phases,bins=bins,
               server=dict(controller={}),case="burst",policy="auto",rep=1)
        up,down=transitions(t)
        self.assertEqual((up["last_change_ms"],up["end_group_min"]),(0,16))
        self.assertEqual((down["first_change_ms"],down["last_change_ms"]),(20,32))
        self.assertEqual((down["end_live_max"],down["updates"]),(8,2))

    def test_effects_are_paired_before_taking_the_median(self):
        rows=[]
        for i,(a,b) in enumerate([(2,1),(8,9),(9,4)]):
            for server,policy,value in [("feedback","auto",a),("feedback","full",b),
                                        ("fixed","full",5),("fixed","auto",7)]:
                rows.append(dict(case="steps",interval="busy",rep=i,server=server,policy=policy,
                                 p99_us=150,goodput=value))
        by_name={r["comparison"]:r for r in contrasts(rows)}
        self.assertEqual(by_name["feedback_auto_minus_full"]["delta_on_time_s"],1)
        self.assertEqual(by_name["interaction"]["delta_on_time_s"],-1)

    def test_seconds_below_target_remain_visible(self):
        row=dict(case="long200",interval="steady",server="feedback",policy="auto",rep=1,load=200000,
                 goodput=176000,unsent=0,p99_us=1500,recovery_ms=None)
        seconds=[dict(row,goodput=x) for x in (170000,182000)]
        result,=summarize_rates([row],seconds)
        self.assertEqual((result["runs_met"],result["seconds_met"],result["seconds"]),(1,1,2))
        self.assertEqual(result["worst_second"],170000)

    def test_no_timely_replies_keep_the_throughput_comparison(self):
        base=dict(case="steps",server="feedback",policy="refill",rep=1,interval="busy",
                  goodput=0,p99_us=None)
        effect,=contrasts([base,dict(base,policy="auto",goodput=100,p99_us=200)])
        self.assertEqual(effect["delta_on_time_s"],100)
        self.assertIsNone(effect["delta_p99_us"])


if __name__=="__main__":
    unittest.main()
