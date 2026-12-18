"""Evidence gates only. No Docker or voter processes."""

import unittest

from local_fault_drills import assert_cut, crash_prefix, export_ids, parity


class Gates(unittest.TestCase):
    def test_cut_requires_old_target_and_full_syscall_in_same_attempt(self):
        cut=dict(slot=0,leader_signal=dict(issue_ns=120,return_ns=125))
        summary={'metadata':{'t0_monotonic_ns':100}}
        attempt=dict(voter='old',issue_ns=19,reply_ns=None,terminal_ns=25)
        rows=[dict(idempotency_key='k',attempts=[attempt])]
        assert_cut(cut,rows,summary,'old')
        self.assertEqual(cut['confirmed_inflight_key'],'k')
        for key,value in [('voter','new'),('issue_ns',21),('reply_ns',19),('terminal_ns',24)]:
            with self.subTest(key),self.assertRaises(ValueError):
                assert_cut(cut,[dict(rows[0],attempts=[dict(attempt,**{key:value})])],summary,'old')

    def test_export_preserves_multiplicity(self):
        order=dict(order_id=1,deal_id=2,state='filled',symbol='EURUSD',qty='0.01',side='buy',
                   reject_code=None,order_type='market',client_order_id='web-fixture')
        deal=dict(kind='deal_committed',deal=dict(order_id=1,deal_id=2))
        data=dict(orders=[order],subject=dict(audit=[deal]))
        self.assertEqual(len(export_ids(data)),1)
        for bad in [dict(data,orders=[order,order]),dict(data,subject=dict(audit=[])),dict(data,subject=dict(audit=[deal,deal]))]:
            with self.assertRaises(ValueError): export_ids(bad)

    def test_unequal_full_log_ids_and_audit_refused(self):
        a=dict(cut_log_id={'index':42,'term':3,'leader':1},state_sha256='abc',canonical_bytes=30,
               rows={'deals':1},audited_deals=1)
        parity(dict(verified=True,copies=[a,a]),2,1)
        for other in (dict(a,cut_log_id=dict(a['cut_log_id'],leader=2)),dict(a,audited_deals=0),dict(a,state_sha256='def')):
            with self.assertRaises(ValueError): parity(dict(verified=True,copies=[a,other]),2,1)

    def test_partial_raw_crash_proof_only_when_core_verified(self):
        c=dict(core_verified=True,audit_complete=False,missing_audit_tail_deals=1,audited_deals=3,rows={'deals':4})
        crash_prefix(dict(verified=False,copies=[c]))
        for bad in [dict(c,core_verified=False),dict(c,missing_audit_tail_deals=2),dict(c,audit_complete=True)]:
            with self.assertRaises(ValueError): crash_prefix(dict(verified=False,copies=[bad]))


if __name__=='__main__': unittest.main()
