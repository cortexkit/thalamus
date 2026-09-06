import unittest
from unittest.mock import patch
from cache_watch import Monitor, compare


def sample(exchange, read, created, stamp, text='stable', session='s'):
    return dict(exchange=exchange, key=(session, '', 'model'), timestamp=stamp,
                read=read, created=created, input=2,
                request={'messages':[{'role':'user','content':text},{'role':'assistant','content':'tail'}]})


class RetentionTests(unittest.TestCase):
    def test_high_percentage_loss_is_reported(self):
        old=sample('1',125195,203,1000)
        new=sample('2',115710,9707,2000,'changed')
        self.assertGreater(new['read']/(new['read']+new['created']),.9)
        self.assertIsNotNone(compare(old,new))

    def test_large_append_is_not_a_cache_loss(self):
        self.assertIsNone(compare(sample('1',90000,10000,1000),sample('2',100000,80000,2000)))

    def test_other_sessions_and_long_gaps_are_not_compared(self):
        a=sample('1',90000,10000,1000)
        self.assertIsNone(compare(a,sample('2',100,100,2000,session='other')))
        self.assertIsNone(compare(a,sample('2',100,100,1000000)))

    def test_unreadable_capture_is_retried(self):
        m=Monitor('/unused')
        with patch('cache_watch.glob.glob',return_value=['/unused/001-resp-body']),patch('cache_watch.load_sample',side_effect=[ValueError('partial'),sample('001',10,20,1000)]):
            m.poll()
            self.assertNotIn('001',m.done)
            m.poll()
            self.assertIn('001',m.done)
            self.assertFalse(m.pending)

    def test_delayed_capture_does_not_rewind_baseline(self):
        m=Monitor('/unused')
        with patch('cache_watch.glob.glob',return_value=['/unused/001-resp-body','/unused/002-resp-body']),patch('cache_watch.load_sample',side_effect=[ValueError('partial'),sample('002',10,20,2000),sample('001',1,2,1000)]):
            m.poll();m.poll()
            self.assertEqual(m.baselines[('s','','model')]['exchange'],'002')


if __name__=='__main__':unittest.main()
