import tempfile,unittest,time
from pathlib import Path
from app import Queue,JobRequest,create_app,work
from fastapi.testclient import TestClient

class Tests(unittest.TestCase):
    def test_priority_lease_retry(self):
        with tempfile.TemporaryDirectory() as d:
            q=Queue(Path(d)/'jobs.db')
            low=q.submit(JobRequest(kind='sum',numbers=[1],priority=1))
            high=q.submit(JobRequest(kind='sum',numbers=[3],priority=9))
            a=q.claim('a',lease=.01);self.assertEqual(a['id'],high)
            b=q.claim('b');self.assertEqual(b['id'],low)
            self.assertTrue(q.finish(b,1))
            time.sleep(.02)
            c=q.claim('c');self.assertEqual(c['id'],high)
            self.assertFalse(q.finish(a,3))
            self.assertTrue(q.finish(c,3))
            self.assertEqual(q.get(high)['result'],3)
    def test_api(self):
        with tempfile.TemporaryDirectory() as d:
            db=Path(d)/'api.db';c=TestClient(create_app(db))
            r=c.post('/jobs',json={'kind':'sum','numbers':[1,2,3]});self.assertEqual(r.status_code,202)
            work(Queue(db),'test',once=True)
            self.assertEqual(c.get('/jobs/'+r.json()['id']).json()['result'],6)
            self.assertEqual(c.get('/jobs/missing').status_code,404)
    def test_failure(self):
        with tempfile.TemporaryDirectory() as d:
            q=Queue(Path(d)/'fail.db');jid=q.submit(JobRequest(kind='simulate_failure',max_attempts=1))
            work(q,'a',once=True)
            self.assertEqual(q.get(jid)['state'],'failed')
