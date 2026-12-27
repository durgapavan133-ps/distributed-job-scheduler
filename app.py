"""Durable local job queue: leases, priorities, retry backoff and multi-process workers."""
import argparse, json, sqlite3, os, time, uuid
from fastapi import FastAPI,HTTPException
from pydantic import BaseModel, Field
from typing import Literal

class JobRequest(BaseModel):
    kind:Literal['sum','checksum','simulate_failure']
    numbers:list[int]=Field(default_factory=list,max_length=10000)
    text:str=Field(default='',max_length=100000)
    priority:int=Field(default=0,ge=-100,le=100)
    max_attempts:int=Field(default=3,ge=1,le=10)

class Queue:
    def __init__(self,path):
        self.path=path
        with self.connect() as c:
            c.executescript('''
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS jobs(
              id TEXT PRIMARY KEY, kind TEXT NOT NULL, body TEXT NOT NULL, priority INTEGER NOT NULL,
              state TEXT NOT NULL, attempts INTEGER NOT NULL, max_attempts INTEGER NOT NULL,
              available_at REAL NOT NULL, lease_until REAL, worker TEXT, token TEXT, result TEXT, error TEXT,
              created_at REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS ready_idx ON jobs(state,available_at,priority);
            ''')
    def connect(self):
        c=sqlite3.connect(self.path,timeout=10)
        c.row_factory=sqlite3.Row
        return c
    def submit(self,data):
        now=time.time(); jid=str(uuid.uuid4())
        with self.connect() as c:
            c.execute('INSERT INTO jobs(id,kind,body,priority,state,attempts,max_attempts,available_at,created_at) VALUES(?,?,?,?,?,?,?,?,?)',(jid,data.kind,data.model_dump_json(),data.priority,'queued',0,data.max_attempts,now,now))
        return jid
    def get(self,jid):
        with self.connect() as c:row=c.execute('SELECT id,kind,state,attempts,max_attempts,worker,result,error FROM jobs WHERE id=?',(jid,)).fetchone()
        if row is None:return None
        d=dict(row);d['result']=json.loads(d['result']) if d['result'] is not None else None;return d
    def counts(self):
        with self.connect() as c:return dict(c.execute('SELECT state,count(*) FROM jobs GROUP BY state').fetchall())
    def claim(self,worker,lease=30):
        now=time.time();token=uuid.uuid4().hex
        with self.connect() as c:
            c.execute('BEGIN IMMEDIATE')
            c.execute("UPDATE jobs SET state='failed',error='lease expired after final attempt',token=NULL WHERE state='running' AND lease_until<=? AND attempts>=max_attempts",(now,))
            c.execute("UPDATE jobs SET state='queued',available_at=?,token=NULL WHERE state='running' AND lease_until<=? AND attempts<max_attempts",(now,now))
            row=c.execute("SELECT * FROM jobs WHERE state='queued' AND available_at<=? ORDER BY priority DESC,created_at LIMIT 1",(now,)).fetchone()
            if row is None:return None
            c.execute("UPDATE jobs SET state='running',attempts=attempts+1,worker=?,token=?,lease_until=? WHERE id=?",(worker,token,now+lease,row['id']))
            return {**dict(row),'token':token,'attempts':row['attempts']+1}
    def finish(self,job,result=None,error=None):
        now=time.time()
        with self.connect() as c:
            if error is None:
                cur=c.execute("UPDATE jobs SET state='done',result=?,error=NULL,token=NULL WHERE id=? AND state='running' AND token=? AND lease_until>?",(json.dumps(result),job['id'],job['token'],now))
            else:
                fail=job['attempts']>=job['max_attempts']
                cur=c.execute("UPDATE jobs SET state=?,error=?,available_at=?,token=NULL WHERE id=? AND state='running' AND token=? AND lease_until>?",('failed' if fail else 'queued',str(error)[:500],now+min(30,2**job['attempts']),job['id'],job['token'],now))
            return cur.rowcount==1

def execute(job):
    import hashlib
    p=json.loads(job['body'])
    if job['kind']=='sum':return sum(p['numbers'])
    if job['kind']=='checksum':return hashlib.sha256(p['text'].encode()).hexdigest()
    if job['kind']=='simulate_failure':raise RuntimeError('Intentional demo failure')
    raise ValueError('Unknown task')

def work(queue,worker,once=False):
    while True:
        job=queue.claim(worker)
        if job:
            try:result=execute(job)
            except Exception as e:queue.finish(job,error=str(e))
            else:queue.finish(job,result=result)
        if once:return
        if job is None:time.sleep(.5)

def create_app(path):
    q=Queue(path)
    app=FastAPI(title='Durable Job Scheduler')
    @app.post('/jobs',status_code=202)
    def submit(body:JobRequest):return {'id':q.submit(body)}
    @app.get('/jobs/{jid}')
    def get(jid:str):
        row=q.get(jid)
        if row is None:raise HTTPException(404,'Unknown job')
        return row
    @app.get('/stats')
    def stats():return q.counts()
    return app
app=create_app(os.getenv('JOB_DB','jobs.db'))
if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('command',choices=['worker']);parser.add_argument('--name',default=uuid.uuid4().hex[:8]);parser.add_argument('--db',default=os.getenv('JOB_DB','jobs.db'));parser.add_argument('--once',action='store_true')
    args=parser.parse_args();work(Queue(args.db),args.name,args.once)
