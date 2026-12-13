"""Independent SQLite controls. All times in milliseconds, excluding connection open."""
import json, platform, random, sqlite3, statistics, tempfile, time
from pathlib import Path

def measure(fn):
    t = time.perf_counter_ns()
    value = fn()
    return (time.perf_counter_ns()-t)/1e6, value

def query(kind):
    if kind == 'recent':
        return 'SELECT sum(amount) FROM recent WHERE day=?'
    return 'SELECT sum(amount) FROM events WHERE customer=?'

def run(seed):
    rng = random.Random(seed)
    data = [(rng.randrange(1000),rng.randrange(120),rng.randrange(10000)) for _ in range(90000)]
    extra = [(rng.randrange(1000),119,rng.randrange(10000)) for _ in range(1000)]
    lookups = [rng.randrange(1000) for _ in range(40)]
    out = {}
    with tempfile.TemporaryDirectory() as folder:
        for variant in rng.sample(['base','index','combined'],3):
            path = Path(folder)/variant
            db = sqlite3.connect(path)
            db.execute('CREATE TABLE events(customer INT,day INT,amount INT)')
            def append(rows):
                with db:
                    db.executemany('INSERT INTO events VALUES(?,?,?)',rows)
                    if variant=='combined' and rows is extra:
                        db.executemany('INSERT INTO recent VALUES(?,?,?)',rows)
            append(data)
            def build():
                if variant!='base':
                    db.executescript('CREATE INDEX by_customer ON events(customer); CREATE INDEX by_day ON events(day);')
                if variant=='combined':
                    db.executescript('CREATE TABLE recent AS SELECT * FROM events WHERE day>=90; CREATE INDEX recent_day ON recent(day);')
            elapsed,_ = measure(build)
            rec = out[variant] = dict(build=elapsed,bytes=path.stat().st_size)
            db.close()
            if variant!='base':
                samples = dict(first=[],warm=[],direct=[],routed=[])
                sql = query('customer')
                for key in lookups:
                    db=sqlite3.connect(path)
                    expected=sum(x[2] for x in data if x[0]==key)
                    def direct():
                        return db.execute(sql,(key,)).fetchone()[0]
                    def routed():
                        return db.execute(query('customer'),(key,)).fetchone()[0]
                    for name in ['first','warm']+rng.sample(['direct','routed'],2):
                        duration,value=measure(routed if name=='routed' else direct)
                        assert value==expected
                        samples[name].append(duration)
                    rec['plan']=db.execute('EXPLAIN QUERY PLAN '+sql,(key,)).fetchone()[3]
                    assert 'by_customer' in rec['plan']
                    db.close()
                rec.update({k:statistics.median(v) for k,v in samples.items()})
                rec['samples']=samples
            db=sqlite3.connect(path)
            rec['append']=measure(lambda:append(extra))[0]
            total=db.execute('SELECT sum(amount) FROM events').fetchone()[0]
            assert total==sum(r[2] for r in data+extra)
            if variant=='combined':
                assert db.execute(query('recent'),(119,)).fetchone()[0]==sum(x[2] for x in data+extra if x[1]==119)
            db.close()
    return out

def shift():
    # One-step forecast with no access to the new window until after prediction.
    level=.8
    predictions=[]
    for observed in [.8]*5+[.1]*5:
        predictions.append(level)
        level=.5*observed+.5*level
    return predictions[5:]

if __name__=='__main__':
    trials=[run(i) for i in range(7319,7324)]
    medians={v:{k:statistics.median(t[v][k] for t in trials)
                for k,x in trials[0][v].items() if isinstance(x,(int,float))} for v in trials[0]}
    print(json.dumps(dict(system=platform.system(),machine=platform.machine(),python=platform.python_version(),
                          sqlite=sqlite3.sqlite_version,trials=trials,medians=medians,forecast=shift()),indent=2))
