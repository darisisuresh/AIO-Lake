"""Recompute the local control summaries and check both platform records."""
import json
import math
from pathlib import Path
from statistics import median
from controls import shift

def verify(path,system):
    report=json.loads(path.read_text())
    assert report['system']==system and report['forecast']==shift()
    rows=report['trials']
    assert len(rows)==5
    for row in rows:
        assert set(row)=={'index','base','combined'}
        assert row['base']['bytes']<row['index']['bytes']<row['combined']['bytes']
        for name in ['index','combined']:
            item=row[name]
            assert 'by_customer' in item['plan']
            assert set(item['samples'])=={'direct','routed','first','warm'}
            for key,values in item['samples'].items():
                assert len(values)==40 and all(math.isfinite(v) and v>0 for v in values)
                assert item[key]==median(values)
    for name,summary in report['medians'].items():
        for field,value in summary.items():
            assert median(row[name][field] for row in rows)==value
    print(system,report['machine'],report['sqlite'],'PASS',report['medians']['combined'])

if __name__=='__main__':
    for system,file in [('Darwin','macos'),('Linux','linux')]:
        verify(Path('results')/(file+'.json'),system)
