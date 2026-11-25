import csv
import hashlib
import json
from pathlib import Path

ROOT=Path(__file__).resolve().parent
def read(path):
    with path.open(encoding='utf-8-sig',newline='') as f:
        return {tuple(json.loads(r['skills'])):int(r['frequency']) for r in csv.DictReader(f) if r['k']=='2'}

reference=ROOT/'reference/pairs_dz3.csv'
expected=read(reference)
checks=[]
for name in ['profile','oom','single','parallel']:
    p=ROOT/'results/results'/f'{name}.csv';actual=read(p)
    keys=set(expected)|set(actual)
    mismatch=sum(expected.get(k)!=actual.get(k) for k in keys)
    checks.append({'file':p.name,'pair_keys':len(actual),'pair_occurrences':sum(actual.values()),
                   'compared_keys':len(keys),'mismatches':mismatch,
                   'byte_identical':p.read_bytes()==reference.read_bytes(),'sha256':hashlib.sha256(p.read_bytes()).hexdigest()})
    assert mismatch==0 and checks[-1]['byte_identical']
top=sorted(expected.items(),key=lambda x:(-x[1],x[0]))[:10]
with (ROOT/'results/top10_pairs.csv').open('w',encoding='utf-8-sig',newline='') as f:
    w=csv.writer(f);w.writerow(['rank','skill_1','skill_2','dz3_frequency','kubernetes_frequency'])
    for i,(pair,n) in enumerate(top,1):w.writerow([i,*pair,n,n])
metas=[json.loads((ROOT/'results/partial'/f'part-{i}.csv.meta.json').read_text()) for i in range(4)]
assert sum(m['total_rows'] for m in metas)==229388
assert sum(m['selected_rows'] for m in metas)==6503
assert sum(m['pair_occurrences'] for m in metas)==177876
summary={'reference':'reference/pairs_dz3.csv','reference_sha256':hashlib.sha256(reference.read_bytes()).hexdigest(),
         'checks':checks,'parts':metas,'top10':[{'skills':pair,'frequency':n} for pair,n in top]}
(ROOT/'results/verification.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2))
print(json.dumps({'checks':checks,'parts_rows':[m['selected_rows'] for m in metas]},ensure_ascii=False,indent=2))
