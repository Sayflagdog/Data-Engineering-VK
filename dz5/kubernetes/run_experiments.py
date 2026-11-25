import json
import os
from pathlib import Path
import subprocess
import time
import yaml

ROOT=Path(__file__).resolve().parent
LOGS=ROOT/'logs'
ENV=os.environ.copy()
local_config=ROOT/'cluster'/'kubeconfig.yaml'
session_config=ROOT.parent/'cluster'/'host-kubeconfig.yaml'
if 'KUBECONFIG' not in ENV:
    if local_config.exists():ENV['KUBECONFIG']=str(local_config)
    elif session_config.exists():ENV['KUBECONFIG']=str(session_config)

def k(*args,check=True):
    r=subprocess.run(['kubectl',*args],env=ENV,text=True,capture_output=True,timeout=45)
    if check and r.returncode:raise RuntimeError(r.stdout+r.stderr)
    return r

def save(name,value):
    (LOGS/name).write_text(value if isinstance(value,str) else json.dumps(value,ensure_ascii=False,indent=2))

def job(filename,name,expected):
    print('START',name,flush=True)
    k('-n','de-lab','delete','job',name,'--ignore-not-found=true','--wait=true')
    save(name+'-apply.txt',k('apply','-f',str(ROOT/'k8s'/filename)).stdout)
    desired=json.loads(k('-n','de-lab','get','job',name,'-o','json').stdout)['spec'].get('completions',1)
    start=time.monotonic()
    while time.monotonic()-start<240:
        pods=json.loads(k('-n','de-lab','get','pods','-l','job-name='+name,'-o','json').stdout)['items']
        if expected=='OOMKilled' and any(p['status']['phase']=='Failed' for p in pods):break
        if sum(p['status']['phase']=='Succeeded' for p in pods)==desired:break
        if expected!='OOMKilled' and any(p['status']['phase']=='Failed' for p in pods):raise RuntimeError(name+' failed')
        time.sleep(1)
    else:raise TimeoutError(name)
    save(name+'-pods.json',pods)
    for p in pods:
        pn=p['metadata']['name']
        save(pn+'.log',k('-n','de-lab','logs',pn,check=False).stdout)
        save(pn+'-describe.txt',k('-n','de-lab','describe','pod',pn).stdout)
    state=json.loads(k('-n','de-lab','get','job',name,'-o','json').stdout)
    save(name+'-job.json',state)
    save(name+'-events.json',json.loads(k('-n','de-lab','get','events','-o','json').stdout))
    phases=[p['status']['phase'] for p in pods]
    reasons=[s.get('state',{}).get('terminated',{}).get('reason') for p in pods for s in p['status'].get('containerStatuses',[])]
    print('END',name,phases,reasons,'wall_s',round(time.monotonic()-start,2),flush=True)
    if expected=='OOMKilled':assert 'OOMKilled' in reasons,reasons
    else:assert all(p=='Succeeded' for p in phases),phases
    return pods

if __name__=='__main__':
    import argparse
    p=argparse.ArgumentParser();p.add_argument('stage',choices=['profile','check64','oom','tuned','parallel'])
    a=p.parse_args()
    if a.stage=='profile':job('03-profile.yaml','pairs-profile','Succeeded')
    if a.stage=='check64':job('04-check64.yaml','pairs-oom','Succeeded')
    if a.stage=='oom':job('04-oom.yaml','pairs-oom48','OOMKilled')
    if a.stage=='tuned':job('05-tuned.yaml','pairs-tuned','Succeeded')
    if a.stage=='parallel':
        job('06-parallel.yaml','pairs-parallel','Succeeded')
        job('07-reduce.yaml','pairs-reduce','Succeeded')
