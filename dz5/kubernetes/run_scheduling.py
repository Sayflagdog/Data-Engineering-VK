import json
from pathlib import Path
import time
import yaml
from run_experiments import k,save,ROOT

def millis(value):
    return int(value[:-1]) if value.endswith('m') else round(float(value)*1000)

def pod(name,cpu,priority,policy=None):
    x={'apiVersion':'v1','kind':'Pod','metadata':{'name':name,'namespace':'de-lab'},
       'spec':{'restartPolicy':'Never','terminationGracePeriodSeconds':1,'priorityClassName':priority,
       'containers':[{'name':'sleep','image':'devops-pairs:lab','imagePullPolicy':'Never',
       'command':['python','-c','import time; time.sleep(600)'],
       'resources':{'requests':{'cpu':f'{cpu}m','memory':'32Mi'},'limits':{'cpu':'2','memory':'64Mi'}}}]}}
    if policy:x['spec']['preemptionPolicy']=policy
    return x

def create(filename,value):
    p=ROOT/'k8s'/filename;p.write_text(yaml.safe_dump(value,sort_keys=False))
    return k('apply','-f',str(p)).stdout

def wait_ready(name):
    return k('-n','de-lab','wait','--for=condition=Ready','pod/'+name,'--timeout=40s').stdout

def read_pod(name):
    r=k('-n','de-lab','get','pod',name,'-o','json',check=False)
    return json.loads(r.stdout) if r.returncode==0 else None

k('-n','de-lab','delete','pod','cpu-low','cpu-wait','cpu-high','--ignore-not-found=true','--wait=true')
node=json.loads(k('get','node','lab-node','-o','json').stdout)
alloc=millis(node['status']['allocatable']['cpu']);used=0;reservations=[]
for p in json.loads(k('get','pods','-A','-o','json').stdout)['items']:
    if p['spec'].get('nodeName')!='lab-node' or p['status']['phase'] in ('Succeeded','Failed'):continue
    cpu=sum(millis(c.get('resources',{}).get('requests',{}).get('cpu','0')) for c in p['spec']['containers'])
    used+=cpu;reservations.append({'pod':p['metadata']['name'],'cpu_m':cpu})
blocker=alloc-used-100
assert blocker>200
save('scheduling-capacity.json',{'allocatable_cpu_m':alloc,'existing_requests_m':used,'pods':reservations,'blocker_request_m':blocker,'remaining_m':100})
print('CPU allocatable',alloc,'existing',used,'low',blocker,'pending/high',200,flush=True)
save('scheduling-low-apply.txt',create('08-low.yaml',pod('cpu-low',blocker,'lab-low')))
save('scheduling-low-ready.txt',wait_ready('cpu-low'))
save('scheduling-low-before.json',read_pod('cpu-low'))
save('scheduling-wait-apply.txt',create('08-wait.yaml',pod('cpu-wait',200,'lab-low')))
deadline=time.monotonic()+40
while time.monotonic()<deadline:
    pending=read_pod('cpu-wait')
    condition=next((c for c in pending.get('status',{}).get('conditions',[]) if c['type']=='PodScheduled'),{})
    if condition.get('reason')=='Unschedulable' and 'Insufficient cpu' in condition.get('message',''):break
    time.sleep(1)
else:raise RuntimeError('Insufficient cpu was not observed')
save('scheduling-pending.json',pending)
save('scheduling-pending-describe.txt',k('-n','de-lab','describe','pod','cpu-wait').stdout)
print('Observed Pending: Insufficient cpu',flush=True)
save('scheduling-high-apply.txt',create('09-high.yaml',pod('cpu-high',200,'lab-high')))
save('scheduling-high-ready.txt',wait_ready('cpu-high'))
save('scheduling-high.json',read_pod('cpu-high'))
save('scheduling-low-after.json',read_pod('cpu-low'))
save('scheduling-wait-after.json',read_pod('cpu-wait'))
events=json.loads(k('-n','de-lab','get','events','-o','json').stdout)
save('scheduling-events.json',events)
matched=[e for e in events['items'] if e.get('reason')=='Preempted' and e.get('involvedObject',{}).get('name')=='cpu-low']
assert matched,[(e.get('reason'),e.get('message')) for e in events['items']]
print('Observed preemption:',matched[-1].get('message'),flush=True)
save('scheduling-final.txt',k('-n','de-lab','get','pods','-o','wide').stdout)
k('-n','de-lab','delete','pod','cpu-low','cpu-wait','cpu-high','--ignore-not-found=true','--wait=true')

save('quota-apply.txt',k('apply','-f',str(ROOT/'k8s/10-quota.yaml')).stdout)
save('quota-first-apply.txt',k('apply','-f',str(ROOT/'k8s/11-quota-first.yaml')).stdout)
k('-n','de-quota','wait','--for=condition=Ready','pod/quota-first','--timeout=40s')
save('quota-before.txt',k('-n','de-quota','describe','quota','compute-budget').stdout)
rejected=k('apply','-f',str(ROOT/'k8s/12-quota-second.yaml'),check=False)
save('quota-rejected.txt',rejected.stdout+rejected.stderr)
assert rejected.returncode and 'exceeded quota' in rejected.stderr,rejected.stderr
save('quota-pods-after-reject.json',json.loads(k('-n','de-quota','get','pods','-o','json').stdout))
print('Observed quota rejection:',rejected.stderr.strip(),flush=True)
k('-n','de-quota','delete','pod','quota-first','--wait=true')
for attempt in range(20):
    accepted=k('apply','-f',str(ROOT/'k8s/12-quota-second.yaml'),check=False)
    if accepted.returncode==0:break
    time.sleep(1)
assert accepted.returncode==0,accepted.stderr
k('-n','de-quota','wait','--for=condition=Ready','pod/quota-second','--timeout=40s')
save('quota-second-accepted.txt',accepted.stdout)
save('quota-after-release.txt',k('-n','de-quota','describe','quota','compute-budget').stdout)
save('quota-after-release-pod.json',json.loads(k('-n','de-quota','get','pod','quota-second','-o','json').stdout))
k('-n','de-quota','delete','pod','quota-second','--wait=true')
print('Quota resources released; second Pod admitted and Ready',flush=True)
