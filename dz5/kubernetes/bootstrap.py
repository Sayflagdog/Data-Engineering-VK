import os
from pathlib import Path
import subprocess
import time

ROOT=Path(__file__).resolve().parent
NAME='de-k3s-lab'

def run(*args):
    subprocess.run(args,cwd=ROOT,check=True)

def import_image(tag):
    p=subprocess.Popen(['docker','save',tag],stdout=subprocess.PIPE)
    q=subprocess.run(['docker','exec','-i',NAME,'ctr','images','import','-'],stdin=p.stdout)
    p.stdout.close()
    assert p.wait()==0 and q.returncode==0

run('docker','info','--format','CPUs={{.NCPU}} Mem={{.MemTotal}}')
exists=subprocess.run(['docker','inspect',NAME],capture_output=True).returncode==0
if exists:run('docker','start',NAME)
else:
    run('docker','run','-d','--name',NAME,'--privileged','-p','127.0.0.1:16443:6443',
        '-v','de-k3s-data:/var/lib/rancher/k3s','rancher/k3s:v1.34.1-k3s1','server',
        '--node-name','lab-node','--tls-san','127.0.0.1','--disable','traefik','--disable','servicelb',
        '--disable','metrics-server','--kubelet-arg','system-reserved=cpu=100m,memory=128Mi')
for _ in range(90):
    ready=subprocess.run(['docker','exec',NAME,'kubectl','get','node','lab-node','-o','jsonpath={.status.conditions[?(@.type=="Ready")].status}'],capture_output=True,text=True)
    if ready.returncode==0 and ready.stdout=='True':break
    time.sleep(1)
else:raise RuntimeError('Kubernetes node did not become Ready')
cfg=ROOT/'cluster'/'kubeconfig.yaml';cfg.parent.mkdir(exist_ok=True)
text=subprocess.check_output(['docker','exec',NAME,'cat','/etc/rancher/k3s/k3s.yaml'],text=True)
cfg.write_text(text.replace('https://127.0.0.1:6443','https://127.0.0.1:16443'));cfg.chmod(0o600)
os.environ['KUBECONFIG']=str(cfg)
run('docker','build','-t','devops-pairs:lab','.')
run('docker','pull','rustfs/rustfs:1.0.1')
for tag in ['devops-pairs:lab','rustfs/rustfs:1.0.1']:import_image(tag)
run('kubectl','apply','-f','k8s/00-namespace.yaml','-f','k8s/01-secret.yaml','-f','k8s/02-rustfs.yaml')
run('kubectl','-n','de-lab','rollout','status','statefulset/rustfs','--timeout=90s')
print('KUBECONFIG='+str(cfg))
