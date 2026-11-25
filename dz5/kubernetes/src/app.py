
import argparse
import collections
import csv
import hashlib
import io
import itertools
import json
import os
from pathlib import Path
import resource
import tempfile
import time

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.config import Config
from dz3_pipeline import selected, skills, EXPECTED_SHA

csv.field_size_limit(16 * 1024 * 1024)
BUCKET = os.getenv('S3_BUCKET', 'it-vacancies')
RAW = 'raw/it_vacancies_2024.csv'
TRANSFER = TransferConfig(multipart_threshold=8*1024**2, multipart_chunksize=8*1024**2,
                          max_concurrency=1, use_threads=False)

def client():
    return boto3.client('s3', endpoint_url=os.getenv('S3_ENDPOINT', 'http://rustfs:9000'),
        aws_access_key_id=os.getenv('S3_ACCESS_KEY', 'devops-lab'),
        aws_secret_access_key=os.environ['S3_SECRET_KEY'], region_name='us-east-1',
        config=Config(signature_version='s3v4', s3={'addressing_style':'path'},
                      retries={'max_attempts':3}))

def log(obj):
    print(json.dumps(obj, ensure_ascii=False), flush=True)

def write_pairs(path, counts):
    with open(path, 'w', encoding='utf-8-sig', newline='') as f:
        w=csv.writer(f); w.writerow(['k','skills','frequency'])
        for key,n in sorted(counts.items()): w.writerow([2,json.dumps(key,ensure_ascii=False),n])

def read_pairs(stream):
    return {tuple(json.loads(r['skills'])):int(r['frequency']) for r in csv.DictReader(stream) if r['k']=='2'}

def cgroup_stats():
    out={}
    for name in ['memory.peak','memory.current','memory.max','memory.events','cpu.max']:
        p=Path('/sys/fs/cgroup')/name
        if p.exists(): out[name]=p.read_text().strip()
    out['ru_maxrss_bytes']=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*1024
    return out

def upload(args):
    s=client(); source=Path(args.source); h=hashlib.sha256()
    with source.open('rb') as f:
        for b in iter(lambda:f.read(8*1024**2),b''):h.update(b)
    assert h.hexdigest()==EXPECTED_SHA
    if BUCKET not in [b['Name'] for b in s.list_buckets()['Buckets']]:s.create_bucket(Bucket=BUCKET)
    s.upload_file(str(source),BUCKET,RAW,Config=TRANSFER)
    body=s.get_object(Bucket=BUCKET,Key=RAW)['Body']; h2=hashlib.sha256(); size=0
    for b in body.iter_chunks(8*1024**2): h2.update(b);size+=len(b)
    body.close(); assert h2.hexdigest()==EXPECTED_SHA
    log({'stage':'raw_s3_roundtrip','bytes':size,'sha256':h2.hexdigest(),'match':True,
         'head_bytes':s.head_object(Bucket=BUCKET,Key=RAW)['ContentLength']})
                                                                                              
    with tempfile.TemporaryDirectory() as tmp:
        paths=[Path(tmp)/f'part-{i}.csv' for i in range(args.parts)]
        files=[p.open('w',encoding='utf-8-sig',newline='') for p in paths]
        rows=[0]*args.parts; chosen=[0]*args.parts
        body=s.get_object(Bucket=BUCKET,Key=RAW)['Body']
        with io.TextIOWrapper(body,encoding='utf-8-sig',newline='') as stream:
            reader=csv.DictReader(stream)
            writers=[csv.DictWriter(f,fieldnames=reader.fieldnames) for f in files]
            for w in writers:w.writeheader()
            for n,row in enumerate(reader):
                i=n%args.parts;writers[i].writerow(row);rows[i]+=1;chosen[i]+=selected(row)
        for f in files:f.close()
        manifest=[]
        for i,p in enumerate(paths):
            key=f'parts/part-{i}.csv';s.upload_file(str(p),BUCKET,key,Config=TRANSFER)
            manifest.append({'index':i,'key':key,'rows':rows[i],'selected':chosen[i],'bytes':p.stat().st_size})
        log({'stage':'split','parts':manifest,'total_rows':sum(rows),'selected_rows':sum(chosen)})
        s.put_object(Bucket=BUCKET,Key='parts/manifest.json',Body=json.dumps(manifest).encode())

def compute(args):
    started=time.monotonic();s=client()
    index=os.getenv('JOB_COMPLETION_INDEX')
    key=args.key or (f'parts/part-{index}.csv' if index is not None else RAW)
    out=args.output or (f'partial/part-{index}.csv' if index is not None else 'results/single.csv')
    log({'stage':'start','key':key,'output':out,'index':index,'cgroup':cgroup_stats()})
                                                                                                
    mapped=[]; total=0; chosen=0
    body=s.get_object(Bucket=BUCKET,Key=key)['Body']
    with io.TextIOWrapper(body,encoding='utf-8-sig',newline='') as stream:
        for row in csv.DictReader(stream):
            total+=1
            if not selected(row):continue
            chosen+=1; mapped.extend(itertools.combinations(skills(row['key_skills'])[:30],2))
            if chosen%1000==0:log({'stage':'progress','selected':chosen,'emissions':len(mapped)})
    counts=collections.Counter(mapped)
    log({'stage':'counted','total_rows':total,'selected_rows':chosen,'unique_pairs':len(counts),
         'pair_occurrences':sum(counts.values()),'elapsed_s':time.monotonic()-started,'cgroup':cgroup_stats()})
    with tempfile.TemporaryDirectory() as tmp:
        p=Path(tmp)/'pairs.csv';write_pairs(p,counts);s.upload_file(str(p),BUCKET,out,Config=TRANSFER)
    meta={'selected_rows':chosen,'total_rows':total,'unique_pairs':len(counts),
          'pair_occurrences':sum(counts.values()),'elapsed_s':time.monotonic()-started,'cgroup':cgroup_stats()}
    s.put_object(Bucket=BUCKET,Key=out+'.meta.json',Body=json.dumps(meta).encode())
    log({'stage':'complete','output':out,**meta})

def reduce(args):
    s=client();counts=collections.Counter();metas=[]
                                                                                             
    for i in range(args.parts):
        key=f'partial/part-{i}.csv'; body=s.get_object(Bucket=BUCKET,Key=key)['Body']
        with io.TextIOWrapper(body,encoding='utf-8-sig',newline='') as stream:counts.update(read_pairs(stream))
        metas.append(json.loads(s.get_object(Bucket=BUCKET,Key=key+'.meta.json')['Body'].read()))
    with tempfile.TemporaryDirectory() as tmp:
        p=Path(tmp)/'parallel.csv';write_pairs(p,counts);s.upload_file(str(p),BUCKET,'results/parallel.csv')
    log({'stage':'reduced','parts':len(metas),'selected_rows':sum(m['selected_rows'] for m in metas),
         'total_rows':sum(m['total_rows'] for m in metas),'unique_pairs':len(counts),
         'pair_occurrences':sum(counts.values()),'top10':counts.most_common(10)})

def collect(args):
    s=client();root=Path(args.dest);root.mkdir(parents=True,exist_ok=True)
    for prefix in ['results/','partial/','parts/manifest']:
        for page in s.get_paginator('list_objects_v2').paginate(Bucket=BUCKET,Prefix=prefix):
            for item in page.get('Contents',[]):
                key=item['Key'];p=root/key;p.parent.mkdir(parents=True,exist_ok=True)
                s.download_file(BUCKET,key,str(p));log({'downloaded':key,'bytes':p.stat().st_size})

if __name__=='__main__':
    p=argparse.ArgumentParser();sub=p.add_subparsers(dest='cmd',required=True)
    q=sub.add_parser('upload');q.add_argument('--source',required=True);q.add_argument('--parts',type=int,default=4)
    q=sub.add_parser('compute');q.add_argument('--key');q.add_argument('--output')
    q=sub.add_parser('reduce');q.add_argument('--parts',type=int,default=4)
    q=sub.add_parser('collect');q.add_argument('--dest',required=True)
    a=p.parse_args();globals()[a.cmd](a)
