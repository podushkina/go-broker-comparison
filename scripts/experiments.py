#!/usr/bin/env python3
"""Run the same synchronous, single-consumer profile on both brokers."""
import argparse
import csv
import json
import math
import os
from pathlib import Path
import platform
import statistics
import subprocess as sp
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "results"
BROKERS = ("kafka", "rabbitmq")


def command(args, timeout=180, **kwargs):
    return sp.run(list(map(str, args)), cwd=ROOT, timeout=timeout, check=True, **kwargs)


def capture(args):
    try:
        return command(args, timeout=20, stdout=sp.PIPE, stderr=sp.STDOUT, text=True).stdout.strip()
    except (OSError, sp.SubprocessError) as e:
        return str(e)


def rows(path):
    if not path.exists():
        return []
    with path.open(newline="") as f:
        return [r for r in csv.DictReader(f) if r.get("id") and None not in r.values()]


def percentile(values, p):
    return sorted(values)[math.ceil(p * len(values)) - 1]


def summarize(pubs, subs, count, rate, broker, scenario, run_id):
    confirmed = {r["id"]: r for r in pubs if r["status"] == "confirmed"}
    seen = {}
    for r in subs:
        seen.setdefault(r["id"], r)
    matched = confirmed.keys() & seen.keys()
    lat = [(int(seen[i]["received_ns"]) - int(confirmed[i]["created_ns"])) / 1e6 for i in matched]
    negative = sum(x < 0 for x in lat)
    valid = [x for x in lat if x >= 0]
    first = min((int(r["sent_ns"]) for r in pubs), default=0)
    duration = (max((int(seen[i]["ack_ns"]) for i in matched), default=first) - first) / 1e9
    pub_duration = (max((int(r["confirmed_ns"]) for r in pubs), default=first) - first) / 1e9
    errors = sum(r["status"] != "confirmed" for r in pubs)
    duplicates = len(subs) - len(seen)
    unexpected = len(seen.keys() - confirmed.keys())
    return dict(broker=broker, scenario=scenario, run_id=run_id, count=count, target_rate=rate,
                confirmed=len(confirmed), unique_processed=len(matched), duplicates=duplicates,
                missing=len(confirmed.keys() - seen.keys()), unexpected=unexpected, errors=errors,
                negative_latency=negative, duration_s=round(duration, 6),
                actual_rate=round(len(confirmed)/pub_duration, 2) if pub_duration > 0 else "",
                throughput=round(len(matched)/duration, 2) if duration > 0 else "",
                mean_ms=round(statistics.mean(valid), 3) if valid else "",
                p50_ms=round(percentile(valid,.5),3) if valid else "",
                p95_ms=round(percentile(valid,.95),3) if valid else "",
                p99_ms=round(percentile(valid,.99),3) if valid else "",
                status="ok" if len(confirmed)==len(matched)==count and not(errors or duplicates or unexpected or negative) else "incomplete")


def run_child(args, log, timeout=180, allow_error=False):
    with log.open("w") as f:
        res=sp.run(list(map(str,args)),cwd=ROOT,stdout=f,stderr=sp.STDOUT,timeout=timeout)
    if res.returncode and not allow_error:
        raise RuntimeError(f"{args[0]} status={res.returncode}; see {log}")
    return res.returncode


def trial(broker, scenario, count, rate, session):
    run_id = f"{session}-{broker}-{scenario}-{count}-{rate}"
    folder = OUT/"raw"/run_id
    folder.mkdir(parents=True,exist_ok=True)
    topic = run_id
    if broker == "kafka":
        command(["docker","compose","exec","-T","kafka","/opt/kafka/bin/kafka-topics.sh","--bootstrap-server","kafka:19092","--create","--if-not-exists","--topic",topic,"--partitions","1","--replication-factor","1"])
    common=[f"--broker={broker}",f"--topic={topic}",f"--queue={topic}",f"--group={topic}"]
    def prod(n,rid,rate_,file):
        return run_child([ROOT/"bin/producer",*common,f"--count={n}",f"--run-id={rid}",f"--rate={rate_}","--padding=896",f"--metrics={file}"],file.with_suffix(".log"),timeout=600)
    warmup=20
    subpath=folder/"consumer.csv"
    prodpath=folder/"producer.csv"
    with (folder/"consumer.log").open("w") as f:
        c=sp.Popen([str(ROOT/"bin/consumer"),*common,f"--count={count+warmup}","--idle-timeout=60s",f"--metrics={subpath}"],cwd=ROOT,stdout=f,stderr=sp.STDOUT)
        try:
            prod(warmup,run_id+"-warm",0,folder/"warmup.csv")
            deadline=time.monotonic()+60
            while len(rows(subpath))<warmup:
                if c.poll() is not None or time.monotonic()>deadline:
                    raise RuntimeError(f"warmup failed: {folder}")
                time.sleep(.1)
            prod(count,run_id,rate,prodpath)
            if c.wait(timeout=300):
                raise RuntimeError(f"consumer failed: {folder}")
        finally:
            if c.poll() is None:
                c.terminate()
                try: c.wait(timeout=12)
                except sp.TimeoutExpired: c.kill(); c.wait()
    pubs=rows(prodpath)
    subs=[r for r in rows(subpath) if r["run_id"]==run_id]
    result=summarize(pubs,subs,count,rate,broker,scenario,run_id)
    replay=None
    if scenario=="replay" and result["status"]=="ok":
        # Old group/queue: no unread records after all ACKs/commits.
        # Kafka includes warmup plus measured records in retained history.
        replay_path=folder/"replay.csv"
        old=folder/"old.csv"
        code=run_child([ROOT/"bin/consumer",*common,"--count=1","--idle-timeout=10s",f"--metrics={old}"],folder/"old.log",allow_error=True)
        old_empty=code!=0 and not rows(old) and "context deadline exceeded" in (folder/"old.log").read_text()
        if broker=="kafka":
            # Last group flag wins; all retained records are read.
            code=run_child([ROOT/"bin/consumer",*common,f"--group={topic}-new",f"--count={count+warmup}","--idle-timeout=30s",f"--metrics={replay_path}"],folder/"replay.log")
            replay_rows=[r for r in rows(replay_path) if r["run_id"]==run_id]
            reread={r["id"] for r in replay_rows}
        else:
            reread={r["id"] for r in rows(old)}
        expected={r["id"] for r in pubs}
        replay=dict(broker=broker, original=len(expected), same_group_or_queue=len(rows(old)),
                    reread=len(reread), exact_ids=reread==expected if broker=="kafka" else not reread,
                    status="ok" if old_empty and (reread==expected if broker=="kafka" else not reread) else "incomplete")
    return result,replay


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--quick",action="store_true",help="shorter throughput run")
    parser.add_argument("--repeat",type=int,default=1,choices=(1,2,3))
    args=parser.parse_args()
    OUT.mkdir(exist_ok=True)
    session="exp-"+uuid.uuid4().hex[:8]
    meta={"session":session,"date":time.strftime("%Y-%m-%dT%H:%M:%S%z"),"host":platform.platform(),
          "cpu_count":os.cpu_count(),"go":capture(["go","version"]),"compose":capture(["docker","compose","version"]),
          "docker":capture(["docker","info","--format","{{.NCPU}} CPU / {{.MemTotal}} bytes RAM / {{.Architecture}}"]),
          "profile":"Kafka 3.9.1, RF=1, one partition, acks=all; RabbitMQ 4.1.4, one durable queue, persistent, confirms, prefetch=1; synchronous producer and sequential ACK/commit; 896-byte padding, 20 warmup events per trial"}
    (OUT/"environment.json").write_text(json.dumps(meta,ensure_ascii=False,indent=2))
    summary=[]; replays=[]
    (OUT/"failures.txt").write_text("")
    def save():
        if summary:
            with (OUT/"summary.csv").open("w",newline="") as f:
                w=csv.DictWriter(f,fieldnames=list(summary[0])); w.writeheader(); w.writerows(summary)
        if replays:
            (OUT/"replay.json").write_text(json.dumps(replays,indent=2))
    # Do not mix a previous run with new measurements.
    for name in ("summary.csv","replay.json"):
        (OUT/name).unlink(missing_ok=True)
    for broker in BROKERS:
        other = "rabbitmq" if broker=="kafka" else "kafka"
        command(["docker","compose","stop",other])
        command(["docker","compose","up","-d","--wait","--wait-timeout","240",broker],timeout=300)
        specs=[("replay",30,0)]
        for repeat in range(args.repeat):
            specs.extend([(f"throughput-{repeat+1}",1000,0),(f"throughput-{repeat+1}",3000 if args.quick else 10000,0),
                          (f"latency-{repeat+1}",500,100),(f"latency-{repeat+1}",2500,500)])
        for scenario,count,rate in specs:
            print(f"[{broker}] {scenario}, N={count}, rate={rate}",flush=True)
            try:
                row,replay=trial(broker,scenario,count,rate,session)
                summary.append(row)
                if replay: replays.append(replay)
                print(row["status"],flush=True)
            except (OSError,RuntimeError,sp.SubprocessError) as e:
                with (OUT/"failures.txt").open("a") as f: f.write(f"{broker}/{scenario}/{count}/{rate}: {e}\n")
                print(f"FAILED: {e}",flush=True)
            save()
        command(["docker","compose","stop",broker])
    if not summary: raise SystemExit("No completed trial; inspect results/failures.txt")
    if any(r["status"]!="ok" for r in summary) or (OUT/"failures.txt").stat().st_size or len(replays)!=2 or any(r["status"]!="ok" for r in replays):
        raise SystemExit("Some trials incomplete; inspect results. Partial data saved.")


if __name__=="__main__":
    main()
