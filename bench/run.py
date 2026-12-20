"""Local SQL Server and RabbitMQ ledger load and failure checks."""
import argparse
import json
import os
from pathlib import Path
import secrets
import statistics
import subprocess
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
BASE = "http://127.0.0.1:18771"
CLOCK = time.perf_counter


def request(path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = Request(BASE + path, data, method="GET" if body is None else "PUT",
                  headers={"Content-Type": "application/json"} if data else {})
    with urlopen(req, timeout=5) as res:
        return json.load(res)


def verify(prefix):
    return request("/verification?" + urlencode({"prefix": prefix}))


def expected(n, online=True):
    return {"payments": n, "entries": 2*n, "net": 0, "unbalanced": 0, "pending": 0 if online else n, "receipts": n if online else 0}


def drain(prefix, count, start):
    while CLOCK() - start < 150:
        if verify(prefix) == expected(count):
            return round(CLOCK() - start, 3)
        time.sleep(.2)
    raise RuntimeError(f"Outbox did not drain: {verify(prefix)}")


def load(exe, prefix, n, dup=False, online=True):
    begin = CLOCK()
    raw = subprocess.check_output([str(exe), "run", "--quiet", "--env", f"COUNT={n}",
                                  "--env", f"PREFIX={prefix}", "--env", f"DUPLICATE={int(dup)}",
                                  str(ROOT/"bench/payments.js")], text=True, timeout=140)
    m = json.loads(raw)["metrics"]
    count = 1 if dup else n
    took = drain(prefix, count, begin) if online else None
    inventory = verify(prefix)
    assert inventory == expected(count, online), inventory
    return dict(http_requests=m["http_reqs"]["values"]["count"], rps=round(m["http_reqs"]["values"]["rate"],2),
                ms={k:round(v,3) for k,v in m["http_req_duration"]["values"].items()},
                launch_to_balanced_receipt_s=took, **inventory)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--k6", type=Path, required=True)
    args = ap.parse_args()
    k6 = args.k6.resolve()
    tag = secrets.token_hex(8)
    prefix = "lab-"+tag+"-"
    project = "ledgerlab"+tag
    env = {**os.environ, "LEDGER_SQL_PASSWORD": "LabAa1!"+secrets.token_hex(21),
           "LEDGER_RABBIT_PASSWORD": secrets.token_hex(25)}
    dc = ["docker","compose","-p",project]
    dll = ROOT/"bin/Release/net11.0/Ledger.dll"

    def compose(*parts):
        return subprocess.run(dc + list(parts), env=env, cwd=ROOT, timeout=120, check=True,
                              stdout=subprocess.DEVNULL)

    def app_ready(log, limit=80):
        expires = CLOCK()+limit
        while CLOCK()<expires:
            proc = subprocess.Popen(["dotnet", str(dll)], cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)
            for _ in range(30):
                if proc.poll() is not None:
                    break
                try:
                    if request("/health")["sql"] == "ready":
                        return proc
                except (OSError, URLError):
                    time.sleep(.2)
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=10)
            time.sleep(.4)
        raise RuntimeError("Ledger did not start; see bench/server.log")

    report = {"k6_vus":20,"sql":"SQL Server 2022 Developer","rabbit":"RabbitMQ 4.1"}
    process = None
    try:
        try:
            request("/health")
        except (OSError, URLError):
            pass
        else:
            raise RuntimeError("Port 18771 already serves a ledger")
        compose("up", "-d")
        with (ROOT/"bench/server.log").open("w", encoding="utf8") as log:
            process = app_ready(log)
            load(k6,prefix+"warm-",100)
            report["unique"] = [load(k6,prefix+tag+"-",1000) for tag in ("one","two","three")]
            report["duplicate_http"] = load(k6,prefix+"repeat-",1000,dup=True)
            pay_id = prefix+"repeat-0"
            try:
                request("/payments/"+pay_id, {"from":"payer","to":"merchant","amountMinor":456})
                raise RuntimeError("Expected conflict on changed payload")
            except HTTPError as error:
                assert error.code==409
            print(json.dumps(report),flush=True)
            compose("stop","rabbit")
            report["rabbit_offline"] = load(k6,prefix+"down-",200,online=False)
            process.kill()
            process.wait(timeout=10)
            start=CLOCK()
            compose("start","rabbit")
            process=app_ready(log)
            report["restart_to_verified_s"]=drain(prefix+"down-",200,start)
            report["after_restart"]=verify(prefix+"down-")

            subprocess.run(["dotnet",str(dll),"--replay",pay_id],cwd=ROOT,env=env,check=True,timeout=50)
            deadline=CLOCK()+40
            while CLOCK()<deadline:
                raw=subprocess.check_output(dc+["exec","-T","rabbit","rabbitmqctl","-q","list_queues","name",
                                                  "messages_ready","messages_unacknowledged"],env=env,cwd=ROOT,text=True,timeout=20)
                if any(line.split()==["ledger.committed.v1","0","0"] for line in raw.splitlines()):
                    break
                time.sleep(.2)
            else:
                raise RuntimeError("Redelivered RabbitMQ events did not drain")
            assert verify(prefix+"repeat-")==expected(1)
            report["duplicate_amqp"]={"messages_sent":100,"remaining_messages":0,"receipts":1}
            report["median_p95_ms"]=statistics.median(x["ms"]["p(95)"] for x in report["unique"])
    finally:
        if process is not None and process.poll() is None:
            process.kill()
            process.wait(timeout=10)
        compose("stop")
    (ROOT/"docs/results.json").write_text(json.dumps(report,indent=2)+"\n",encoding="utf8")
    print(json.dumps(report))


if __name__=="__main__":
    main()
