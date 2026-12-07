import json, re, sys
k6, gc, label = sys.argv[1], sys.argv[2], sys.argv[3]
m = json.load(open(k6))["metrics"]
d = m["http_req_duration"]
won = m.get("seckill_won", {}).get("count", 0); rej = m.get("seckill_rejected", {}).get("count", 0)
pend = m.get("seckill_pending", {}).get("count", 0)  # 结果未知，不算抢到
young = full = 0; yp = []; fp = []
for line in open(gc, encoding="utf-8", errors="replace"):
    t = re.search(r"real=([\d.]+) secs", line)
    if not t: continue
    if "Full GC" in line: full += 1; fp.append(float(t.group(1)))
    elif "[GC" in line: young += 1; yp.append(float(t.group(1)))
row = dict(label=label, qps=round(m["http_reqs"]["rate"]), avg=round(d["avg"], 1), p95=round(d["p(95)"], 1),
           p99=round(d["p(99)"], 1), won=won, pending=pend, rejected=rej,
           young_gc=young, young_gc_total_ms=round(sum(yp) * 1000, 1), young_gc_max_ms=round(max(yp) * 1000, 1) if yp else 0,
           full_gc=full, full_gc_max_ms=round(max(fp) * 1000, 1) if fp else 0)
print(json.dumps(row, ensure_ascii=False))
