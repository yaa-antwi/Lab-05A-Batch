#!/usr/bin/env python3
"""Build Nana's offline scorecard from the protected 05A promotion report.

No table writes. The first release checks current vs tagged results exactly.
Run from the 05A Spark service or run --self-test with standard Python.
"""
import argparse
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
from html import escape
import json
from pathlib import Path
import sys
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
TABLE = "lake.curated.fact_promotion_performance"
TAG = "module_5b_baseline"
MIN_WINDOWS = 3
ACTIONS = ["Consider repeating", "Review discount", "Check checkout",
           "Rework offer", "Review mixed results", "Hold decision"]
METRICS = ["views", "cart_adds", "purchases", "orders", "net_revenue"]
LABELS = ["Views", "Cart additions", "Purchase events", "Distinct orders", "Sales after discount (GHS)"]


def need(ok, reason):
    if not ok:
        raise ValueError(reason)


def number(x):
    if x is None:
        return None
    value = Decimal(str(x))
    need(value.is_finite(), "Non-finite measure")
    return value


def money(x):
    return x.quantize(Decimal(".01"), rounding=ROUND_HALF_UP)


def decide(windows, actual, base):
    if windows < MIN_WINDOWS or None in actual + base:
        return 5, "Too few comparable periods or a missing measure."
    if any(x <= 0 for x in base):
        return 5, "An ordinary-period average is zero or negative. Review the figures first."
    v, c, p, o, s = [a-b for a,b in zip(actual,base)]
    s = money(actual[-1]) - money(base[-1])
    if s > 0 and o > 0 and p > 0:
        return 0, "Orders, purchases and sales rose. Check margin and stock before repeating."
    if s < 0 and (o > 0 or p > 0):
        return 1, "More orders or purchase events coincided with lower sales. Check basket size and discount cost."
    if (v > 0 or c > 0) and p < 0 and o <= 0:
        return 2, "Interest rose while purchases fell. Check stock, delivery fees and payment failures."
    if s < 0 and o < 0 and p < 0:
        return 3, "Orders, purchases and sales fell. Review the offer and timing before another run."
    return 4, "The measures point in different directions or are flat. Check the detail before committing."


def score(row):
    actual = [number(row["promotion_"+m+("_ghs" if m=="net_revenue" else "")]) for m in METRICS]
    base = [number(row["baseline_"+m+"_per_window"]) for m in METRICS]
    windows = row["comparable_window_count"]
    need(isinstance(windows,int) and windows >= 0, "Invalid comparison count")
    need(all(x is None or x >= 0 for x in actual[:4]+base[:4]), "Negative count")
    action, reason = decide(windows, actual, base)
    delta = None if None in (actual[-1],base[-1]) else money(actual[-1])-money(base[-1])
    return dict(code=row["promo_code"], category=row["category"], start=str(row["starts_at_local"]),
                end=str(row["ends_at_local"]), windows=windows, actual=actual, baseline=base,
                decision=ACTIONS[action], reason=reason, sales_difference=delta)


def fmt(x, signed=False):
    if x is None:
        return "—"
    return format(x, "+,.2f" if signed else ",.2f")


def rank_rows(rows):
    """Rank within a category. Ties share a place, held offers have no rank."""
    for r in rows:
        a, b = r["actual"], r["baseline"]
        for i, name in [(4, "sales_change_pct"), (2, "purchase_change_pct")]:
            r[name] = None if None in (a[i], b[i]) or b[i] <= 0 else (a[i]-b[i])*100/b[i]
        r["purchases_per_100_views"] = (
            a[2]*100/a[0] if a[0] and a[2] is not None else None)
    for r in rows:
        peers = [p for p in rows if p["category"] == r["category"]
                 and p["decision"] != ACTIONS[5]]
        r["ranked_in_category"] = len(peers)
        for metric, name in [("sales_difference", "ghs_rank"), ("sales_change_pct", "pct_rank")]:
            r[name] = (None if r["decision"] == ACTIONS[5] else
                       1 + sum(p[metric] > r[metric] for p in peers))
    rows.sort(key=lambda r: (r["category"], r["ghs_rank"] or 999, r["code"]))


def from_evidence(path, report):
    """Reuse a successful Job 12 run without contacting the warehouse."""
    import hashlib
    raw = path.read_bytes()
    doc = json.loads(raw)
    need(doc["status"] == "SUCCESS" and doc["table"] == TABLE and doc["tag"] == TAG
         and doc["rows"] == 74 and doc["columns"] == 26 and doc["differences"] == 0
         and doc["minimum_windows"] == MIN_WINDOWS, "Expected successful Job 12 evidence")
    rows = doc["results"]
    need(len(rows) == 74 and len({r["code"] for r in rows}) == 74, "Expected 74 unique offers")
    for r in rows:
        need(all(isinstance(r[k],str) and r[k].strip() for k in ("code","category","start","end")),
             "Invalid promotion labels")
        a, b = ([number(v) for v in r[k]] for k in ("actual","baseline"))
        need(len(a) == len(b) == 5 and type(r["windows"]) is int and r["windows"] >= 0,
             "Invalid scorecard measures")
        action, reason = decide(r["windows"],a,b)
        delta = None if None in (a[4],b[4]) else money(a[4])-money(b[4])
        need(r["decision"] == ACTIONS[action] and number(r["sales_difference"]) == delta,
             f"Decision or sales difference mismatch for {r['code']}")
        r.update(actual=a,baseline=b,reason=reason,sales_difference=delta)
    need(Counter(r["decision"] for r in rows) == doc["action_counts"], "Action totals differ")
    report.update(source_run=doc["run_id"],source_file=path.name,
                  source_sha256=hashlib.sha256(raw).hexdigest(),
                  tagged_snapshot=doc["tagged_snapshot"],current_snapshot=doc["current_snapshot"],
                  prior_parity={"rows":74,"columns":26,"differences":0})
    print("MODE=SAVED_EVIDENCE LIVE_TABLES_CHECKED=FALSE")
    return rows


def percent(value):
    return "—" if value is None else f"{value:+.2f}%"


def place(r, key):
    return "Unranked" if r[key] is None else f"#{r[key]} of {r['ranked_in_category']}"


def render(rows):
    h = lambda s: escape(str(s), quote=True)
    def options(items):
        return "".join(f'<option>{h(x)}</option>' for x in items)
    totals = Counter(r["decision"] for r in rows)
    cards = "".join(f'<button data-choice="{h(a)}">{h(a)}<b>{totals[a]}</b></button>' for a in ACTIONS)
    body = []
    for r in rows:
        a,b = r["actual"],r["baseline"]
        details = ""
        for label, x,y in zip(LABELS,a,b):
            lift = "—" if x is None or y is None or y <= 0 else f"{(x-y)*100/y:+.2f}%"
            details += f'<tr><th>{label}</th><td>{fmt(x)}</td><td>{fmt(y)}</td><td>{lift}</td></tr>'
        body.append(f"""<details data-action="{h(r['decision'])}" data-cat="{h(r['category'])}" data-ghs="{r['ghs_rank'] or 999}" data-pct="{r['pct_rank'] or 999}">
<summary><span><strong>{h(r['code'])}</strong><small>{h(r['category'])} · {h(r['start'][:10])}</small></span>
<span>{h(r['decision'])}<small>{r['windows']} comparisons</small></span>
<span>{percent(r['purchase_change_pct'])}<small>Purchases</small></span>
<span>{percent(r['sales_change_pct'])}<small>{place(r,'pct_rank')}</small></span>
<strong class="{'neg' if (r['sales_difference'] or 0)<0 else 'pos'}">{fmt(r['sales_difference'],True)}<small>{place(r,'ghs_rank')}</small></strong></summary>
<section><strong>{h(r['reason'])}</strong><p>{h(r['start'])} to {h(r['end'])} local time · {r['windows']} comparable periods</p>
<p>Purchase events per 100 views &nbsp; <b>{fmt(r['purchases_per_100_views'])}</b></p>
<table><thead><tr><th>Measure</th><th>Promotion</th><th>Ordinary average</th><th>Change</th></tr></thead><tbody>{details}</tbody></table></section></details>""")
    return PAGE.replace("@CARDS@",cards).replace("@ACTIONS@",options(ACTIONS)).replace(
        "@CATS@",options(sorted({r["category"] for r in rows}))).replace("@BODY@","".join(body))


PAGE = """<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Kloud Kart | Promotion decisions</title>
<style>
*{box-sizing:border-box}body{margin:0 auto;padding:32px 4%;max-width:1280px;background:#f6f6ef;color:#163832;font:16px/1.5 system-ui;font-variant-numeric:tabular-nums}
header{background:#103c34;color:white;padding:26px 30px;border-radius:16px}header b{color:#bcdf97;letter-spacing:2px;font-size:12px}
h1{font:normal clamp(25px,4vw,40px) Georgia;margin:8px 0}p{margin:8px 0;max-width:90ch}
nav{display:grid;grid-template-columns:repeat(6,1fr);gap:8px;margin:20px 0}
button,select,input{font:inherit;border:1px solid #cbd7cc;background:white;color:inherit;border-radius:8px;padding:10px}
button{cursor:pointer;text-align:left;font-size:14px}button:hover,button[aria-pressed=true]{background:#d7efbc}button b{display:block;font-size:24px}
aside{display:flex;gap:10px;align-items:center;flex-wrap:wrap;margin-bottom:18px}aside strong{margin-left:auto}
main,section{overflow:auto}article{min-width:830px}details{background:white;border-bottom:1px solid #dde5de}
summary,.head{display:grid;grid-template-columns:1.55fr 1.25fr 1fr 1fr 1fr;gap:8px;align-items:center;padding:14px;text-align:right}
summary{cursor:pointer}summary:hover{background:#edf4ea}summary>*:nth-child(-n+2),.head>*:nth-child(-n+2),th:first-child{text-align:left}
small{display:block;color:#526963}summary strong:first-child:before{content:"+  "}details[open] summary strong:first-child:before{content:"−  "}
.head{background:#deeadf;font-size:14px}.neg{color:#9d3922}.pos{color:#175d4b}section{padding:16px 28px;background:#f0f5ef}
table{width:100%;text-align:right;border-collapse:collapse}td,th{padding:6px;border-bottom:1px solid #dae3db}
footer{font-size:14px;margin:22px 0} @media(max-width:900px){nav{grid-template-columns:repeat(3,1fr)}}
@media print{nav,aside{display:none}article{min-width:0}body{font-size:10px;padding:0}details{break-inside:avoid}}
</style>
<header><b>KLOUD KART &nbsp; / &nbsp; OPERATIONS</b><h1>Which promotions should we repeat?</h1>
<p>Compare sales after discount with ordinary periods in the same category, on the same weekday and at the same time for the same duration. Open any promotion to see the figures behind the recommendation.</p></header>
<nav>@CARDS@</nav><aside>
<select id="act" aria-label="Action"><option value="">All actions</option>@ACTIONS@</select>
<select id="cat" aria-label="Category"><option value="">All categories</option>@CATS@</select>
<select id="sort" aria-label="Rank within category"><option value="ghs">Rank by GHS gain</option><option value="pct">Rank by sales growth %</option></select>
<label><input id="leaders" type="checkbox"> Category leaders only</label>
<input id="query" aria-label="Promotion code" placeholder="Find a promotion">
<button id="reset">Clear filters</button><strong id="total" aria-live="polite"></strong></aside>
<p>Ranks compare offers within each category. Equal results share a rank. Filters keep original ranks. Sales include pending and returned lines and exclude cancellations. They do not measure profit or settled cash.</p>
<main><article><div class="head"><span>Promotion</span><span>Next action</span><span>Purchase change</span><span>Sales change</span><span>Gain (GHS)</span></div>@BODY@</article></main>
<footer><p>Purchase events count shopper actions. Orders count distinct non-cancelled orders. Differences describe what happened during the offer. Other factors may have influenced the result.</p>
<p>Hold decisions with fewer than three comparisons, missing figures or non-positive ordinary averages. A dash means unavailable. Do not add promotion figures together because periods may overlap.</p></footer>
<script>
const el=id=>document.getElementById(id),act=el('act'),cat=el('cat'),q=el('query');
const cards=[...document.querySelectorAll('nav button')],rows=[...document.querySelectorAll('details')];
function update(){
const key=el('sort').value, list=document.querySelector('article');
rows.sort((a,b)=>a.dataset.cat.localeCompare(b.dataset.cat)||a.dataset[key]-b.dataset[key]||a.querySelector('strong').textContent.localeCompare(b.querySelector('strong').textContent));
for(const r of rows)list.appendChild(r);
let n=0;for(const r of rows){r.hidden=!!((el('leaders').checked&&r.dataset[key]!=='1')||(act.value&&r.dataset.action!==act.value)||(cat.value&&r.dataset.cat!==cat.value)||!r.querySelector('strong').textContent.toLowerCase().includes(q.value.trim().toLowerCase()));if(!r.hidden)n++}
el('total').textContent=n+' of '+rows.length+' promotions';for(const c of cards)c.setAttribute('aria-pressed',c.dataset.choice===act.value)}
for(const c of cards)c.onclick=()=>{act.value=c.dataset.choice===act.value?'':c.dataset.choice;update()};
for(const f of [act,cat,q,el('sort'),el('leaders')])f.oninput=update;el('reset').onclick=()=>{act.value=cat.value=q.value='';el('sort').value='ghs';el('leaders').checked=false;update()};update()
</script></html>"""


def compare(old, new):
    need(len(old)==len(new)==74, "Expected 74 rows in each snapshot")
    def index(rows):
        result = {r["promo_code"]:r for r in rows}
        need(len(result)==74 and all(isinstance(k,str) and k.strip() for k in result),
             "Duplicate or blank promotion code")
        return result
    left,right = index(old),index(new)
    changed = sorted(k for k in left.keys() | right.keys() if left.get(k)!=right.get(k))
    need(not changed, f"Promotion values differ for {changed}. Investigate before sharing.")


def read(s, report):
    from common.iceberg_checks import current_snapshot, require_warehouse
    require_warehouse(s)
    doc = json.loads((ROOT/"evidence"/"module_5b_baseline.json").read_bytes())
    need(doc["reconciliation_status"]=="PASS" and doc["warehouse"]=="/home/jovyan/lake/warehouse",
         "Unexpected Job 09 evidence")
    saved = str(doc["snapshots"][TABLE])
    def check_tag():
        s.catalog.refreshTable(TABLE)
        refs = s.table(TABLE+".refs").where(f"name = '{TAG}'").take(2)
        need(len(refs)==1 and refs[0]["type"].upper()=="TAG" and str(refs[0]["snapshot_id"])==saved,
             "5B tag missing or differs from Job 09")
    check_tag()
    head = str(current_snapshot(s,TABLE))
    report.update(tagged_snapshot=saved, current_snapshot=head)
    def frame(sid):
        return s.read.option("versionAsOf",sid).table(TABLE)
    old,new = frame(saved),frame(head)
    need(len(old.columns)==26 and old.dtypes==new.dtypes, "Expected matching 26-column schemas")
    def scorecard_rows(frame):
        return [r.asDict() for r in frame.take(75)]
    rows = scorecard_rows(new)
    compare(scorecard_rows(old),rows)
    check_tag()
    need(str(current_snapshot(s,TABLE))==head,"Current snapshot changed during comparison")
    report.update(rows=74,columns=26,differences=0)
    print("PROMOTION_PARITY rows=74 columns=26 differences=0")
    return rows


def live_rows(run, report):
    from common.write_guard import pipeline_access
    from common.spark_session import build_spark_session,stop_spark_session
    from common.iceberg_checks import current_snapshot
    with pipeline_access(run,read_only=True) as guard:
        s = build_spark_session("05A-Promotion-Scorecard")
        try:
            guard.watch([TABLE],lambda t:current_snapshot(s,t))
            rows = [score(r) for r in read(s,report)]
            guard.finish()
        finally:
            stop_spark_session(s)
    return rows


def main(path):
    run = "scorecard_"+uuid4().hex
    evidence = ROOT/"evidence"/(run+".json")
    output = ROOT/"outputs"/run/"promotion_scorecard.html"
    report = dict(run_id=run,status="FAIL",created_at=datetime.now(timezone.utc).isoformat(),
                  table=TABLE,tag=TAG,minimum_windows=MIN_WINDOWS)
    try:
        rows = from_evidence(path, report) if path else live_rows(run, report)
        rank_rows(rows)
        for r in rows:
            if 1 in (r["ghs_rank"],r["pct_rank"]):
                print(f"{r['category']} | {r['code']} | GHS {fmt(r['sales_difference'],True)} "
                      f"({place(r,'ghs_rank')}) | growth {percent(r['sales_change_pct'])} "
                      f"({place(r,'pct_rank')})")
        counts = Counter(r["decision"] for r in rows)
        output.parent.mkdir(parents=True,exist_ok=False)
        output.write_text(render(rows),encoding="utf-8")
        report.update(status="SUCCESS",action_counts=counts,results=rows,output=str(output.relative_to(ROOT)))
        for a in ACTIONS:
            print(f"{a} = {counts[a]}")
        print(f"SCORECARD={output}")
    except BaseException as exc:
        report["error"]=str(exc)
        raise
    finally:
        with evidence.open("x",encoding="utf-8") as f:
            json.dump(report,f,indent=2,default=str)
        print(f"EVIDENCE={evidence}")
        print("STATUS="+report["status"])


def self_test():
    normal = [Decimal(10)]*5
    for expected,values in enumerate([[10,10,11,11,11],[10,10,11,11,9],[11,10,9,9,10],
                                      [10,10,9,9,9],[10]*5,[10]*5]):
        need(decide(2 if expected==5 else 3,list(map(Decimal,values)),normal)[0]==expected,
             f"Unexpected action {expected}")
    for v in [None,Decimal(0)]:
        need(decide(3,normal,normal[:4]+[v])[0]==5,"Expected hold")
    records=[dict(promo_code=str(i),value=i) for i in range(74)]
    compare(records,records[::-1])
    for bad in [records[:-1],records[:-1]+[records[0]],records[:-1]+[dict(promo_code="73",value=0)]]:
        try:
            compare(records,bad)
        except ValueError:
            continue
        raise AssertionError("Bad comparison passed")
    sample=[]
    for code,cat,sales,normal_sales in [("A","X",1100,1000),("B","X",60,20),
                                        ("C","X",60,20),("D","Y",30,20),("E","X",2000,0)]:
        a,b=normal[:4]+[Decimal(sales)],normal[:4]+[Decimal(normal_sales)]
        sample.append(dict(code=code,category=cat,actual=a,baseline=b,
                           decision=ACTIONS[decide(3,a,b)[0]],sales_difference=sales-normal_sales))
    rank_rows(sample)
    need({r["code"]:(r["ghs_rank"],r["pct_rank"]) for r in sample} ==
         {"A":(1,3),"B":(2,1),"C":(2,1),"D":(1,1),"E":(None,None)}, "Ranking failure")
    print("SELF_TEST=PASS")


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--self-test",action="store_true")
    parser.add_argument("--from-evidence",type=Path,help="Rank an existing Job 12 evidence JSON offline")
    args=parser.parse_args()
    if args.self_test:
        self_test()
    else:
        main(args.from_evidence)
