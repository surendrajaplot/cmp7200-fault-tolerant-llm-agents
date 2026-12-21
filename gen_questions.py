"""Generate a large question set from 12 templates (objective O2).

Every question gets:
  * the exact answer, computed by SQL using only data before its as-of time;
  * a "plausible wrong" answer, computed by the same SQL over the neighbouring
    period. The simulator uses it when an agent makes a mistake, so wrong answers
    look like real agent errors (right shape, wrong number), not random noise.

Run:  python gen_questions.py retail.db  ->  questions_v2.json
"""
import json, random, sqlite3, sys
from agents import correct
from datetime import date

random.seed(7200)
DB = sys.argv[1] if len(sys.argv) > 1 else "retail.db"
con = sqlite3.connect(DB)

COUNTRIES = ["United Kingdom", "EIRE", "Netherlands", "Germany", "France", "Australia", "Spain", "Switzerland", "Belgium", "Portugal"]
PRODUCTS = {"22423": "Regency cakestand 3 tier", "85123A": "white hanging heart T-light holder", "85099B": "jumbo bag red retrospot",
            "84879": "assorted colour bird ornament", "22086": "paper chain kit 50's Christmas", "47566": "party bunting",
            "79321": "chilli lights", "22197": "popcorn holder"}
MONTHS = [f"{y}-{m:02d}" for y in (2010, 2011) for m in range(1, 13) if not (y == 2011 and m == 12)]   # full months only
QUARTERS = [(y, q) for y in (2010, 2011) for q in (1, 2, 3, 4) if not (y == 2011 and q == 4)]
MNAME = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"]

def m_bounds(m):
    y, mo = map(int, m.split("-")); ny, nm = (y + 1, 1) if mo == 12 else (y, mo + 1)
    return f"{y}-{mo:02d}-01", f"{ny}-{nm:02d}-01"
def m_prev(m):
    y, mo = map(int, m.split("-")); return f"{y-1}-12" if mo == 1 else f"{y}-{mo-1:02d}"
def m_text(m):
    y, mo = map(int, m.split("-")); return f"{MNAME[mo-1]} {y}"
def q_bounds(y, q):
    s = date(y, 3 * q - 2, 1); e = date(y + 1, 1, 1) if q == 4 else date(y, 3 * q + 1, 1)
    return s.isoformat(), e.isoformat()
def q_prev(y, q): return (y - 1, 4) if q == 1 else (y, q - 1)

# ------------------------------------------------------------------ templates
# Each returns (question, sql, as_of). The wrong variant reuses the same template on the previous period.
def A1(c, m):
    s, e = m_bounds(m)
    return (f"What was the total revenue from customers in {c} in {m_text(m)}?",
            f"SELECT ROUND(SUM(revenue),2) FROM sales WHERE country='{c}' AND invoice_date>='{s}' AND invoice_date<'{e}'", e)
def A2(m):
    s, e = m_bounds(m)
    return (f"How many distinct customers made at least one purchase in {m_text(m)}?",
            f"SELECT COUNT(DISTINCT customer_id) FROM sales WHERE customer_id IS NOT NULL AND invoice_date>='{s}' AND invoice_date<'{e}'", e)
def A3(c, y, q):
    s, e = q_bounds(y, q)
    return (f"What was the average order value (revenue per invoice) for customers in {c} in Q{q} {y}?",
            f"SELECT ROUND(AVG(v),2) FROM (SELECT invoice, SUM(revenue) v FROM sales WHERE country='{c}' AND invoice_date>='{s}' AND invoice_date<'{e}' GROUP BY invoice)", e)
def A4(p, m):
    s, e = m_bounds(m)
    return (f"How many units of product {p} ({PRODUCTS[p]}) were sold in {m_text(m)}?",
            f"SELECT SUM(quantity) FROM sales WHERE stock_code='{p}' AND invoice_date>='{s}' AND invoice_date<'{e}'", e)
def T1(m):
    a, b = m_bounds(m_prev(m)); _, e = m_bounds(m)
    return (f"By what percentage did total revenue change from {m_text(m_prev(m))} to {m_text(m)}?",
            f"SELECT ROUND(100.0*(n-o)/o,2) FROM (SELECT SUM(CASE WHEN invoice_date>='{a}' AND invoice_date<'{b}' THEN revenue END) o, "
            f"SUM(CASE WHEN invoice_date>='{b}' AND invoice_date<'{e}' THEN revenue END) n FROM sales)", e)
def T2(c, y, h):
    s, e = (f"{y}-01-01", f"{y}-07-01") if h == 1 else (f"{y}-07-01", f"{y+1}-01-01")
    return (f"In the {'first' if h == 1 else 'second'} half of {y}, which month had the highest revenue from {c}, and what was it?",
            f"SELECT substr(invoice_date,1,7) m, ROUND(SUM(revenue),2) r FROM sales WHERE country='{c}' AND invoice_date>='{s}' AND invoice_date<'{e}' GROUP BY m ORDER BY r DESC LIMIT 1", e)
def T3(c, y, q):
    a, b = q_bounds(y - 1, q); s, e = q_bounds(y, q)
    return (f"By what percentage did revenue from {c} change from Q{q} {y-1} to Q{q} {y}?",
            f"SELECT ROUND(100.0*(n-o)/o,2) FROM (SELECT SUM(CASE WHEN invoice_date>='{a}' AND invoice_date<'{b}' THEN revenue END) o, "
            f"SUM(CASE WHEN invoice_date>='{s}' AND invoice_date<'{e}' THEN revenue END) n FROM sales WHERE country='{c}')", e)
def K1(m):
    s, e = m_bounds(m)
    return (f"What were the top 3 products (stock codes) by revenue in {m_text(m)}?",
            f"SELECT stock_code, ROUND(SUM(revenue),2) r FROM sales WHERE invoice_date>='{s}' AND invoice_date<'{e}' GROUP BY stock_code ORDER BY r DESC LIMIT 4", e)
def K2(y, q):
    s, e = q_bounds(y, q)
    return (f"Excluding the UK, which 3 countries had the highest revenue in Q{q} {y}?",
            f"SELECT country, ROUND(SUM(revenue),2) r FROM sales WHERE country<>'United Kingdom' AND invoice_date>='{s}' AND invoice_date<'{e}' GROUP BY country ORDER BY r DESC LIMIT 4", e)
def K3(y, q):
    s, e = q_bounds(y, q)
    return (f"Which 3 customers placed the most orders (invoices) in Q{q} {y}?",
            f"SELECT customer_id, COUNT(DISTINCT invoice) n FROM sales WHERE customer_id IS NOT NULL AND invoice_date>='{s}' AND invoice_date<'{e}' GROUP BY customer_id ORDER BY n DESC, customer_id LIMIT 4", e)
def N1(y, q):
    s, e = q_bounds(y, q)
    return (f"In Q{q} {y}, on how many trading days was daily revenue more than two standard deviations above the daily mean?",
            f"WITH d AS (SELECT substr(invoice_date,1,10) day, SUM(revenue) r FROM sales WHERE invoice_date>='{s}' AND invoice_date<'{e}' GROUP BY day), "
            f"s AS (SELECT AVG(r) m, SQRT(AVG(r*r)-AVG(r)*AVG(r)) sd FROM d) SELECT COUNT(*) FROM d, s WHERE r > m + 2*sd", e)
def N2(m):
    s, e = m_bounds(m)
    return (f"How many invoices in {m_text(m)} had a total value more than three standard deviations above the mean invoice value?",
            f"WITH i AS (SELECT invoice, SUM(revenue) v FROM sales WHERE invoice_date>='{s}' AND invoice_date<'{e}' GROUP BY invoice), "
            f"s AS (SELECT AVG(v) m, SQRT(AVG(v*v)-AVG(v)*AVG(v)) sd FROM i) SELECT COUNT(*) FROM i, s WHERE v > m + 3*sd", e)

# (template, type, shape, list of (args, wrong_args))
M2 = MONTHS[1:]                         # months with a previous month in the data
Q2 = [yq for yq in QUARTERS if yq != (2010, 1)]
SPEC = [
    (A1, "aggregation", "single", [((c, m), (c, m_prev(m))) for c in COUNTRIES for m in M2]),
    (A2, "aggregation", "single", [((m,), (m_prev(m),)) for m in M2]),
    (A3, "aggregation", "chain",  [((c, *yq), (c, *q_prev(*yq))) for c in COUNTRIES for yq in Q2]),
    (A4, "aggregation", "single", [((p, m), (p, m_prev(m))) for p in PRODUCTS for m in M2]),
    (T1, "trend", "chain",        [((m,), (m_prev(m),)) for m in MONTHS[2:]]),
    (T2, "trend", "branch",       [((c, y, h), (c, y, 3 - h) if h == 2 else (c, y - 1, 2)) for c in COUNTRIES for y in (2010, 2011) for h in (1, 2)
                                    if not (y == 2010 and h == 1)]),
    (T3, "trend", "chain",        [((c, 2011, q), (c, 2011, q - 1)) for c in COUNTRIES for q in (2, 3)]),
    (K1, "top-k", "branch",       [((m,), (m_prev(m),)) for m in M2]),
    (K2, "top-k", "branch",       [((*yq,), (*q_prev(*yq),)) for yq in Q2]),
    (K3, "top-k", "branch",       [((*yq,), (*q_prev(*yq),)) for yq in Q2]),
    (N1, "anomaly", "chain",      [((*yq,), (*q_prev(*yq),)) for yq in Q2]),
    (N2, "anomaly", "chain",      [((m,), (m_prev(m),)) for m in M2]),
]
PER_TEMPLATE = 20

def run(sql):
    rows = con.execute(sql).fetchall()
    return rows[0][0] if len(rows) == 1 and len(rows[0]) == 1 else [list(r) for r in rows]

def usable(ans, k=None):
    if ans in (None, [], 0, 0.0): return False
    if isinstance(ans, list):
        if any(v is None for r in ans for v in r): return False
        if k and (len(ans) < k or (len(ans) > k and ans[k - 1][1] == ans[k][1])): return False   # tie at the cut-off
    return True

out = []
for fn, typ, shape, combos in SPEC:
    random.shuffle(combos); kept = 0
    k = 3 if typ == "top-k" else None
    for args, wargs in combos:
        if kept == PER_TEMPLATE: break
        q, sql, as_of = fn(*args); _, wsql, _ = fn(*wargs)
        ans, wrong = run(sql), run(wsql)
        if not (usable(ans, k) and usable(wrong)): continue
        if k: ans, wrong = ans[:k], wrong[:k]
        if ans == wrong or correct(wrong, ans): continue          # the wrong answer must really be wrong
        kept += 1
        out.append(dict(id=f"{fn.__name__}-{kept:02d}", template=fn.__name__, type=typ, shape=shape, as_of=f"{as_of} 00:00:00",
                        question=q, sql=sql, answer=ans, wrong_sql=wsql, wrong_answer=wrong))

# development / held-out split: one third of each template for development
for t in {q["template"] for q in out}:
    group = [q for q in out if q["template"] == t]
    for i, q in enumerate(group): q["split"] = "dev" if i % 3 == 0 else "test"

json.dump(out, open("questions_v2.json", "w"), indent=1, default=str)
from collections import Counter
print(len(out), "questions")
print(Counter(q["type"] for q in out)); print(Counter(q["shape"] for q in out)); print(Counter(q["split"] for q in out))
print(Counter(q["template"] for q in out))
