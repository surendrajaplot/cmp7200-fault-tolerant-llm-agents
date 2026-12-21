"""Independent check: recompute one question per template with pandas (no SQL logic reused)."""
import json, re, sqlite3, pandas as pd
from agents import correct
S = pd.read_sql("select * from sales", sqlite3.connect("retail.db")); S["d"] = pd.to_datetime(S.invoice_date)
Q = json.load(open("questions_v2.json")); MN = "January February March April May June July August September October November December".split()
def month(txt):
    m = re.search(r"(%s) (\d{4})" % "|".join(MN), txt); y, mo = int(m.group(2)), MN.index(m.group(1)) + 1
    return pd.Timestamp(y, mo, 1), pd.Timestamp(y, mo, 1) + pd.offsets.MonthBegin(1)
def quarter(txt, which=-1):
    y, q = [(int(b), int(a)) for a, b in re.findall(r"Q(\d) (\d{4})", txt)][which]
    s = pd.Timestamp(y, 3 * q - 2, 1); return s, s + pd.offsets.QuarterBegin(1, startingMonth=1)
def win(s, e, df=S): return df[(df.d >= s) & (df.d < e)]
def country(txt):
    for c in ["United Kingdom", "EIRE", "Netherlands", "Germany", "France", "Australia", "Spain", "Switzerland", "Belgium", "Portugal"]:
        if c in txt: return c
def calc(q):
    t, x = q["template"], q["question"]
    if t == "A1": return round(win(*month(x), S[S.country == country(x)]).revenue.sum(), 2)
    if t == "A2": return win(*month(x)).customer_id.dropna().nunique()
    if t == "A3": return round(win(*quarter(x), S[S.country == country(x)]).groupby("invoice").revenue.sum().mean(), 2)
    if t == "A4": return int(win(*month(x), S[S.stock_code == re.search(r"product (\w+)", x).group(1)]).quantity.sum())
    if t == "T1":
        a = month(x.split(" to ")[0]); b = month(x.split(" to ")[1]); o, n = win(*a).revenue.sum(), win(*b).revenue.sum()
        return round(100 * (n - o) / o, 2)
    if t == "T2":
        y = int(re.search(r"of (\d{4})", x).group(1)); s = pd.Timestamp(y, 1 if "first" in x else 7, 1)
        g = win(s, s + pd.DateOffset(months=6), S[S.country == country(x)]); g = g.groupby(g.d.dt.strftime("%Y-%m")).revenue.sum()
        return [[g.idxmax(), round(g.max(), 2)]]
    if t == "T3":
        c = S[S.country == country(x)]; o = win(*quarter(x, 0), c).revenue.sum(); n = win(*quarter(x, 1), c).revenue.sum()
        return round(100 * (n - o) / o, 2)
    if t in ("K1", "K2", "K3"):
        g = win(*(month(x) if t == "K1" else quarter(x)))
        if t == "K2": g = g[g.country != "United Kingdom"]
        r = (g.groupby("stock_code").revenue.sum() if t == "K1" else g.groupby("country").revenue.sum() if t == "K2"
             else g.dropna(subset=["customer_id"]).groupby("customer_id").invoice.nunique())
        r = r.sort_values(ascending=False).head(3); return [[int(k) if t == "K3" else k, v] for k, v in r.items()]
    if t == "N1":
        d = win(*quarter(x)); d = d.groupby(d.d.dt.date).revenue.sum(); return int((d > d.mean() + 2 * d.std(ddof=0)).sum())
    if t == "N2":
        i = win(*month(x)).groupby("invoice").revenue.sum(); return int((i > i.mean() + 3 * i.std(ddof=0)).sum())
seen, ok = set(), 0
for q in Q:
    if q["template"] in seen: continue
    seen.add(q["template"]); v = calc(q); good = correct(v, q["answer"]); ok += good
    print(f"{q['id']:6s} SQL={str(q['answer'])[:45]:46s} pandas={str(v)[:45]:46s} {'MATCH' if good else 'DIFF'}")
print(f"{ok}/{len(seen)} match")
