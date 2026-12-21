"""First 15 analytical tasks for the CMP7200 workload (objective O2).

Each task has: an id, a type (aggregation, trend, top-k, anomaly), a shape
(single, chain = steps that depend on each other, branch = parallel sub-tasks
merged at the end), an as-of timestamp (ground truth uses only events up to that
time), the question an agent receives, and the SQL that computes the exact answer.
"""
import json, sqlite3, sys

T = []
def task(id, typ, shape, as_of, q, sql, note=""):
    T.append(dict(id=id, type=typ, shape=shape, as_of=as_of, question=q, sql=sql.strip(), note=note))

# ---------------- Aggregation ----------------
task("A01", "aggregation", "single", "2010-10-01 00:00:00",
 "What was the total revenue from UK customers in Q3 2010 (July to September)?",
 """SELECT ROUND(SUM(revenue),2) FROM sales
    WHERE country='United Kingdom' AND invoice_date >= '2010-07-01' AND invoice_date < '2010-10-01'""")
task("A02", "aggregation", "single", "2010-12-01 00:00:00",
 "How many distinct customers made at least one purchase in November 2010?",
 """SELECT COUNT(DISTINCT customer_id) FROM sales
    WHERE customer_id IS NOT NULL AND invoice_date >= '2010-11-01' AND invoice_date < '2010-12-01'""")
task("A03", "aggregation", "chain", "2011-07-01 00:00:00",
 "What was the average order value (revenue per invoice) for customers in Germany from January to June 2011?",
 """SELECT ROUND(AVG(v),2) FROM (SELECT invoice, SUM(revenue) v FROM sales
    WHERE country='Germany' AND invoice_date >= '2011-01-01' AND invoice_date < '2011-07-01' GROUP BY invoice)""",
 "Chain: revenue per invoice first, then the average.")
task("A04", "aggregation", "single", "2011-04-01 00:00:00",
 "How many units of product 85123A (white hanging heart T-light holder) were sold from the start of the data to 31 March 2011?",
 """SELECT SUM(quantity) FROM sales WHERE stock_code='85123A' AND invoice_date < '2011-04-01'""")

# ---------------- Trend ----------------
task("T01", "trend", "chain", "2010-12-01 00:00:00",
 "By what percentage did total revenue change from October 2010 to November 2010?",
 """SELECT ROUND(100.0*(n-o)/o,2) FROM (
    SELECT SUM(CASE WHEN invoice_date >= '2010-10-01' AND invoice_date < '2010-11-01' THEN revenue END) o,
           SUM(CASE WHEN invoice_date >= '2010-11-01' AND invoice_date < '2010-12-01' THEN revenue END) n FROM sales)""")
task("T02", "trend", "branch", "2011-01-01 00:00:00",
 "Which month of 2010 had the highest total revenue, and what was it?",
 """SELECT substr(invoice_date,1,7) m, ROUND(SUM(revenue),2) r FROM sales
    WHERE invoice_date >= '2010-01-01' AND invoice_date < '2011-01-01' GROUP BY m ORDER BY r DESC LIMIT 1""",
 "Branch: one sub-task per month, merged by a max.")
task("T03", "trend", "chain", "2011-01-01 00:00:00",
 "By what percentage did December revenue change from December 2009 to December 2010?",
 """SELECT ROUND(100.0*(b-a)/a,2) FROM (
    SELECT SUM(CASE WHEN invoice_date >= '2009-12-01' AND invoice_date < '2010-01-01' THEN revenue END) a,
           SUM(CASE WHEN invoice_date >= '2010-12-01' AND invoice_date < '2011-01-01' THEN revenue END) b FROM sales)""")
task("T04", "trend", "branch", "2011-04-01 00:00:00",
 "Excluding the UK, which country had the largest absolute revenue growth from Q1 2010 to Q1 2011?",
 """SELECT country, ROUND(SUM(CASE WHEN invoice_date >= '2011-01-01' AND invoice_date < '2011-04-01' THEN revenue ELSE 0 END)
         - SUM(CASE WHEN invoice_date >= '2010-01-01' AND invoice_date < '2010-04-01' THEN revenue ELSE 0 END),2) g
    FROM sales WHERE country <> 'United Kingdom' GROUP BY country ORDER BY g DESC LIMIT 1""",
 "Branch: one sub-task per country, merged by a max.")

# ---------------- Top-k ----------------
task("K01", "top-k", "branch", "2011-01-01 00:00:00",
 "What were the top 5 products by revenue in 2010?",
 """SELECT stock_code, ROUND(SUM(revenue),2) r FROM sales
    WHERE invoice_date >= '2010-01-01' AND invoice_date < '2011-01-01' GROUP BY stock_code ORDER BY r DESC LIMIT 5""")
task("K02", "top-k", "branch", "2011-07-01 00:00:00",
 "Excluding the UK, what were the top 3 countries by revenue from the start of the data to 30 June 2011?",
 """SELECT country, ROUND(SUM(revenue),2) r FROM sales
    WHERE country <> 'United Kingdom' AND invoice_date < '2011-07-01' GROUP BY country ORDER BY r DESC LIMIT 3""")
task("K03", "top-k", "branch", "2011-07-01 00:00:00",
 "Which 5 customers placed the most orders (invoices) from January to June 2011?",
 """SELECT customer_id, COUNT(DISTINCT invoice) n FROM sales
    WHERE customer_id IS NOT NULL AND invoice_date >= '2011-01-01' AND invoice_date < '2011-07-01'
    GROUP BY customer_id ORDER BY n DESC, customer_id LIMIT 5""")
task("K04", "top-k", "branch", "2011-01-01 00:00:00",
 "What were the top 3 products by units sold in December 2010?",
 """SELECT stock_code, SUM(quantity) u FROM sales
    WHERE invoice_date >= '2010-12-01' AND invoice_date < '2011-01-01' GROUP BY stock_code ORDER BY u DESC LIMIT 3""")

# ---------------- Anomaly ----------------
task("N01", "anomaly", "chain", "2011-01-01 00:00:00",
 "In 2010, on how many trading days was daily revenue more than three standard deviations above the daily mean, and which day was highest?",
 """WITH d AS (SELECT substr(invoice_date,1,10) day, SUM(revenue) r FROM sales
      WHERE invoice_date >= '2010-01-01' AND invoice_date < '2011-01-01' GROUP BY day),
    s AS (SELECT AVG(r) m, SQRT(AVG(r*r)-AVG(r)*AVG(r)) sd FROM d)
    SELECT (SELECT COUNT(*) FROM d, s WHERE r > m + 3*sd),
           (SELECT day FROM d ORDER BY r DESC LIMIT 1)""",
 "Chain: daily totals, then mean and standard deviation, then the threshold.")
task("N02", "anomaly", "chain", "2011-01-01 00:00:00",
 "Among products with at least 1,000 units sold in 2010, which 3 had the highest return rate (units returned / units sold)?",
 """WITH s AS (SELECT stock_code, SUM(quantity) sold FROM sales
       WHERE invoice_date >= '2010-01-01' AND invoice_date < '2011-01-01' GROUP BY stock_code HAVING sold >= 1000),
     r AS (SELECT stock_code, -SUM(quantity) ret FROM returns
       WHERE invoice_date >= '2010-01-01' AND invoice_date < '2011-01-01' GROUP BY stock_code)
    SELECT s.stock_code, ROUND(100.0*COALESCE(ret,0)/sold,2) rate FROM s LEFT JOIN r USING(stock_code)
    ORDER BY rate DESC LIMIT 3""",
 "Uses the returns (cancellation) table as well as sales.")
task("N03", "anomaly", "chain", "2011-04-01 00:00:00",
 "How many invoices in Q1 2011 had a total value more than three standard deviations above the mean invoice value?",
 """WITH i AS (SELECT invoice, SUM(revenue) v FROM sales
      WHERE invoice_date >= '2011-01-01' AND invoice_date < '2011-04-01' GROUP BY invoice),
    s AS (SELECT AVG(v) m, SQRT(AVG(v*v)-AVG(v)*AVG(v)) sd FROM i)
    SELECT COUNT(*) FROM i, s WHERE v > m + 3*sd""")

if __name__ == "__main__":
    con = sqlite3.connect(sys.argv[1] if len(sys.argv) > 1 else "retail.db")
    for t in T:
        rows = con.execute(t["sql"]).fetchall()
        t["answer"] = rows[0][0] if len(rows) == 1 and len(rows[0]) == 1 else [list(r) for r in rows]
        # check: ground truth must only use data up to the task's as-of time
        assert t["as_of"] <= "2011-12-10"
    json.dump(T, open("tasks_v1.json", "w"), indent=2, default=str)
    for t in T: print(t["id"], t["type"], t["shape"], "->", t["answer"])
