"""CMP7200 first real-agent pilot.

Two systems answer the same analytical tasks over the Online Retail II database:

  * single  : one LLM agent writes one SQL query and reads the answer (baseline).
  * team    : a LangGraph team of three agents:
                planner -> worker -> checker, with one retry if the checker rejects.

Agents never see the ground truth. They only see the question and a read-only
view of the data up to the task's as-of time. The evaluator then compares each
final answer with the exact SQL answer from tasks_v1.json.

Usage:
  python agents.py --provider mock                       # test the wiring, no API
  ANTHROPIC_API_KEY=... python agents.py --provider anthropic --model claude-haiku-4-5
  OPENAI_API_KEY=...    python agents.py --provider openai    --model gpt-4o-mini
Options: --tasks A01,K01  --systems single,team  --out results_pilot.jsonl
"""
import argparse, json, os, re, sqlite3, time
from typing import TypedDict, Optional

SCHEMA = """Tables (SQLite), already filtered to data up to the task's as-of time:
sales(invoice TEXT, stock_code TEXT, description TEXT, quantity INT, invoice_date TEXT 'YYYY-MM-DD HH:MM:SS',
      price REAL, customer_id INT, country TEXT, revenue REAL)   -- completed product sales, revenue = quantity*price
returns(invoice TEXT, stock_code TEXT, description TEXT, quantity INT (negative), invoice_date TEXT,
        price REAL, customer_id INT, country TEXT, revenue REAL)  -- cancelled/returned items
Countries are written like 'United Kingdom', 'Germany', 'EIRE'. Dates compare as text."""
DATE_HINT = ("Dates include a time of day. For a whole month use invoice_date >= 'YYYY-MM-01' AND "
             "invoice_date < the first day of the next month. Never use BETWEEN with a date-only end.")
if os.environ.get("DATE_HINT") == "1":      # set by realsys/real_model_check.py --date-hint
    SCHEMA += "\n" + DATE_HINT

# ------------------------------------------------------------------ data access
def open_db(path, as_of):
    """Read-only connection where `sales`/`returns` only contain rows before as_of."""
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    con.execute("ATTACH DATABASE ':memory:' AS v")
    con.execute(f"CREATE TEMP VIEW sales AS SELECT * FROM main.sales WHERE invoice_date < '{as_of}'")
    con.execute(f"CREATE TEMP VIEW returns AS SELECT * FROM main.returns WHERE invoice_date < '{as_of}'")
    return con

def run_sql(con, sql, limit=20):
    sql = sql.strip().rstrip(";")
    if not re.match(r"(?is)^\s*(with|select)\b", sql):
        return {"error": "only SELECT queries are allowed"}
    try:
        cur = con.execute(sql)
        rows = cur.fetchmany(limit)
        return {"columns": [d[0] for d in cur.description], "rows": [list(r) for r in rows]}
    except Exception as e:
        return {"error": str(e)[:300]}

# ------------------------------------------------------------------ LLM clients
class LLM:
    def __init__(self, provider, model):
        self.provider, self.model = provider, model
        self.tokens_in = self.tokens_out = self.calls = 0
        if provider == "anthropic":
            import anthropic; self.c = anthropic.Anthropic()
        elif provider == "openai":
            import openai; self.c = openai.OpenAI()

    def __call__(self, system, user, mock=None):
        self.calls += 1
        if self.provider == "mock":
            return mock() if callable(mock) else (mock or "")
        if self.provider == "anthropic":
            r = self.c.messages.create(model=self.model, max_tokens=1200, temperature=0,
                                       system=system, messages=[{"role": "user", "content": user}])
            self.tokens_in += r.usage.input_tokens; self.tokens_out += r.usage.output_tokens
            return "".join(b.text for b in r.content if b.type == "text")
        r = self.c.chat.completions.create(model=self.model, temperature=0, max_tokens=1200,
                messages=[{"role": "system", "content": system}, {"role": "user", "content": user}])
        self.tokens_in += r.usage.prompt_tokens; self.tokens_out += r.usage.completion_tokens
        return r.choices[0].message.content

def extract(tag, text):
    m = re.search(rf"<{tag}>(.*?)</{tag}>", text or "", re.S)
    return m.group(1).strip() if m else None

ANSWER_RULES = """Give the final answer as JSON inside <answer></answer>:
- a single number for totals, counts, averages or percentages (percent as a number, e.g. 30.63);
- a list of [key, value] pairs, best first, for top-k or ranking questions;
- a list like [count, "YYYY-MM-DD"] if the question asks for two things.
Round money and percentages to 2 decimals."""

# ------------------------------------------------------------------ single agent
def single_agent(task, llm, con):
    sys_p = "You are a data analyst. Answer the question by writing ONE SQLite query.\n" + SCHEMA
    user = (f"Question: {task['question']}\nWrite the query inside <sql></sql>. "
            "Its result should already be the final answer (round to 2 decimals).")
    out = llm(sys_p, user, mock=lambda: f"<sql>{task['sql']}</sql>")
    sql = extract("sql", out) or ""
    res = run_sql(con, sql)
    ans = result_to_answer(res)
    return {"answer": ans, "sql": sql, "trace": [{"agent": "single", "sql": sql, "result": res}]}

def result_to_answer(res):
    if "error" in res or not res.get("rows"): return None
    rows = res["rows"]
    if len(rows) == 1 and len(rows[0]) == 1: return rows[0][0]
    return rows

# ------------------------------------------------------------------ agent team (LangGraph)
class S(TypedDict, total=False):
    task: dict; plan: str; sql: str; result: dict; verdict: str; feedback: str
    attempts: int; answer: object; trace: list

def build_team(llm, con):
    from langgraph.graph import StateGraph, END

    def planner(s: S):
        out = llm("You are the planning agent in a data-analysis team. Break the question into short numbered steps "
                  "that a SQL analyst can follow. Name the tables, filters, date ranges and aggregations. Do not write SQL.\n" + SCHEMA,
                  f"Question: {s['task']['question']}\nReturn the plan inside <plan></plan>.",
                  mock="<plan>1. Filter rows by the date range. 2. Aggregate. 3. Return the result.</plan>")
        plan = extract("plan", out) or out
        return {"plan": plan, "attempts": 0, "trace": s.get("trace", []) + [{"agent": "planner", "plan": plan}]}

    def worker(s: S):
        fb = f"\nThe checker rejected your previous attempt: {s['feedback']}\nPrevious SQL: {s.get('sql')}" if s.get("feedback") else ""
        out = llm("You are the SQL worker agent. Follow the plan and write ONE SQLite query whose result is the final answer "
                  "(round money and percentages to 2 decimals).\n" + SCHEMA,
                  f"Question: {s['task']['question']}\nPlan:\n{s['plan']}{fb}\nReturn the query inside <sql></sql>.",
                  mock=lambda: f"<sql>{s['task']['sql']}</sql>")
        sql = extract("sql", out) or ""
        res = run_sql(con, sql)
        return {"sql": sql, "result": res, "attempts": s.get("attempts", 0) + 1,
                "trace": s["trace"] + [{"agent": "worker", "sql": sql, "result": res}]}

    def checker(s: S):
        if "error" in s["result"]:
            return {"verdict": "reject", "feedback": "SQL error: " + s["result"]["error"],
                    "trace": s["trace"] + [{"agent": "checker", "verdict": "reject (rule: SQL error)"}]}
        if not s["result"].get("rows"):
            return {"verdict": "reject", "feedback": "The query returned no rows.",
                    "trace": s["trace"] + [{"agent": "checker", "verdict": "reject (rule: empty result)"}]}
        out = llm("You are the checking agent. Check that the SQL answers the question exactly: right tables, filters, "
                  "date range, aggregation, ranking and rounding. Reply <verdict>accept</verdict> or "
                  "<verdict>reject</verdict> with a one-line reason in <reason></reason>.\n" + SCHEMA,
                  f"Question: {s['task']['question']}\nSQL:\n{s['sql']}\nResult (first rows): {json.dumps(s['result'])[:1500]}",
                  mock="<verdict>accept</verdict><reason>ok</reason>")
        v = (extract("verdict", out) or "accept").lower()
        return {"verdict": "reject" if "reject" in v else "accept", "feedback": extract("reason", out) or "",
                "trace": s["trace"] + [{"agent": "checker", "verdict": v, "reason": extract("reason", out)}]}

    def finish(s: S):
        return {"answer": result_to_answer(s["result"])}

    g = StateGraph(S)
    g.add_node("planner", planner); g.add_node("worker", worker); g.add_node("checker", checker); g.add_node("finish", finish)
    g.set_entry_point("planner"); g.add_edge("planner", "worker"); g.add_edge("worker", "checker")
    g.add_conditional_edges("checker", lambda s: "worker" if s["verdict"] == "reject" and s["attempts"] < 2 else "finish",
                            {"worker": "worker", "finish": "finish"})
    g.add_edge("finish", END)
    return g.compile()

# ------------------------------------------------------------------ evaluation
def num(x):
    try: return float(x)
    except Exception: return None

def correct(ans, truth):
    """Exact-answer scoring: numbers within 0.5% (or 0.01 absolute); ranked lists must have the
    same keys in the same order; two-part answers must match both parts."""
    if ans is None: return False
    if not isinstance(truth, list):
        a = ans[0][0] if isinstance(ans, list) and ans and isinstance(ans[0], list) and len(ans) == 1 and len(ans[0]) == 1 else ans
        a, t = num(a), num(truth)
        return a is not None and t is not None and abs(a - t) <= max(0.01, 0.005 * abs(t))
    if not isinstance(ans, list): return False
    if len(truth) == 1 and len(truth[0]) == 2 and isinstance(truth[0][1], str):     # [count, date]
        flat = ans[0] if isinstance(ans[0], list) else ans
        return len(flat) >= 2 and num(flat[0]) == num(truth[0][0]) and str(flat[1])[:10] == truth[0][1]
    keys_a = [str(r[0]).strip() if isinstance(r, list) else str(r) for r in ans][:len(truth)]
    keys_t = [str(r[0]).strip() for r in truth]
    return keys_a == keys_t

# ------------------------------------------------------------------ main
if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--provider", default="mock", choices=["mock", "anthropic", "openai"])
    ap.add_argument("--model", default="claude-haiku-4-5")
    ap.add_argument("--db", default="retail.db"); ap.add_argument("--tasks", default="")
    ap.add_argument("--systems", default="single,team"); ap.add_argument("--out", default="results_pilot.jsonl")
    a = ap.parse_args()
    tasks = json.load(open("tasks_v1.json"))
    if a.tasks: tasks = [t for t in tasks if t["id"] in a.tasks.split(",")]
    with open(a.out, "w") as f:
        for system in a.systems.split(","):
            for t in tasks:
                llm = LLM(a.provider, a.model); con = open_db(a.db, t["as_of"]); t0 = time.time()
                if system == "single":
                    r = single_agent(t, llm, con)
                else:
                    r = build_team(llm, con).invoke({"task": t, "trace": []})
                row = {"system": system, "provider": a.provider, "model": a.model, "id": t["id"], "type": t["type"],
                       "shape": t["shape"], "correct": correct(r.get("answer"), t["answer"]), "answer": r.get("answer"),
                       "truth": t["answer"], "seconds": round(time.time() - t0, 2), "llm_calls": llm.calls,
                       "tokens_in": llm.tokens_in, "tokens_out": llm.tokens_out, "trace": r.get("trace")}
                f.write(json.dumps(row, default=str) + "\n"); f.flush()
                print(f"{system:6s} {t['id']}  {'OK ' if row['correct'] else 'BAD'}  calls={llm.calls}  "
                      f"tokens={llm.tokens_in + llm.tokens_out}  {row['seconds']}s")
