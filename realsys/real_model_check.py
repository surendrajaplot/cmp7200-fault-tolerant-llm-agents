"""Small check of the v1 system with a real model instead of the stand-in (Table C.13 of the dissertation).

Runs 30 questions on 4 agents three times: no failure, an agent killed at 15 s, the orchestrator killed at 15 s.
With --date-hint it adds one sentence about month date ranges to the prompt and runs only the no-failure case.

The model is reached through OpenRouter, which speaks the OpenAI API. The key is read from the
OPENROUTER_API_KEY environment variable (in Colab: the Secrets panel). Never write the key in a file.

  OPENROUTER_API_KEY=... python realsys/real_model_check.py [--date-hint] [--model openai/gpt-4o-mini]
"""
import argparse, json, os, sys
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)

ap = argparse.ArgumentParser()
ap.add_argument("--model", default="openai/gpt-4o-mini")
ap.add_argument("--date-hint", action="store_true")
ap.add_argument("--out", default=os.path.join(ROOT, "results", "real_model_check.json"))
a = ap.parse_args()

key = os.environ.get("OPENROUTER_API_KEY")
if not key:
    try:
        from google.colab import userdata; key = userdata.get("OPENROUTER_API_KEY")
    except Exception:
        pass
if not key:
    sys.exit("Set OPENROUTER_API_KEY first (environment variable or Colab secret).")
os.environ["OPENAI_API_KEY"] = key                     # the agent processes inherit these
os.environ["OPENAI_BASE_URL"] = "https://openrouter.ai/api/v1"
if a.date_hint:
    os.environ["DATE_HINT"] = "1"

os.chdir(ROOT); sys.path.insert(0, HERE)
from run_real import run

cases = [("no failure", {})] if a.date_hint else [
    ("no failure", {}), ("agent killed at 15 s", {"crash": (1, 15.0)}), ("orchestrator killed at 15 s", {"kill_orch": 15.0})]
results = []
for name, kw in cases:
    print("Running:", name, "...", flush=True)
    r = run("balanced", 4, 30, 1, provider="openai", model=a.model, timeout=1200, **kw)
    r.update(case=name, model=a.model, date_hint=a.date_hint); results.append(r)
    print(f"  answered {r['answered']}/30, lost {r['lost']}, accuracy {r['accuracy']:.0%}, avg wait {r['lat_mean']:.1f} s, "
          f"p95 {r['lat_p95']:.1f} s, detect {r['detect_time'] or '-'} s, takeover {r['takeover_time'] or '-'} s", flush=True)
json.dump(results, open(a.out, "w"), indent=1, default=str)
print("Saved", a.out)
