"""Sensitivity analysis of the final schema choice (Section 5.5).

Reads results_enum_sf1.csv (written by: python prototype2.py enumerate)
and checks which Pareto-optimal schema is chosen under different priorities.

Run in the thesis folder:  python sensitivity.py  [results file, default results_enum_sf1.csv]
Output: printed tables + sensitivity_choices.csv + sensitivity_random.csv
"""
import csv
import random
import sys

RULES = ["R1", "R2", "R3", "R4", "R5", "R6", "R7"]
TOL_K1 = 0.05          # 5 % = run-to-run variation of the workload time (Section 2.2)
N_RANDOM = 10000
random.seed(42)


def load():
    rows = list(csv.DictReader(open(sys.argv[1] if len(sys.argv) > 1 else "results_enum_sf1.csv", encoding="utf-8")))
    out = []
    for r in rows:
        if not r["id"].startswith("S"):
            continue                       # baselines are not candidates
        admissible = (r["valid"] == "True" and r["grain_ok"] == "True"
                      and float(r["info_preserved"]) >= 0.999)
        if not admissible:
            continue
        out.append({"id": r["id"], "K1": float(r["K1_ms"]), "K2": float(r["K2_MB"]),
                    "K3": int(r["K3_joins"]), "K4": int(float(r["K4"]))})
    return out


def dominates(a, b):
    no_worse = a["K1"] <= b["K1"] and a["K2"] <= b["K2"] and a["K3"] <= b["K3"] and a["K4"] >= b["K4"]
    better = a["K1"] < b["K1"] or a["K2"] < b["K2"] or a["K3"] < b["K3"] or a["K4"] > b["K4"]
    return no_worse and better


def pareto(rows):
    return [r for r in rows if not any(dominates(o, r) for o in rows if o is not r)]


def lexicographic(front, tol):
    """Table 3.3: K1 (within tolerance) -> K2 -> K3 -> K4."""
    best_k1 = min(r["K1"] for r in front)
    group = [r for r in front if r["K1"] <= best_k1 * (1 + tol)]
    return sorted(group, key=lambda r: (r["K2"], r["K3"], -r["K4"], r["K1"]))[0]


def normalise(front):
    rng = {}
    for k in ("K1", "K2", "K3", "K4"):
        vals = [r[k] for r in front]
        rng[k] = (min(vals), max(vals))
    def score(r, k):
        lo, hi = rng[k]
        if hi == lo:
            return 0.0
        x = (r[k] - lo) / (hi - lo)
        return 1 - x if k == "K4" else x      # 0 = best, 1 = worst for every criterion
    return score


def weighted(front, w, score):
    return min(front, key=lambda r: sum(w[i] * score(r, k) for i, k in enumerate(("K1", "K2", "K3", "K4"))))


def main():
    adm = load()
    front = pareto(adm)
    score = normalise(front)
    print(f"Admissible candidates: {len(adm)}   Pareto set P (K1-K4): {len(front)}\n")
    print("Pareto set:")
    for r in sorted(front, key=lambda r: r["K1"]):
        print(f"  {r['id']}  K1={r['K1']:7.1f} ms  K2={r['K2']:6.1f} MB  K3={r['K3']:>2}  K4={r['K4']}")

    choices = [
        ("Lexicographic, Table 3.3 (K1 tolerance 5 %)", lexicographic(front, TOL_K1)),
        ("Lexicographic, strict (no tolerance)", lexicographic(front, 0.0)),
    ]
    weight_sets = [
        ("Weighted sum: balanced (0.25 each)", (0.25, 0.25, 0.25, 0.25)),
        ("Weighted sum: performance (0.5/0.2/0.2/0.1)", (0.5, 0.2, 0.2, 0.1)),
        ("Weighted sum: storage (0.2/0.5/0.2/0.1)", (0.2, 0.5, 0.2, 0.1)),
        ("Weighted sum: simplicity (0.2/0.2/0.5/0.1)", (0.2, 0.2, 0.5, 0.1)),
        ("Weighted sum: semantic (0.2/0.2/0.2/0.4)", (0.2, 0.2, 0.2, 0.4)),
        ("Weighted sum: without LLM (1/3 each, K4 = 0)", (1 / 3, 1 / 3, 1 / 3, 0.0)),
    ]
    for name, w in weight_sets:
        choices.append((name, weighted(front, w, score)))

    print("\nChosen schema for each priority setting:")
    with open("sensitivity_choices.csv", "w", newline="", encoding="utf-8") as f:
        wr = csv.writer(f)
        wr.writerow(["setting", "schema", "K1_ms", "K2_MB", "K3", "K4"])
        for name, r in choices:
            print(f"  {name:48s} -> {r['id']}  K1={r['K1']:.1f}  K2={r['K2']:.1f}  K3={r['K3']}  K4={r['K4']}")
            wr.writerow([name, r["id"], r["K1"], r["K2"], r["K3"], r["K4"]])

    wins = {}
    for _ in range(N_RANDOM):
        w = [random.random() for _ in range(4)]
        s = sum(w)
        w = [x / s for x in w]
        r = weighted(front, w, score)
        wins[r["id"]] = wins.get(r["id"], 0) + 1
    print(f"\nRandom weights ({N_RANDOM} sets): share of wins")
    with open("sensitivity_random.csv", "w", newline="", encoding="utf-8") as f:
        wr = csv.writer(f)
        wr.writerow(["schema", "wins", "share_%"])
        for sid, n in sorted(wins.items(), key=lambda x: -x[1]):
            print(f"  {sid}  {n:>5}  {n / N_RANDOM * 100:5.1f} %")
            wr.writerow([sid, n, round(n / N_RANDOM * 100, 1)])
    print("\nSaved sensitivity_choices.csv and sensitivity_random.csv")


if __name__ == "__main__":
    main()
