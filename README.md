# Automated OLTP-to-OLAP Schema Transformation Using LLMs and Pareto Optimisation

Source code and experiment results of the bachelor thesis by Orkhan Mammadov (Riga Technical University, scientific adviser Mg.sc.ing. Ainārs Auziņš).

The prototype transforms the TPC-H schema into analytical (OLAP) schemas using seven OLAP-specific transformation rules, evaluates every candidate schema by query performance (K1), storage consumption (K2), number of joins (K3) and an LLM-based semantic score (K4), and selects Pareto-optimal schemas. Structural checks verify that all source information is preserved and that measures of different grains are not mixed.

The source code was generated with an artificial intelligence tool (Anthropic Claude) according to the author's requirements; the author ran and checked it. The contributions are described in the Introduction and Appendix 2 of the thesis.

## Requirements

- Python 3.11, packages: `duckdb`, `anthropic`, `python-dotenv`, `matplotlib`
- For the LLM assessment: an Anthropic API key in a file `.env` (not included in this repository):

```
ANTHROPIC_API_KEY=your-key
CLAUDE_MODEL=claude-haiku-4-5-20251001
```

## Files

| File | Purpose |
|---|---|
| `setup_tpch.py` | Generates the TPC-H database (scale factor 1) |
| `run_queries.py` | Runs the 22 standard TPC-H queries on the original schema |
| `workload.py` | 13 logical workload queries, schema descriptions and the SQL translator |
| `build_star.py`, `build_heuristic.py` | Baseline schemas (manual star schema, heuristic schema) |
| `run_workload.py`, `summary.py` | Measurement of the baseline schemas (Chapter 2) |
| `prototype.py` | First version of the prototype (Chapter 4) |
| `prototype2.py` | Second version: complete evaluation of all 96 candidates, search with and without the LLM criterion, overall Pareto set, LLM consistency, three additional measurement passes (Chapter 5) |
| `verify.py` | Reconstruction check of all source tables (EXCEPT ALL in both directions), data-based grain check, full star schema baseline, repeated measurements of 10 schemas |
| `llm_validation.py` | Comparison of the LLM assessment with the author's assessment (basic and extended schema descriptions) |
| `llm_models.py` | Comparison of the language models Claude Haiku 4.5, Opus 5.5 and Fable 5.2 (Section 5.7) |
| `sensitivity.py` | Sensitivity analysis of the final choice: lexicographic order and weighted sums (Section 5.5) |
| `review_analysis.py` | Comparison of the search strategies, rule effects with median times, paired confidence intervals (Sections 5.4, 5.6, 5.8) |

## How to run (second version)

```
python setup_tpch.py                      # generate the TPC-H database (SF 1)
python prototype2.py enumerate            # E1: all 96 candidates and baselines (SF 1)
python prototype2.py passes --passes 3    # E1: three additional passes in random order, medians
python prototype2.py analyse              # E2: fronts and search with/without LLM, overall Pareto set, rule effects
python prototype2.py consistency          # E3: repeated LLM assessments
python prototype2.py setup --sf 5         # generate the TPC-H database at scale factor 5
python verify.py checks --all             # reconstruction and grain checks of all schemas
python verify.py remeasure --sf 1         # E4: repeated measurements incl. the full star schema
python verify.py remeasure --sf 5
python llm_validation.py prepare          # E5: schema descriptions and assessment form
python llm_validation.py llm              # E5: LLM scores (basic and extended description)
python llm_validation.py compare          # E5: comparison with the author's scores
python llm_models.py score --model MODEL_ID      # other language models: K4 of all candidates
python llm_models.py validate --model MODEL_ID   # other language models: the nine schemas of E5
python llm_models.py compare --model MODEL_ID    # comparison with Claude Haiku 4.5
python sensitivity.py                     # final choice under different priorities
python review_analysis.py                 # search strategies, rule effects (medians), paired intervals
```

## Result files

| Experiment | Files |
|---|---|
| Baselines and first version (Chapters 2 and 4) | `results_original.csv`, `results_workload.csv`, `results_prototype.csv`, `results_baselines_llm.csv`, `llm_cache.json` |
| E1 complete evaluation | `results_enum_sf1.csv`, `timings_enum_sf1.csv`, `llm_cache_v2.json`, `schema_texts.json` |
| E1 additional passes | `results_passes_sf1.csv`, `timings_passes_sf1.csv`, `results_enum_sf1_median.csv` |
| E2 with/without LLM, Pareto sets, rule effects | `results_search_comparison.csv`, `results_fronts.csv`, `results_rule_effects.csv`, `overall_front.png` |
| E3 LLM consistency | `llm_consistency.json`, `results_llm_consistency.csv` |
| Structural checks | `results_reconstruction_summary.csv`, `results_reconstruction_detail.csv`, `results_grain_check2.csv` |
| E4 repeated measurements | `results_remeasure2_sf1.csv`, `results_remeasure2_sf5.csv`, `timings_remeasure2_sf1.csv`, `timings_remeasure2_sf5.csv`, `remeasure2_sf1.png`, `remeasure2_sf5.png` |
| E5 LLM validation | `llm_validation_descriptions.json`, `llm_validation_results.json`, `expert_rubric.txt`, `expert_descriptions.txt`, `expert_scores.csv`, `results_llm_validation.csv`, `results_llm_validation_summary.csv` |
| Comparison of language models | `results_llm_models_scores.csv`, `results_llm_models_summary.csv`, `results_llm_models_validation.csv` |
| Sensitivity analysis | `sensitivity_choices.csv`, `sensitivity_random.csv` |
| Search strategies, medians, paired intervals | `review_search.csv`, `review_rules.csv`, `review_paired.csv` |

`expert_scores.csv` contains the scores of the author, who assessed the schemas without seeing the LLM scores of E5; the assessment is not independent, because the author also designed the schemas.

Files `results_remeasure_sf1.csv`, `results_remeasure_sf5.csv`, `timings_remeasure_sf*.csv` and `remeasure_sf*.png` come from an earlier measurement without the full star schema; the thesis uses the `remeasure2` files.

Database files (`*.duckdb`) are not included because of their size; they are generated by the scripts.
