# Sprint 1 feature and model plan: HealthRiskAI governed feature storage and baseline models

**Name:**
**Date:**
**Storage option:** Option 1 (HDFS Parquet feature store) / Option 2 (HDFS + MongoDB 8.0 governed feature views)

Use the numbers from your Lab 7 feature contract summary (and, for Option 2, your governance summary). Keep the whole
plan to one or two pages.

## 1. Sprint goal

One sentence: what will the rest of Sprint 1 deliver, and for whom?

> Example shape: "By the end of Sprint 1, the team delivers a governed feature store and two baseline models,
> registered in MLflow, that forecast next month's visits and flag fast-growing product and payer series."

## 2. Storage option and why

Which option did your team choose, and what does it give you that the other doesn't? Two or three sentences.

## 3. Feature contract

Copy these from your feature contract summary.

| Item | Value |
|---|---|
| Grain (one row per ...) | |
| Number of series | |
| Train rows and target months | |
| Test rows and target months | |
| Small cells flagged (under 11 visits a month) | |
| High-growth rate in train and test | |

## 4. Acceptance criteria

Three outcome-based criteria. Each must be measurable.

| # | Acceptance criterion | How you will check it |
|---|---|---|
| 1 | *Example: The demand forecaster has a lower error (WAPE) than the naive forecast that repeats this month's visits, on the six test months.* | Lab 8 evaluation summary |
| 2 | *Example: The high-growth classifier reaches AUC-ROC of 0.70 or more on the test months.* | |
| 3 | | |

## 5. Tasks and story points

Use story points from the sequence 1, 2, 3, 5, 8, 13. The tasks are the seven from Module 7.

| Task | What it delivers | Story points | Acceptance criterion it supports |
|---|---|---|---|
| 1. Feature schema and temporal split | | | |
| 2. Storage governance and access control | | | |
| 3. Feature matrix pipeline | | | |
| 4. Exploratory analysis and feature selection | | | |
| 5. Baseline demand forecaster in MLflow | | | |
| 6. Baseline high-growth classifier in MLflow | | | |
| 7. Fairness check, compliance audit, and demo preparation | | | |
| **Total committed** | | | |

## 6. Risks

Which facts from your feature contract could slow the sprint down, and what will you do about each one? (Think about
the share of small cells, the size of the test set, and the payer groups with few visits.)

| Fact (with its number) | Risk | Response |
|---|---|---|
| | | |
| | | |
