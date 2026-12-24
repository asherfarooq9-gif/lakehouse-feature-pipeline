# lakehouse-feature-pipeline

Real sales data is messy: broken rows, the same sale delivered twice, and sales reported months late. If a model learns from it carelessly, it can count sales twice or use facts nobody knew at the time, and it looks better in testing than it will ever be in use.

This project turns two years of raw shop sales into checked tables and model-ready features. It uses Airflow, Spark, Delta Lake, dbt and DuckDB.

**The sales are real (UCI Online Retail II, a UK online shop, 2009 to 2011). The arrival dates of the files and all injected faults are synthetic.** The dataset is one fixed file, so I split it by month and assume each month arrived on the first day of the next one.

## Status

**What I ran:**

- Lint, type check, unit tests, Spark and Delta tests, a dependency security check, and a scan for secrets.
- The real Airflow DAG on all the data in GitHub Actions, run again, fed injected faults, and then broken on purpose.

**What I did not run:**

- No deployment and no cluster. Spark runs in local mode on one machine.
- No schedule and no alerts for the DAG.
- The model is evaluated, not served.

**What still needs real data or real keys:**

- Files that really arrive over time. The arrival dates and faults here are made up.
- Newer sales data. The data here is from 2009 to 2011.

## Measured result

CI starts the full stack, runs the real Airflow DAG on all the data, then tries to break it.

**Every row is accounted for**

| Rows | Count |
| --- | --- |
| Delivered in 26 monthly files | 1,067,371 |
| Stored in silver, each sale once | 1,041,431 |
| Repeats: December 2010 is in both sheets of the workbook | 22,459 |
| Rejected into quarantine, each with a reason | 3,481 |

Spark writes these tables. DuckDB then applies the same rules to the bronze rows again and compares every stored value in silver and quarantine, so a row that Spark lost, doubled or changed after bronze is found.

**Running again and injecting faults**

| Test | Result |
| --- | --- |
| Run the DAG again | No table changed |
| Load all old files again through every step | No table changed |
| 14 damaged rows, 14 different kinds of damage | All 14 in quarantine with the expected reason |
| 500 old rows delivered again in a new file | 0 added |
| 40 February sales that arrive in May | Used from the June cutoff, not in March |
| A file with a new column | Column added, old rows keep an empty value |
| Remove everything after each cutoff and rebuild the features | 0 of 17,799 feature rows changed |

"No table changed" means that the row count and a hash of all values are the same for all seven tables, and the model report is the same too.

**Do the checks notice a real bug?** CI breaks each protection on purpose ([`tests/broken`](tests/broken)). The checks must then fail, and they do:

| Broken on purpose | What the checks found |
| --- | --- |
| Silver appends instead of merging | 500 sales stored twice; the DAG stops at `reconcile` |
| Features may use the 30 days after the cutoff | 1,762 changed rows at the March 2011 cutoff |
| Features ignore when a sale was reported | 40 changed rows at the same cutoff |

CI then runs the proof again on the same tables, with new faults, to show that a rerun works. This second pass skips the first load, because everything is loaded, and loads only the files from May 2011 on again. It also runs without the two broken feature rules. Its model numbers come from tables that already hold the faults of the first pass, so use the ones in `proof.json`.

The raw reports are [`proof.json`](reports/proof.json), [`proof-second-run.json`](reports/proof-second-run.json) and [`proof-broken-merge.json`](reports/proof-broken-merge.json), all written by [this CI run](https://github.com/asherfarooq9-gif/lakehouse-feature-pipeline/actions/runs/51481665521). The main one comes from:

```bash
docker compose cp tests/broken airflow-scheduler:/tmp/broken
docker compose exec -T airflow-scheduler /opt/pipeline/bin/python /opt/proof/prove.py --broken-guards /tmp/broken > proof.json
```

Two limits of the leakage checks:

- The test inside the DAG reads the newest sale date and arrival date that the features used. Those two columns come from the same filter that the test checks, so a feature that went around the filter would pass. The independent test, which removes the future and rebuilds, runs only in this proof.
- In the real data the arrival rule never changes anything. Files arrive on the first of a month and every cutoff is also the first of a month, so each sale from before a cutoff has already arrived. Only the 40 injected late sales test that rule.

## The model that uses the features

The question: will a customer who bought in the last 180 days buy again in the next 90?

| Test cutoff, 1 September 2011, 2,772 customers | ROC AUC | 95% interval |
| --- | --- | --- |
| Logistic regression, 8 features | 0.734 | 0.716 to 0.753 |
| Simple rule: rank customers by number of orders | 0.707 | 0.689 to 0.724 |
| Difference | 0.027 | 0.018 to 0.037 |

ROC AUC is the chance that a customer who came back is ranked above one who did not. 0.5 is guessing.

- The gain over the simple rule is real on this test, but small.
- Model and rule were both chosen on the June 2011 cutoff. The test cutoff was scored once.
- **The predicted probabilities are too low.** The model expects 47% of customers to return; 61% did. September to November is the busy season, and the model learned mostly from quieter months. Use it to rank customers, not to forecast how many return.
- The interval covers chance between customers. It does not cover change between seasons, because there is only one test period.

These numbers are in the `model` part of `proof.json`, measured before any synthetic fault was added.

## How it works

```mermaid
flowchart LR
    uci([UCI workbook]) --> land[land:<br/>monthly files + manifests]
    land --> bronze[(bronze:<br/>as delivered)]
    bronze -->|data contract| silver[(silver:<br/>valid, each sale once)]
    bronze -->|broken rules| quarantine[(quarantine:<br/>rows + reasons)]
    silver --> reconcile{reconcile:<br/>DuckDB recounts}
    quarantine --> reconcile
    reconcile -->|adds up| gold[(gold:<br/>features + labels)]
    reconcile -->|does not| stop([run fails])
    gold --> train[model]
```

- Airflow runs six tasks in this order: `land`, `bronze`, `silver`, `reconcile`, `gold`, `train` ([`dags/lakehouse.py`](dags/lakehouse.py)).
- Bronze, silver and quarantine are Delta tables written by Spark. Gold is built and tested by dbt in DuckDB.
- The [data contract](src/lakehouse/sales_lines.yml) lists the columns and the 16 rules. [`docs/LINEAGE.md`](docs/LINEAGE.md) shows which table comes from which, and is generated from the code.

## Quick start

You need Docker with about 8 GB of memory, and [uv](https://docs.astral.sh/uv/).

```bash
uv run lakehouse fetch         # downloads 45 MB from archive.ics.uci.edu and checks its sha256
uv run python deploy/create_secrets.py   # writes random passwords to .env, which git ignores
docker compose up -d --build --wait airflow-scheduler airflow-dag-processor
docker compose exec airflow-scheduler airflow dags trigger lakehouse
```

- Airflow: <http://localhost:8080>, user `admin`. The password is created at the first start: `docker compose exec airflow-api cat simple_auth_manager_passwords.json.generated`
- Backfill some months again: `airflow dags trigger lakehouse --conf '{"replay": true, "first_month": "2010-03", "last_month": "2010-05"}'`
- Results are written inside the Docker volume (`/data/lake/results`). Nothing you run overwrites `reports/`.

Tests:

```bash
uv run pytest -m "not integration" --cov   # no Docker or Java; the dbt models run on DuckDB
uv run pytest -m integration               # Spark and Delta; needs Linux and Java 17
```

## What fails, and what happens then

| Problem | Response |
| --- | --- |
| A row breaks a rule | It goes to quarantine with every reason that applies; the rest of the file is loaded |
| A file lacks a required column | The run stops before anything from it is stored |
| A file has an unknown column | It is kept in bronze and logged; silver ignores it until the contract names it |
| A file does not match its manifest, or changes after loading | The run stops |
| A job dies halfway | The next run loads the same files again. The batch log is written last |
| The tables do not add up | `reconcile` fails, so gold and the model are not updated |
| A dbt build or test fails | The DAG stops. The previous gold file stays as it was, because dbt builds a new file that replaces it only at the end |
| A feature uses a future sale | A dbt test fails, and so does the DAG |
| A label period is not over yet | A dbt test fails, because "did not buy" would be a guess |

## Design decisions

| Decision | Rejected alternative | Why |
| --- | --- | --- |
| Two clocks: when a sale happened and when we heard of it | Only the sale date | With one clock, late sales leak into old features |
| `MERGE` on a hash of the sale | Drop duplicates with `distinct` | `distinct` cannot see a repeat that arrives next month |
| Identical lines inside one file are two sales | Treat them as one | The source has no line number. This is a judgement, and it affects revenue |
| Check Spark with DuckDB | Check Spark with Spark | A second engine does not repeat the first one's mistakes |
| Leakage test removes the future and rebuilds | Only compare dates inside the model's SQL | It does not have to trust the SQL it tests |
| Keep sales without a customer number in silver | Quarantine them | They are valid sales, but they cannot be used per customer |
| All features look back 180 days | Lifetime totals | The first cutoff has only 182 days of history, so lifetime totals would mean different things at each cutoff |
| Airflow and the jobs have separate Python environments | One environment | Airflow and dbt need different versions of the same libraries |

## Limits

- Never deployed. It has run only in GitHub Actions, on one machine, with Spark in local mode. It says nothing about speed on a cluster.
- The faults are synthetic and few. They show that each protection works, not how often such faults happen.
- Files are checked with a hash before Spark reads them, but bronze itself is compared with them only by row count.
- Both engines run the same rules and the same list of silver columns, so the comparison cannot find a mistake in those. Unit tests cover the rules.
- If a rule changes, rows already in silver are not removed. `reconcile` then fails, and silver must be rebuilt from bronze into a new folder.
- A delivered file can never be corrected. A sale can only be added or cancelled, as in the source.
- Gold is rebuilt completely on every run. Only bronze and silver are incremental.
- The 90-day labels use every sale known today, including late ones.
- A full CI run takes 25 to 30 minutes. Most of it is Spark on a small shared machine: loading all 26 files took 227 seconds, and a run with nothing new still took 96.
- Gold is replaced before the model is trained. If training fails, the old model report stays next to the new gold.
- The DAG has no schedule and no alerts. A failed run is visible only in Airflow.
- Airflow uses its simple built-in login, which is meant for development.
- `pip-audit` checks this project's packages, not those inside the Airflow image.
- There is no service in this project, so there are no health endpoints or metrics of its own. The model is evaluated, not served.

## Data

Chen, D. (2012). *Online Retail II* [Dataset]. UCI Machine Learning Repository. <https://doi.org/10.24432/C5CG6D>. Licence: [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The data is downloaded from UCI and is not part of this repository.

[`docs/INTERVIEW.md`](docs/INTERVIEW.md) explains the design in question-and-answer form. MIT licence for the code.
