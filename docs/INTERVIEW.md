# Interview questions

**1. What does this project do?**
It takes two years of messy shop sales, checks every row, stores the good ones exactly once, and builds a
table a model can learn from. Airflow starts the steps ([`dags/lakehouse.py`](../dags/lakehouse.py)), Spark
cleans the data into Delta tables, and dbt builds the final tables in DuckDB.

**2. What are bronze, silver and gold?**
Bronze is the data exactly as delivered. Silver holds valid, typed rows, each sale once. Gold holds the
features and labels. If a rule in silver was wrong, bronze still has the original to load again.

**3. What happens if a job runs twice or dies halfway?**
Bronze and quarantine replace whole batches, and silver uses `MERGE` on a row id, so writing twice leaves one
copy. The batch log is written last, so a batch that died halfway is loaded again. Gold is built in a new
file that replaces the old one only when every test passed. See
[`spark_jobs.py`](../src/lakehouse/spark_jobs.py), [`gold.py`](../src/lakehouse/gold.py) and the two crash
tests in [`test_spark.py`](../tests/test_spark.py).

**4. The source has no line id. How do you know two lines are the same sale?**
The id is a hash of invoice, product, time, quantity, price and customer, plus a counter for identical lines
inside one file. Two identical lines in one file count as two sales; the same line in two files counts once.
That is a decision, not a fact from the data. See `judged_sql` in
[`contract.py`](../src/lakehouse/contract.py).

**5. What is data leakage, and how do you prevent it?**
Leakage is when a feature uses something you could not have known at the time. Here a line is visible at a
cutoff only if the sale had happened **and** the file had arrived. That rule is one macro:
[`visible_at_cutoff.sql`](../dbt/macros/visible_at_cutoff.sql).

**6. How do you know the leakage test works?**
It deletes everything after a cutoff from the input, rebuilds the features and compares them
([`leakage.py`](../proof/leakage.py)). CI also runs it with the guard broken in two ways, and it must then
report changed rows. This test runs only in CI. The quick test inside the DAG relies on dates that come from
the same filter it checks, so it is weaker.

**7. Why check Spark's work with DuckDB?**
A test that uses the same engine can repeat the same mistake. The rules are plain SQL that both engines run, so
[`reconcile.py`](../src/lakehouse/reconcile.py) recomputes the answer from bronze and compares every stored
value. A mistake in the rules themselves would be made by both, so the rules have their own unit tests.

**8. How does late data work?**
Each batch has an arrival time. A February sale that arrives in May is added to silver, but the March features
do not change, because in March nobody knew about it. It appears from the June cutoff on. The real files never
arrive late at a cutoff, so I test this with injected sales.

**9. Is the model good?**
It ranks customers a little better than counting their orders, and the interval around the difference is in the
README. It was tested on one autumn only, and it predicts too few returning customers there, because autumn is
busier than the months it learned from. The model is only here to use the features. See
[`train.py`](../src/lakehouse/train.py).

**10. What would you change for real use?**
Object storage instead of a local volume, a Spark cluster, a real login for Airflow, alerts when the quarantine
grows, and incremental gold models. Gold is rebuilt completely each time, which is fine for about a million
rows.
