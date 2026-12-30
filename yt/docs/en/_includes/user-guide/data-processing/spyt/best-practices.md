# Best practices

- Each `DROP` call adds a step to the plan, so it is better to avoid multiple column drops. A single `SELECT` with the required set of columns is more efficient;
- `LIMIT` operation has its own traits that affect perfomance. It works the following way in Apache Spark: it executes a LocalLimit operation on every partition and each of its result is sent to shuffle and then a GlobalLimit operation is executed on shuffled data. In case of using `limit(x).collect()` or `take(x)` actions the `LIMIT` operation executes iteratively. It starts with only one partition and increases its number by the value of `spark.sql.limit.scaleUpFactor` parameter (which is 4 by default) with every iteration until the requested number of rows is reached. Actions like `count()` or `write.save("/output/path")` execute LocalLimit operation on every partition which causes a performance bottleneck for `LIMIT` on large datasets. There are two solutions for this issue:
    - for small values passed to `LIMIT` when the result of `take(x)` is fit to driver's memory one can use the following snippet: `limitedDf = spark.createDataFrame(spark.sparkContext.parallelize(df.take(10000)), df.schema)`;
    - as an alternative to `LIMIT` a [TABLESAMPLE](https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-sampling.html) operation can be used. Caution: `TABLESAMPLE (x ROWS)` is an equivalent to `LIMIT x` operation with LocalLimit and GlobalLimit stages in execution plan.
- To read the data which uses a Hive-compatible partitioning scheme by directories in Cypress the `recursiveFileLookup` option should be explicitly set to `false`: `spark.read.option("recursiveFileLookup", "false")`. In SPYT it is set to `true` by default for unification with YQL and CHYT behaviours.

## Choosing a query optimization { #query-statistics }

### When a join of large tables is slow { #slow-joins }

Check how Spark estimates the size of each join input. Spark uses these estimates, for example, to decide whether to redistribute rows by key or send a small table to every executor (a broadcast join).

For Data Source V2 reads, SPYT reports the size of the selected tables and partitions and, when available, their row count. To see the estimates for a query, call `explain(mode="cost")` on its DataFrame.

To see how to choose an optimization, start with `spark.sql.autoBroadcastJoinThreshold`. This setting controls the maximum table size for automatic broadcasts. Enable the cost-based optimizer and inspect the plan for a join between orders and a lookup table of active customers.

```python
import spyt

spark.conf.set("spark.sql.cbo.enabled", "true")
orders = spark.read.yt("//home/analytics/orders")
customers = spark.read.yt("//home/analytics/customers").filter("is_active = true")
print(spark.conf.get("spark.sql.autoBroadcastJoinThreshold"))
orders.join(customers, "customer_id").explain(mode="cost")
```

Find the `Join` node in the optimized plan. Compare `sizeInBytes` for each input with the current broadcast threshold. If `rowCount` is available for the lookup table, compare the estimated row counts before and after the filter. For a static table with no ranges specified in its path, Spark can also use column statistics if they cover all selected rows. For example, minimum and maximum values and an estimated distinct count can help Spark estimate how many rows will pass a filter.

Suppose Spark estimates the filtered lookup table at 18 MiB and the orders table at 40 GiB. With a threshold of 10 MiB, the lookup table is too large for Spark to broadcast automatically at planning time. If the driver and each executor have enough memory for the lookup table's hash table, try raising the threshold to 24 MiB for a test run.

```python
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "24MB")
```

Rebuild and run the same query on the same data. In the Spark UI, check the final plan for `BroadcastHashJoin` and compare shuffle volume and query duration with the first run. If both inputs are still several gigabytes, keep the current threshold and check whether you can reduce the number of rows or columns before the join.

### When a query reads the same table or references the same subquery more than once { #repeated-aggregates }

In Spark 4.2 and later, check whether the plan reads the same table repeatedly for different aggregates. For example, one subquery counts orders while another counts distinct customers in the same rows. For this query, try `spark.yt.read.earlyAggregateReuse.enabled=true`. Spark can combine compatible aggregates and read the input once.

If several parts of a query reference the same `WITH` subquery (a common table expression, or CTE), try `spark.yt.read.sharedAggregateCte.enabled=true`. For example, the subquery joins tables and sums orders per customer, and the outer query compares those totals with the average across all customers.

### When a query needs rows for only a few key values after `UNION ALL` { #broadcast-range-pruning }

Suppose two tables hold orders for different months. A query combines them with `UNION ALL` and joins them to a short list of customers on `customer_id`. If each orders table is static and its first sort key is an `int64` column named `customer_id`, SPYT can restrict reads in each `UNION ALL` branch to the ranges for those customers.

To enable this optimization in Spark 4.2 and later, use the following settings.

```text
spark.sql.adaptive.enabled true
spark.sql.optimizer.dynamicPartitionPruning.enabled true
spark.yt.read.keyColumnsFilterPushdown.enabled true
spark.yt.read.keyColumnsFilterPushdown.unionBroadcastPruning.enabled true
```

### How to compare two runs { #compare-query-runs }

Run the same query twice on the same data, changing only the setting for the optimization you want to test. For the `UNION ALL` example, set `spark.yt.read.keyColumnsFilterPushdown.unionBroadcastPruning.enabled` to `false` for the first run and `true` for the second. Keep the other three settings enabled.

Compare query duration across the two runs in the Spark UI. For repeated aggregates, also compare the number of scans. For selective reads, compare the number of rows emitted by each `BatchScan`.
