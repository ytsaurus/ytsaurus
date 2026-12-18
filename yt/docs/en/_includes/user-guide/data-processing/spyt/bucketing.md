# Bucketed tables

Bucketing is useful when you frequently join two large tables on the same key. It lets Spark join the tables without shuffling rows between executors.

Both tables are split into the same number of groups, called buckets, ahead of time. The join key determines the bucket number for each row. For example, if you bucket the orders and customers tables by `customer_id`, each customer record and all orders for that customer end up in buckets with the same number.

Bucketed reads require static {{product-name}} tables. In each table schema, the first sort key must be a computed column that stores the bucket number. Starting with SPYT 2.12.0, Spark can read each bucket into a separate partition and join matching partitions from the two tables.

## Set up bucketed reads { #setup }

1. Prepare a static table in {{product-name}}. In the [table schema](../../../../user-guide/storage/static-schema.md), make the first sort key a computed `uint64` column that stores the bucket number. Sorting by this column lets Spark read all rows in a bucket as a single range.

   The bucket number is `farm_hash(key) % N`, where `key` is the join key and `N` is the number of buckets. The following schema assigns each order to one of eight buckets based on its customer ID.

   ```yson
   [
       {name=bucket; type=uint64; sort_order=ascending; expression="farm_hash(customer_id) % 8"};
       {name=customer_id; type=int64; sort_order=ascending};
       {name=order_id; type=int64}
   ]
   ```

   Use a [Sort](../../../../user-guide/data-processing/operations/sort.md) operation to write the source data to the table with this schema, sorting by `bucket`, then `customer_id`. During the sort, {{product-name}} computes the bucket number for each row.

2. In `spark-defaults.conf`, enable bucketed reads and disable distributed reading.

   ```text
   spark.yt.read.hashBucketing.enabled true
   spark.sql.sources.v2.bucketing.enabled true
   spark.yt.read.ytDistributedReading.enabled false
   ```

3. In Spark SQL and when reading with the DataFrame API, qualify the table path with the catalog name, for example ``ytsaurus.`//home/analytics/orders` ``. The default SPYT configuration registers the catalog. If you use your own configuration file, check the value of `spark.sql.catalog.ytsaurus`.

   ```text
   spark.sql.catalog.ytsaurus tech.ytsaurus.spyt.format.bucketing.YtBucketingCatalog
   ```

## Limitations { #limitations }

- Use the path to one static table for each catalog read. SPYT uses an ordinary scan for dynamic tables and for direct path reads through ``yt.`…` `` or `spark.read.yt(...)`.
- For a bucketed scan in SPYT 2.12.0, `farm_hash` must take a single column of a supported type, such as `int64`. In {{product-name}}, you can use `farm_hash(key1, key2) % N`. SPYT uses an ordinary scan for such a table, so even a join on both keys may require a shuffle.
- If SPYT cannot recognize the expression or the bucket count exceeds `spark.yt.read.hashBucketing.maxBuckets` (default `4096`), it uses an ordinary scan.
- To use the bucket layout for a join, the query must read the column used to compute the hash. If the join keys or bucket counts do not match, the plan may include a shuffle.

## Examples { #examples }

### Read orders for one customer { #filter }

```sql
SELECT order_id
FROM ytsaurus.`//home/analytics/orders`
WHERE customer_id = 42
```

The same query with the DataFrame API, assuming an existing Spark session in `spark`:

```python
orders = spark.table("ytsaurus.`//home/analytics/orders`")
result = orders.filter(orders["customer_id"] == 42).select("order_id")
result.collect()
```

`collect()` returns all result rows to the driver.

To see how the `customer_id = 42` filter affects the scan, run the query twice. Set `spark.yt.read.keyColumnsFilterPushdown.enabled=false` for the first run and `true` for the second. In the Spark UI, compare the number of rows the scan returns.

SPYT can also narrow the ranges read within buckets using a filter that Spark computes at runtime through dynamic partition pruning (DPP).

### Join orders to customers { #join }

Suppose the `customers` table has a `region` column and uses the same eight buckets on `customer_id` as `orders`. Use the `MERGE` hint to check whether the physical plan for a sort-merge join requires a shuffle.

```sql
EXPLAIN FORMATTED
SELECT /*+ MERGE(o, c) */ o.order_id, c.region
FROM ytsaurus.`//home/analytics/orders` AS o
JOIN ytsaurus.`//home/analytics/customers` AS c
  ON o.customer_id = c.customer_id
```

The equivalent query with the DataFrame API:

```python
orders = spark.table("ytsaurus.`//home/analytics/orders`").alias("o").hint("merge")
customers = spark.table("ytsaurus.`//home/analytics/customers`").alias("c").hint("merge")

result = orders.join(
    customers,
    orders["customer_id"] == customers["customer_id"],
).select(orders["order_id"], customers["region"])

result.explain(mode="formatted")
```

Find `SortMergeJoin` and follow each input back to its table scan. When Spark joins matching buckets, neither input has an `Exchange hashpartitioning(...)` step. If adaptive execution is enabled, run the query without `EXPLAIN FORMATTED` or execute an action on the `result` DataFrame. Then check the final plan in the Spark UI.

## When to avoid bucketing { #when-to-avoid-bucketing }

- **Joining a small lookup table.** If Spark chooses `BroadcastHashJoin`, it broadcasts the lookup table to the executors. Spark can then join the tables without shuffling the rows of the large table by the join key.
- **The join key differs from the bucketing key.** If orders are bucketed by `customer_id`, joining on `order_id` may require a shuffle.
- **One key value accounts for a large share of the rows.** All orders for one customer go into a single bucket regardless of the bucket count. If that customer accounts for half the orders, one task will read at least half the rows during a full table scan.
- **Queries primarily filter by date range.** If the date is the first sort key, all rows for a period form a single range. If the bucket number comes first and the date second, Spark may need to read a separate range from every bucket.
- **A one-off join of tables that are not already bucketed.** Compare the ordinary join time with the total time to prepare the tables and run the bucketed join. For a single query, sorting the tables is likely to take longer than the shuffle it saves.
