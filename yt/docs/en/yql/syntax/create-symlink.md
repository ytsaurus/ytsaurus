# CREATE SYMLINK

`CREATE SYMLINK` creates a [symbolic link](../../user-guide/storage/links.md) to a table in {{product-name}}. The link lets you access the same table at another path without copying the data.

## Availability {#availability}

The statement is available starting with language version [2026.03](../changelog/2026.03.md). To use the statement in Query Tracker, make sure the YQL Agent allows this version.

## Syntax {#syntax}

```yql
CREATE SYMLINK [IF NOT EXISTS] [cluster.]`//path/to/link` TO `//path/to/target`;
```

The link `//path/to/link` and the target table `//path/to/target` must be on the same cluster. Specify the cluster before the link path or select it with [USE](use.md). After `TO`, specify only the table path.

The target table must exist. If an object already exists at the link path, the statement fails. With `IF NOT EXISTS`, the statement leaves the existing object unchanged. In particular, it doesn't redirect an existing link to a different table.

You can specify both paths as [named expressions](expressions.md#named-nodes) of type `String`. [PRAGMA TablePathPrefix](pragma/global.md#table-path-prefix) applies to relative paths. Anonymous tables with the `@` prefix aren't supported.

## Examples {#examples}

Replace `some_cluster` with your cluster name. Replace `//home/yql/tutorial` with the path to an empty directory where you can create tables and links.

First, create a `users` table with one row. Run this query separately.

```yql
USE some_cluster;
INSERT INTO `//home/yql/tutorial/users` (id, name) VALUES (1, "Alice");
```

Create the `users_link` link and use it to read the data. [COMMIT](commit.md) ensures that the link exists before `SELECT` runs.

```yql
USE some_cluster;
CREATE SYMLINK `//home/yql/tutorial/users_link` TO `//home/yql/tutorial/users`;
COMMIT;
SELECT id, name FROM `//home/yql/tutorial/users_link`;
```

The query returns one row with the values `1` and `Alice`.

You can specify the cluster explicitly. If the link from the previous example already exists, the statement makes no changes.

```yql
CREATE SYMLINK IF NOT EXISTS some_cluster.`//home/yql/tutorial/users_link` TO `//home/yql/tutorial/users`;
```

To create another link to the same table, set a common path prefix and use named expressions.

```yql
USE some_cluster;
PRAGMA TablePathPrefix = "//home/yql/tutorial";

$link = "current_users";
$target = "users";

CREATE SYMLINK $link TO $target;
```

## See also {#see-also}

* [DROP SYMLINK](drop-symlink.md)
