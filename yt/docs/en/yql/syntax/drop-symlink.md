# DROP SYMLINK

`DROP SYMLINK` deletes a [symbolic link](../../user-guide/storage/links.md) in {{product-name}}. The target table remains unchanged. You can delete the link even if the table no longer exists.

## Availability {#availability}

The statement is available starting with language version [2026.03](../changelog/2026.03.md). To use the statement in Query Tracker, make sure the YQL Agent allows this version.

## Syntax {#syntax}

```yql
DROP SYMLINK [IF EXISTS] [cluster.]`//path/to/link`;
```

Specify the cluster before the link path or select it with [USE](use.md).

If no object exists at the specified path, the statement fails. Use `IF EXISTS` to avoid this error. If the path points to an object of another type, the statement fails even with `IF EXISTS`.

You can specify the link path as a [named expression](expressions.md#named-nodes) of type `String`. [PRAGMA TablePathPrefix](pragma/global.md#table-path-prefix) applies to relative paths. Anonymous tables with the `@` prefix aren't supported.

## Examples {#examples}

To delete the link from the [CREATE SYMLINK example](create-symlink.md#examples), substitute your cluster name and link path.

```yql
USE some_cluster;
DROP SYMLINK `//home/yql/tutorial/users_link`;
```

You can still access the `users` table at its original path.

You can specify the cluster explicitly. If you already deleted the link, this query completes without an error.

```yql
DROP SYMLINK IF EXISTS some_cluster.`//home/yql/tutorial/users_link`;
```

## See also {#see-also}

* [CREATE SYMLINK](create-symlink.md)
