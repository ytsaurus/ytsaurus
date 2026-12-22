# Working with files

## File {#file}

| Value type | Default value | Static/<br/>dynamic |
| --- | --- | --- |
| Two or three string arguments — alias, URL, and optional token name | — | Static |

Attach a file to the query by URL. For attaching files you can use the built-in functions [FilePath and FileContent](../../builtins/basic.md#filecontent). This `PRAGMA` is a universal alternative to attaching files using built-in mechanisms of web or console clients.

Usage example:

```yql
-- Attach a file from the Cypress.
PRAGMA File('file.txt', 'yt://{{production-cluster}}/tmp/my-file.txt');

SELECT "Content of "
  || FilePath("file.txt")
  || ":\n"
  || FileContent("file.txt");
```

YQL reserves the right to cache files at the URL for an indefinite period, hence, if there is a significant change in the content behind it, we strongly recommend to modify the URL by adding or modifying dummy parameters.

If the token name is specified, its value will be used to access the target system.

## FileOption

| Value type | Default value | Static/<br/>dynamic |
|-------------------------------------------------|--------------|--------------------------------|
| Three string arguments: alias, key, value | — | Static |

Set the option by the specified key for the specified file to the specified value. The file with this alias should already be declared through [PRAGMA File](#file) or attached to the query.

Currently supported options:

| Key | Value range | Description |
|-------------------------|-------------------|---------------------------------------------------------------------------------------------------------------------------------------|
| `bypass_artifact_cache` | `true`/`false` | Manages [caching]({{yt-docs-root}}/user-guide/data-processing/operations/operations-options#fajly) |

Example:

```yql
PRAGMA FileOption("<file-name>", "bypass_artifact_cache", "true");
```

## Folder {#folder}

| Value type | Default value | Static/<br/>dynamic |
| --- | --- | --- |
| Two or three string arguments — prefix, URL, and optional token name | — | Static |

Attaches files from a directory and its subdirectories to the query. As with [`PRAGMA File`](#file), each file has an alias. It consists of the prefix, a slash (`/`), and the relative file path. You can pass a token name as the third argument to access the files.

For example, suppose that the `//home/data` directory on `<cluster>` contains a file named `dir/message.txt` with the text `hello`. This query returns `hello`.

```yql
PRAGMA Folder("files", "yt://<cluster>/home/data");
SELECT FileContent("files/dir/message.txt");
```

## Library

| Value type | Default value | Static/<br/>dynamic |
| --- | --- | --- |
| One or two arguments: file name and optional URL | — | Static |

Treat the specified attached file as a library from which you can do [IMPORT](../export_import.md). The syntax type for the library is determined from the file extension:
* `.sql`: For the YQL dialect of SQL <span style="color: green;">(recommended)</span>.
* `.yqls`: For {% if audience == "internal"  %}[s-expressions]({{yql.s-expressions-link}}){% else %}s-expressions{% endif %}.

Example with a file attached to the query:

```yql
PRAGMA library("a.sql");
IMPORT a SYMBOLS $x;
SELECT $x;
```

If the URL is specified, the library is downloaded from the URL rather than from the previously attached file as in the following example:

```yql
PRAGMA library("a.sql","https://raw.githubusercontent.com/ytsaurus/ytsaurus/refs/heads/main/yt/docs/code-examples/yql/pragma-library-example");
IMPORT a SYMBOLS $x;
SELECT $x;
```

In this case, you can use text parameter value substitution in the URL:

```yql
DECLARE $_ver AS STRING; -- "pragma-library-example"
PRAGMA library("a.sql","https://raw.githubusercontent.com/ytsaurus/ytsaurus/refs/heads/main/yt/docs/code-examples/yql/{$_ver}");
IMPORT a SYMBOLS $x;
SELECT $x;
```

## DynamicLibrary {#dynamiclibrary}

In language version [2026.03](../../changelog/2026.03.md#dynamic-libraries), you can register a library directly in a query. Use [DynamicImport](../../builtins/basic.md#dynamicimport) to access the expressions that the library exports.

#|
|| **Arguments** | **Default** | **Pragma type** ||
|| Two or three strings — module name, library code, and syntax (optional) | — | Static ||
|#

```yql
$content = '$value = ' || CAST(42 AS String) || '; EXPORT $value;';
PRAGMA DynamicLibrary('computed', $content, 'yql');
$value = DynamicImport('computed', '$value');
SELECT $value; -- 42
```

- Specify a nonempty module name without `/`. In this example, the full module name is `/dynlib/computed`. YQL preserves the extension, so `name` and `name.sql` are different modules. If you register the same name more than once, YQL uses the first declaration.
- Pass the library code as a string literal or a named string expression (`$content`).
- Specify the syntax as `'yql'` (SQL v1, the default) or `'yqls'` (S-expressions). SQL code can start with `--!ansi_lexer`.

To generate library code, you can use expressions exported by previously declared libraries. This also works for chains of dependencies. YQL registers those libraries before it evaluates the expression that generates the code.

YQL resolves `DynamicImport` calls inside a library when it processes the exported expression that uses them. This also applies to imports generated with [FuncCode](../../builtins/codegen.md#funccode) and [EvaluateCode](../../builtins/codegen.md#evaluatecode). The query fails if the module isn't registered by then or doesn't export the specified symbol.

{% note warning %}

Embedding unvalidated user input in the library's SQL code can lead to SQL injection. Keep user data separate from executable code. Use [QuoteCode](../../builtins/codegen.md#quotecode) and [EvaluateCode](../../builtins/codegen.md#evaluatecode) to work with query fragments.

{% endnote %}

## Package

| Value type | Default value | Static/<br/>dynamic |
| --- | --- | --- |
| Two or three arguments: package name, URL, and optional token | — | Static |

In Query Tracker, specify a directory on a {{product-name}} cluster using the `yt://<cluster>/<path>` URL format.

Attach a hierarchical set of files to the query by URL, treating them as a package with the specified name, an interrelated set of libraries.

The package name is expected in ``project_name.package_name`` format; package libraries can then be used to make [IMPORT](../export_import.md) with a module name like ``pkg.project_name.package_name.maybe.nested.module.name``.

Example for a package with a flat hierarchy consisting of two libraries, foo.sql and bar.sql:

```yql
PRAGMA package({{yql.pages.syntax.pragma.package}});
IMPORT pkg.project.package.foo SYMBOLS $foo;
IMPORT pkg.project.package.bar SYMBOLS $bar;
SELECT $foo, $bar;
```

In this case, you can use text parameter value substitution in the URL:

```yql
DECLARE $_path AS STRING; -- "path"
PRAGMA package({{yql.pages.syntax.pragma.package-var}});
IMPORT pkg.project.package.foo SYMBOLS $foo;
IMPORT pkg.project.package.bar SYMBOLS $bar;
SELECT $foo, $bar;
```

## OverrideLibrary

| Value type | Default value | Static/<br/>dynamic |
| --- | --- | --- |
| One argument: file name | — | Static |

Interpret the specified attached file as a library and override one of the package libraries with it.

The file name should be in the format ``project_name/package_name/maybe/nested/module/name.EXTENSION``, [PRAGMA Library](#library) extensions are supported.

Example:

```yql
PRAGMA package({{yql.pages.syntax.pragma.package}});
PRAGMA override_library("project/package/maybe/nested/module/name.sql");

IMPORT pkg.project.package.foo SYMBOLS $foo;
SELECT $foo;
```
