# Прагмы для работы с файлами

## File {#file}

| Тип значения | По умолчанию | Статическая /<br/>динамическая |
| --- | --- | --- |
| Два или три строковых аргумента — алиас, URL и опциональное имя токена | — | Статическая |

Приложить файл к запросу по URL. Использовать приложенные файлы можно с помощью встроенных функций [FilePath и FileContent](../../builtins/basic.md#filecontent). Данная `PRAGMA` является универсальной альтернативой прикладыванию файлов с использованием встроенных механизмов веб- или консольного клиентов.

Пример:

```yql
-- Прикрепляем файл из Кипариса.
PRAGMA File('file.txt', 'yt://{{production-cluster}}/tmp/my-file.txt');

SELECT "Content of "
  || FilePath("file.txt")
  || ":\n"
  || FileContent("file.txt");
```

Сервис YQL оставляет за собой право кешировать находящиеся за URL файлы на неопределённый срок, поэтому при значимом изменении находящегося за ней содержимого настоятельно рекомендуется модифицировать URL за счёт добавления/изменения незначащих параметров.

При указании имени токена его значение будет использоваться для обращения к целевой системе.

## FileOption

| Тип значения                                    | По умолчанию | Статическая /<br/> динамическая |
|-------------------------------------------------|--------------|--------------------------------|
| Три строковых аргумента — алиас, ключ, значение | —            | Статическая                    |

Установить для указанного файла опцию по заданному ключу в заданное значение. Файл с этим алиасом уже должен быть объявлен через [PRAGMA File](#file) или приложен к запросу.

Поддерживаемые на данный момент опции:

| Ключ                    | Диапазон значений | Описание                                                                                                                              |
|-------------------------|-------------------|---------------------------------------------------------------------------------------------------------------------------------------|
| `bypass_artifact_cache` | `true`/`false`    | Управляет [кешированием]({{yt-docs-root}}/user-guide/data-processing/operations/operations-options#fajly) |

Пример:

```yql
PRAGMA FileOption("<file-name>", "bypass_artifact_cache", "true");
```

## Folder {#folder}

| Тип значения | По умолчанию | Статическая /<br/>динамическая |
| --- | --- | --- |
| Два или три строковых аргумента — префикс, URL и опциональное имя токена | — | Статическая |

Прикладывает к запросу файлы из каталога, включая вложенные каталоги. Как и в [`PRAGMA File`](#file), у каждого файла есть алиас. Он состоит из префикса, символа `/` и относительного пути к файлу. Третьим аргументом можно передать имя токена для доступа к файлам.

Например, в каталоге `//home/data` на кластере `<cluster>` есть файл `dir/message.txt` с текстом `hello`. Запрос вернёт `hello`.

```yql
PRAGMA Folder("files", "yt://<cluster>/home/data");
SELECT FileContent("files/dir/message.txt");
```

{% if audience == "internal" %}

Если YQL-агент выполняет запросы через QT Worker с поддержкой Sandbox, во втором аргументе можно указать URL ресурса Sandbox на {{yql.pages.syntax.pragma.folder-note}}. Ресурс должен содержать каталог.

{% endif %}

## Library

| Тип значения | По умолчанию | Статическая /<br/>динамическая |
| --- | --- | --- |
| Один или два аргумента &mdash; имя файла и опциональный URL | — | Статическая |

Интерпретировать указанный приложенный файл как библиотеку, из которой можно делать [IMPORT](../export_import.md). Тип синтаксиса библиотеки определяется по расширению файла:
* `.sql` для YQL диалекта SQL <span style="color: green;">(рекомендуется)</span>;
* `.yqls` для {% if audience == "internal"  %}[s-expressions]({{yql.s-expressions-link}}){% else %}s-expressions{% endif %}.

Пример с приложенным файлом к запросу:

```yql
PRAGMA library("a.sql");
IMPORT a SYMBOLS $x;
SELECT $x;
```

В случае указания URL библиотека скачивается с него, а не с предварительного приложенного файла, как в следующем примере:
{% if audience == "internal" %}
```yql
PRAGMA library("a.sql","{{corporate-paste}}/5618566/text");
IMPORT a SYMBOLS $x;
SELECT $x;
```

При этом можно использовать подстановку текстовых параметров в URL:

```yql
DECLARE $_ver AS STRING; -- "5618566"
PRAGMA library("a.sql","{{corporate-paste}}/{$_ver}/text");
IMPORT a SYMBOLS $x;
SELECT $x;
```
{% else %}

```yql
PRAGMA library("a.sql","https://raw.githubusercontent.com/ytsaurus/ytsaurus/refs/heads/main/yt/docs/code-examples/yql/pragma-library-example");
IMPORT a SYMBOLS $x;
SELECT $x;
```

При этом можно использовать подстановку текстовых параметров в URL:

```yql
DECLARE $_ver AS STRING; -- "pragma-library-example"
PRAGMA library("a.sql","https://raw.githubusercontent.com/ytsaurus/ytsaurus/refs/heads/main/yt/docs/code-examples/yql/{$_ver}");
IMPORT a SYMBOLS $x;
SELECT $x;
```
{% endif %}

## DynamicLibrary {#dynamiclibrary}

В версии языка [2026.03](../../changelog/2026.03.md#dynamic-libraries) можно зарегистрировать библиотеку прямо в запросе. Чтобы получить выражения, которые она экспортирует, используйте [DynamicImport](../../builtins/basic.md#dynamicimport).

#|
|| **Аргументы** | **По умолчанию** | **Тип прагмы** ||
|| Две или три строки — имя модуля, код библиотеки и синтаксис (необязательно) | — | Статическая ||
|#

```yql
$content = '$value = ' || CAST(42 AS String) || '; EXPORT $value;';
PRAGMA DynamicLibrary('computed', $content, 'yql');
$value = DynamicImport('computed', '$value');
SELECT $value; -- 42
```

- Укажите непустое имя модуля без символа `/`. В примере полное имя модуля — `/dynlib/computed`. Расширение сохраняется, поэтому `name` и `name.sql` — разные модули. Если зарегистрировать модуль с одним именем несколько раз, YQL использует первое объявление.
- Передайте код библиотеки строковым литералом или именованным строковым выражением (`$content`).
- Укажите синтаксис `'yql'` (SQL v1, по умолчанию) или `'yqls'` (S-выражения). SQL-код может начинаться с `--!ansi_lexer`.

Код библиотеки можно вычислить с помощью выражений, которые экспортируют ранее объявленные библиотеки. Это работает и для цепочки зависимостей. YQL дожидается регистрации этих библиотек перед вычислением кода.

Если экспортированное выражение содержит вызов `DynamicImport`, YQL ищет нужный символ только при обработке этого выражения. То же правило действует для импортов, созданных через [FuncCode](../../builtins/codegen.md#funccode) и [EvaluateCode](../../builtins/codegen.md#evaluatecode). Если к этому моменту модуль не зарегистрирован или в нём нет указанного символа, запрос завершится ошибкой.

{% note warning %}

Не вставляйте непроверенные пользовательские данные в SQL-код библиотеки. Это может привести к SQL-инъекции. Отделяйте данные от исполняемого кода. Для работы с фрагментами запроса используйте [QuoteCode](../../builtins/codegen.md#quotecode) и [EvaluateCode](../../builtins/codegen.md#evaluatecode).

{% endnote %}

## Package

| Тип значения | По умолчанию | Статическая /<br/>динамическая |
| --- | --- | --- |
| Два или три аргумента &mdash; имя пакета, URL и опциональный токен | — | Статическая |

В Query Tracker укажите URL каталога на кластере {{product-name}} в формате `yt://<cluster>/<path>`.

Приложить иерархический набор файлов к запросу по URL, интерпретируя их в качестве пакета с указанным именем &mdash; взаимосвязанного набора библиотек.

Имя пакета ожидается в формате ``project_name.package_name``; из библиотек пакета в дальнейшем можно делать [IMPORT](../export_import.md) с именем модуля вида ``pkg.project_name.package_name.maybe.nested.module.name``.

Пример для пакета с плоской иерархией, состоящего из двух библиотек &mdash; foo.sql и bar.sql:

```yql
PRAGMA package({{yql.pages.syntax.pragma.package}});
IMPORT pkg.project.package.foo SYMBOLS $foo;
IMPORT pkg.project.package.bar SYMBOLS $bar;
SELECT $foo, $bar;
```

При этом можно использовать подстановку текстовых параметров в URL:

```yql
DECLARE $_path AS STRING; -- "path"
PRAGMA package({{yql.pages.syntax.pragma.package-var}});
IMPORT pkg.project.package.foo SYMBOLS $foo;
IMPORT pkg.project.package.bar SYMBOLS $bar;
SELECT $foo, $bar;
```

## OverrideLibrary

| Тип значения | По умолчанию | Статическая /<br/>динамическая |
| --- | --- | --- |
| Один аргумент &mdash; имя файла | — | Статическая |

Интерпретировать указанный приложенный файл как библиотеку и перекрыть ей одну из библиотек пакета.

Имя файла ожидается в формате ``project_name/package_name/maybe/nested/module/name.EXTENSION``, поддерживаются аналогичные [PRAGMA Library](#library) расширения.

Пример:

```yql
PRAGMA package({{yql.pages.syntax.pragma.package}});
PRAGMA override_library("project/package/maybe/nested/module/name.sql");

IMPORT pkg.project.package.foo SYMBOLS $foo;
SELECT $foo;
```
