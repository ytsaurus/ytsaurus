# CREATE SYMLINK

`CREATE SYMLINK` создаёт [символическую ссылку](../../user-guide/storage/links.md) на таблицу в {{product-name}}. Ссылка позволяет обращаться к той же таблице по другому пути без копирования данных.

## Доступность {#availability}

Команда доступна с версии языка [2026.03](../changelog/2026.03.md). Чтобы использовать команду в Query Tracker, убедитесь, что YQL-агент разрешает эту версию.

## Синтаксис {#syntax}

```yql
CREATE SYMLINK [IF NOT EXISTS] [cluster.]`//path/to/link` TO `//path/to/target`;
```

Ссылка `//path/to/link` и целевая таблица `//path/to/target` должны находиться на одном кластере. Укажите кластер перед путём ссылки или выберите его с помощью [USE](use.md). После `TO` укажите только путь к таблице.

Целевая таблица должна существовать. Если путь ссылки уже занят, команда завершится с ошибкой. С `IF NOT EXISTS` команда оставит существующий объект без изменений. В частности, она не перенаправит существующую ссылку на другую таблицу.

Оба пути можно задать [именованными выражениями](expressions.md#named-nodes) типа `String`. К относительным путям применяется [PRAGMA TablePathPrefix](pragma/global.md#table-path-prefix). Анонимные таблицы с префиксом `@` не поддерживаются.

## Примеры {#examples}

Замените `some_cluster` на имя своего кластера, а `//home/yql/tutorial` — на путь к пустому каталогу, где вы можете создавать таблицы и ссылки.

Сначала создайте таблицу `users` с одной строкой. Выполните этот запрос отдельно.

```yql
USE some_cluster;
INSERT INTO `//home/yql/tutorial/users` (id, name) VALUES (1, "Alice");
```

Создайте ссылку `users_link` и прочитайте через неё данные. [COMMIT](commit.md) завершает создание ссылки до выполнения `SELECT`.

```yql
USE some_cluster;
CREATE SYMLINK `//home/yql/tutorial/users_link` TO `//home/yql/tutorial/users`;
COMMIT;
SELECT id, name FROM `//home/yql/tutorial/users_link`;
```

Запрос вернёт одну строку со значениями `1` и `Alice`.

Можно указать кластер явно. Если ссылка из предыдущего примера уже есть, команда ничего не изменит.

```yql
CREATE SYMLINK IF NOT EXISTS some_cluster.`//home/yql/tutorial/users_link` TO `//home/yql/tutorial/users`;
```

Чтобы создать ещё одну ссылку на ту же таблицу, задайте общий префикс путей и используйте именованные выражения.

```yql
USE some_cluster;
PRAGMA TablePathPrefix = "//home/yql/tutorial";

$link = "current_users";
$target = "users";

CREATE SYMLINK $link TO $target;
```

## См. также {#see-also}

* [DROP SYMLINK](drop-symlink.md)
