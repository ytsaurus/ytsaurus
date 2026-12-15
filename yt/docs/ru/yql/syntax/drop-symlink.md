# DROP SYMLINK

`DROP SYMLINK` удаляет [символическую ссылку](../../user-guide/storage/links.md) в {{product-name}}. Целевая таблица остаётся без изменений. Ссылку можно удалить, даже если самой таблицы уже нет.

## Доступность {#availability}

Команда доступна с версии языка [2026.03](../changelog/2026.03.md). Чтобы использовать команду в Query Tracker, убедитесь, что YQL-агент разрешает эту версию.

## Синтаксис {#syntax}

```yql
DROP SYMLINK [IF EXISTS] [cluster.]`//path/to/link`;
```

Укажите кластер перед путём ссылки или выберите его с помощью [USE](use.md).

Если по указанному пути нет объекта, команда завершится с ошибкой. Чтобы избежать этой ошибки, укажите `IF EXISTS`. Если по указанному пути находится объект другого типа, команда завершится с ошибкой даже с `IF EXISTS`.

Путь ссылки можно задать [именованным выражением](expressions.md#named-nodes) типа `String`. К относительному пути применяется [PRAGMA TablePathPrefix](pragma/global.md#table-path-prefix). Анонимные таблицы с префиксом `@` не поддерживаются.

## Примеры {#examples}

Чтобы удалить ссылку из [примера CREATE SYMLINK](create-symlink.md#examples), подставьте имя своего кластера и путь к созданной ссылке.

```yql
USE some_cluster;
DROP SYMLINK `//home/yql/tutorial/users_link`;
```

Таблица `users` по-прежнему доступна по исходному пути.

Можно указать кластер явно. Если вы уже удалили ссылку, этот запрос завершится без ошибки.

```yql
DROP SYMLINK IF EXISTS some_cluster.`//home/yql/tutorial/users_link`;
```

## См. также {#see-also}

* [CREATE SYMLINK](create-symlink.md)
