## Инструкция

Заметки о релизах этого компонента.




**Релизы:**

{% cut "**0.0.5**" %}

**Дата релиза:** 2026-12-04


**Страница релиза:** [0.0.5](https://github.com/ytsaurus/ytsaurus/releases/tag/docker/tutorial/0.0.5)


**Docker-образ:** [0.0.5](https://github.com/orgs/ytsaurus/packages/container/tutorial-chart/784041843?tag=0.0.5)


#### Новые возможности
- Добавлены примеры запросов на YQL для фильтрации диапазона партиций, соединения таблиц с помощью `JOIN`, разбора YSON, ранжирования, работы с оконными функциями и JSON, подсчёта слов, случайной выборки данных, работы со структурами, лямбда-функциями и представлениями. [5170d68bf06920c95e44b49c543ad2c0a97eb73a, cd2bd8b92aa31c9592af8ca7ca65d926958d755e, c061775844dd46cb4951222c1420e3deaa8782c7, cdaeecb54b481a3e870dbfb9a68dab81f29ec808]
- Вместе с учебными данными теперь создаются представления YQL. Для таблицы `nomenclature` и каждой таблицы в `orders` создаётся представление `plain`. Отдельное представление `orders_with_prices` объединяет данные о заказах, номенклатуре и ценах. Представление `orders_with_prices` создаётся запросом на YQL в Query Tracker. [cdaeecb54b481a3e870dbfb9a68dab81f29ec808]
- Тип столбца `name` в таблице `nomenclature` и столбца `order_uuid` в таблицах из `orders` изменён со `string` на `utf8`. [c061775844dd46cb4951222c1420e3deaa8782c7]

{% endcut %}


{% cut "**0.0.4**" %}

**Дата релиза:** 2026-04-16


**Страница релиза:** [0.0.4](https://github.com/ytsaurus/ytsaurus/releases/tag/docker%2Ftutorial%2F0.0.4)


**Docker-образ:** [0.0.4](https://github.com/orgs/ytsaurus/packages/container/tutorial-chart/784041843?tag=0.0.4)


Релиз чарта Tutorial 0.0.4.

{% endcut %}


{% cut "**0.0.3**" %}

**Дата релиза:** 2026-02-13


**Страница релиза:** [0.0.3](https://github.com/ytsaurus/ytsaurus/releases/tag/docker%2Ftutorial%2F0.0.3)


**Docker-образ:** [0.0.3](https://github.com/orgs/ytsaurus/packages/container/tutorial-chart/784041843?tag=0.0.3)


Релиз чарта Tutorial 0.0.3.

{% endcut %}


{% cut "**0.0.2**" %}

**Дата релиза:** 2025-12-19


**Страница релиза:** [0.0.2](https://github.com/ytsaurus/ytsaurus/releases/tag/docker%2Ftutorial%2F0.0.2)


**Docker-образ:** [0.0.2](https://github.com/orgs/ytsaurus/packages/container/tutorial-chart/784041843?tag=0.0.2)


Релиз чарта Tutorial 0.0.2.

{% endcut %}
