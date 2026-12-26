## Tutorial


Release notes for this component.




**Releases:**

{% cut "**0.0.5**" %}

**Release date:** 2026-12-04


**Release page:** [0.0.5](https://github.com/ytsaurus/ytsaurus/releases/tag/docker/tutorial/0.0.5)


**Docker image:** [0.0.5](https://github.com/orgs/ytsaurus/packages/container/tutorial-chart/784041843?tag=0.0.5)


#### Features
- Add YQL tutorials: filtering a range of partitions, `JOIN`, YSON parsing, ranking, window functions, JSON, word count, sampling, structures, lambdas, and views [5170d68bf06920c95e44b49c543ad2c0a97eb73a, cd2bd8b92aa31c9592af8ca7ca65d926958d755e, c061775844dd46cb4951222c1420e3deaa8782c7, cdaeecb54b481a3e870dbfb9a68dab81f29ec808]
- Create YQL views together with the tutorial data: the `plain` view of the `nomenclature` table and of each table in `orders`, and a separate `orders_with_prices` view that joins orders, nomenclature, and prices. The `orders_with_prices` view is created by a YQL query in Query Tracker [cdaeecb54b481a3e870dbfb9a68dab81f29ec808]
- The `name` column of the `nomenclature` table and the `order_uuid` column of the tables in `orders` now have the `utf8` type instead of `string` [c061775844dd46cb4951222c1420e3deaa8782c7]

{% endcut %}


{% cut "**0.0.4**" %}

**Release date:** 2026-04-16


**Release page:** [0.0.4](https://github.com/ytsaurus/ytsaurus/releases/tag/docker%2Ftutorial%2F0.0.4)


**Docker image:** [0.0.4](https://github.com/orgs/ytsaurus/packages/container/tutorial-chart/784041843?tag=0.0.4)


Tutorial chart release 0.0.4.

{% endcut %}


{% cut "**0.0.3**" %}

**Release date:** 2026-02-13


**Release page:** [0.0.3](https://github.com/ytsaurus/ytsaurus/releases/tag/docker%2Ftutorial%2F0.0.3)


**Docker image:** [0.0.3](https://github.com/orgs/ytsaurus/packages/container/tutorial-chart/784041843?tag=0.0.3)


Tutorial chart release 0.0.3.

{% endcut %}


{% cut "**0.0.2**" %}

**Release date:** 2025-12-19


**Release page:** [0.0.2](https://github.com/ytsaurus/ytsaurus/releases/tag/docker%2Ftutorial%2F0.0.2)


**Docker image:** [0.0.2](https://github.com/orgs/ytsaurus/packages/container/tutorial-chart/784041843?tag=0.0.2)


Tutorial chart release 0.0.2.

{% endcut %}

