## Excel-integration


Release notes for this component.




**Releases:**

{% cut "**0.0.2**" %}

**Release date:** 2026-12-04


**Release page:** [0.0.2](https://github.com/ytsaurus/ytsaurus-excel-integration/releases/tag/docker/excel/0.0.2)


**Helm chart:** [0.0.2](https://github.com/orgs/ytsaurus/packages/container/ytsaurus-excel-chart/1697320089?tag=0.0.2)


#### Features

- Exporter: the export APIs accept an optional `types` parameter, `true` by default. With `types=false`, the YT type row is not written, and the data starts on row 2 ([#7](https://github.com/ytsaurus/ytsaurus-excel-integration/pull/7)).
- Exporter and uploader: the cluster configuration has a `use_tls` option that enables TLS for connections to the cluster ([#5](https://github.com/ytsaurus/ytsaurus-excel-integration/pull/5)).

#### Fixes

- Exporter: strings longer than the Excel cell limit are truncated by characters instead of bytes, so a UTF-8 character is no longer cut in half.
- Uploader: cell formatting is ignored when column names and types are read from the heading rows.

#### Security

- The images are built with Go 1.27.4. Go dependencies are updated, including `golang.org/x/crypto`, `golang.org/x/net`, `golang.org/x/text` and `excelize`. This removes the known Critical and High vulnerabilities reported for the images of 0.0.1.


{% endcut %}


{% cut "**0.0.1**" %}

**Release date:** 2026-01-23


**Release page:** [0.0.1](https://github.com/ytsaurus/ytsaurus-excel-integration/releases/tag/docker/excel/0.0.1)


**Helm chart:** [0.0.1](https://github.com/orgs/ytsaurus/packages/container/ytsaurus-excel-chart/679171832?tag=0.0.1)


We are happy to announce the first public release of the YTsaurus Excel Integration Helm chart.

Check out the installation guide: [Excel integration](https://ytsaurus.tech/docs/en/admin-guide/install-excel)


{% endcut %}

