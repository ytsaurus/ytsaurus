# SPYT

Для установки SPYT на кластер {{product-name}} необходимо запушить в k8s ресурс типа `Spyt`.

Пример спецификации можно найти [по ссылке](https://github.com/ytsaurus/ytsaurus-k8s-operator/blob/main/config/samples/cluster_v1_spyt.yaml):
```yaml
apiVersion: cluster.ytsaurus.tech/v1
kind: Spyt
metadata:
  name: myspyt
spec:
  ytsaurus:
    name:
      minisaurus
  image: ghcr.io/ytsaurus/spyt:{{spyt-version}}
  sparkVersions:
    - "3.5.7"
    - "3.2.2"
```

Запушить спецификацию можно с помощью `kubectl`:

```bash
$ kubectl apply -f cluster_v1_spyt.yaml -n <namespace>
spyt.cluster.ytsaurus.tech/myspyt created
```

После этого k8s оператор запустит несколько Init Job, которые запишут в Кипарис необходимые файлы. Следить за статусом можно с помощью `kubectl`:

```bash
$ kubectl get spyt
NAME     RELEASESTATUS
myspyt   CreatingUser

$ kubectl get spyt
NAME     RELEASESTATUS
myspyt   UploadingIntoCypress

$ kubectl get spyt
NAME     RELEASESTATUS
myspyt   Finished
```

После успешного выполнения всех джобов (когда `RELEASESTATUS` перешел в `Finished`), можно запускать `SPYT`. Подробнее можно почитать [в отдельном разделе](../../user-guide/data-processing/spyt/launch).

## Установка без доступа в интернет {#offline}

Обычный образ SPYT при установке скачивает дистрибутив Spark из интернета. В закрытом контуре используйте {% if audience == "public" %}[офлайн-образ](../../user-guide/data-processing/spyt/offline-image.md){% else %}офлайн-образ{% endif %} с тегом `<spyt-version>-pyspark-<spark-version>`: в него вложены дистрибутив Spark и `spark-connect_2.12-<spark-version>.jar`. Укажите в спецификации `sparkDistribOffline: true` и ту версию Spark, которая вложена в образ:

```yaml
apiVersion: cluster.ytsaurus.tech/v1
kind: Spyt
metadata:
  name: myspyt
spec:
  ytsaurus:
    name: <ytsaurus-name>
  image: ghcr.io/ytsaurus/spyt:<spyt-version>-pyspark-3.5.8
  sparkDistribOffline: true
  sparkVersions:
    - "3.5.8"
```

После перехода в `Finished` проверьте, что SPYT и Spark опубликованы:

```bash
yt list //home/spark/spyt/releases   # версия SPYT без суффикса образа, например 2.11.2
yt list //home/spark/distrib/3/5/8   # spark-3.5.8-bin-hadoop3.tgz, spark-connect_2.12-3.5.8.jar
```

## Образ для джобов {#job-image}

Драйвер и экзекьюторы Spark запускаются как джобы {{product-name}}. Если в ресурсе `Ytsaurus` задан собственный образ для джобов в поле `spec.jobImage`, в нем должны быть JDK 17 в каталоге `/opt/jdk17` и утилита `unzip`.

Проверьте такой образ ванильной операцией:

```bash
yt vanilla --tasks '{check={job_count=1; command="/opt/jdk17/bin/java -version && unzip -v"}}' --spec '{max_failed_job_count=1}'
```

Операция должна перейти в статус `completed`. Если в образе нет Java или `unzip`, операция завершается с ошибкой `Process exited with code 127`, а в stderr джоба есть строка `command not found` с именем недостающей команды.

## Настройка Query Tracker {#query-tracker}

Чтобы запускать запросы SPYT из Query Tracker, укажите версии Spark и SPYT в узле `//sys/query_tracker/config/query_tracker/spyt_engine`:

- `spark_version` — версия Spark из `//home/spark/distrib`, например `3.5.8`;
- `spyt_version` — версия SPYT из `//home/spark/spyt/releases`, например `2.11.2`.

```bash
yt set //sys/query_tracker/config/query_tracker/spyt_engine/spark_version '"3.5.8"'
yt set //sys/query_tracker/config/query_tracker/spyt_engine/spyt_version '"2.11.2"'
```

### Адрес прокси для драйвера {#query-tracker-proxy}

Укажите адрес HTTP-прокси, доступный из джобов, в настройках по умолчанию для запросов SPYT. Без него драйвер не находит прокси кластера, и запрос остается в статусе `running`. Для кластера в Kubernetes подойдет полное имя сервиса HTTP-прокси:

```bash
yt set //sys/query_tracker/config/query_tracker/spyt_engine/proxy_config '{default_settings={proxy="http-proxies.<namespace>.svc.cluster.local"}}'
```

Интерфейс Query Tracker подставляет `default_settings` в настройки каждого нового запроса SPYT. Клиенты API должны сами передавать `proxy` в `settings` запроса.

### Ресурсы {#query-tracker-resources}

По умолчанию запрос SPYT запускает драйвер с 1 CPU и 1,5 ГБ памяти и два экзекьютора с 1 CPU и 4 ГБ памяти каждый. Если на exec-нодах не хватает ресурсов, джобы экзекьюторов остаются в очереди, а в stderr драйвера повторяется сообщение `Initial job has not accepted any resources`. На небольших кластерах уменьшите значения по умолчанию в `default_settings`, например:

```bash
yt set //sys/query_tracker/config/query_tracker/spyt_engine/proxy_config/default_settings '{proxy="http-proxies.<namespace>.svc.cluster.local";num_executors=1;executor_memory="1G";driver_memory=1073741824}'
```

Описание параметров запроса — в разделе [Параметры конфигурации QT](../../user-guide/data-processing/spyt/connect.md#config).

Для открытия Spark UI в браузере можно установить [Task proxy](../../admin-guide/install-task-proxy.md).

Инструкция по обновлению SPYT подробно описана в статье [Обновление SPYT](../../admin-guide/update/update-spyt.md).
