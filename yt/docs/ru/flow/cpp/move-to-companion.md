# Как перенести C++ process-функцию из воркера в companion

В пайплайне [Word Count](examples/word_count.md) функция `TWordCountFunction` считает слова и записывает результат во внешнюю таблицу. Перенесём только компьютейшен `counter` в отдельный процесс. Источник продолжит работать в воркере. Если слово уже встретилось дважды, после переноса ещё одно вхождение должно увеличить счётчик до `3`.

## Проверьте функцию и её состояние {#check}

Посмотрите, какие клиенты функция создаёт в `Init` и какие методы вызывает при обработке. Например, если функция переопределяет `Sync` или читает внутреннее состояние другого компьютейшена через `state_joiners`, сначала потребуется адаптировать её к [ограничениям C++ companion](../concepts/companion.md#cpp-companion).

- **У функции нет состояния.** Можно переходить к сборке.
- **Состояние во внешней таблице.** В Word Count функция вызывает `InitExternalStateClient` для `/state`. Оставьте существующий `TSimpleExternalStateManager`, путь к таблице, схему ключа и предзагрузку (`auto_preload = %true`). Оба варианта будут обновлять ту же строку.
- **Функция регистрирует внутреннее состояние через `InitClient`.** Если сохранённых значений ещё нет, укажите имя в `parameters.internal_states` компьютейшена. Например, вызову `InitClient(client, "count")` соответствует `internal_states = ["count"]`. При откате придётся учесть и значения, впервые записанные в companion. Если значения уже есть, сначала прочитайте [о переносе накопленного состояния](#existing-internal-state).

## Соберите companion {#build}

Вынесите класс функции в общую библиотеку, если он ещё находится в исполняемом файле воркера. Создайте исполняемый файл companion с зависимостями от этой библиотеки и `yt/yt/flow/library/cpp/companion/server`. Для счётчика подойдёт такая точка входа.

```cpp
#include <yt/yt/flow/examples/cpp/word_count/lib/word_count_functions.h>

#include <yt/yt/flow/library/cpp/companion/server/companion_main.h>
#include <yt/yt/flow/library/cpp/companion/server/pipeline.h>

#include <utility>

int main(int argc, const char** argv)
{
    using namespace NYT::NFlow;

    NCompanionServer::TPipeline pipeline;
    pipeline.AddTransform<NExample::TWordCountFunction>("counter");
    return NCompanionServer::RunCompanionMain(argc, argv, std::move(pipeline));
}
```

Аргумент `"counter"` — существующий идентификатор компьютейшена. Если функция принимает статические или динамические параметры, передайте их типы в `AddTransform`, как при регистрации в воркере. Оставьте макрос `YT_FLOW_DEFINE_PROCESS_FUNCTION` в точке входа прежнего исполняемого файла. В companion класс уже регистрирует `AddTransform`. [Пример сборки]({{source-root}}/yt/yt/flow/examples/cpp/companion_word_count/ya.make)

## Измените конфигурацию {#configure}

1. Доставьте исполняемый файл на воркеры. Например, при запуске через Vanilla добавьте в `vanilla.worker.local_files` запись `word_count_companion = "/path/to/built/companion_word_count"`. Значение — путь к собранному файлу на машине запуска. В рабочем каталоге джоба он появится под именем `word_count_companion`.
1. В `spec.resources` добавьте менеджер, который запустит этот файл.

   ```yson
   CompanionManager = {
       resource_class_name = "NYT::NFlow::NCompanion::TCompanionManager";
       parameters = {
           transport = "yt_rpc";
           entrypoint = {executable = "./word_count_companion";};
       };
   };
   ```

1. В `spec.computations.counter` замените `NYT::NFlow::TProcessFunctionComputation` на `NYT::NFlow::NCompanion::TTransformCompanionComputation` в поле `computation_class_name`. В `required_resource_ids` добавьте `CompanionManager = {worker = %true; controller = %false;}`. Сохраните `processing_function`, параметры функции, потоки, `group_by_schema` и внешний менеджер `/state`. Для других режимов выполнения выберите соответствующий [класс компьютейшена](../concepts/companion.md#vidy-computation-ov-dlya-raboty-s-kompanonami).

## Переключите пайплайн и проверьте результат {#switch}

Сначала проверьте перенос на тестовом пайплайне. Укажите путь к нему в переменной `PIPELINE`. Подайте слово `apple` дважды и дождитесь `count = 2` в таблице счётчиков. Остановите пайплайн с обработкой оставшихся сообщений.

```bash
yt flow stop-pipeline "$PIPELINE" --sync
```

После перехода в `Stopped` разверните воркер с companion и новой спецификацией по [обычной процедуре релиза](../devops/vanilla/releases.md). Запустите пайплайн, если этого не сделал раннер. Подайте `apple` ещё раз и проверьте, что в той же строке теперь `count = 3`. Если строка не обновилась, посмотрите ошибки вычисления.

```bash
yt flow execute "$PIPELINE" describe-computation --input-format json '{"computation_id":"counter"}'
```

Для отката этого примера снова дождитесь `Stopped` и разверните прежнюю версию с тем же путём к внешней таблице. Следующее вхождение `apple` должно увеличить счётчик до `4`. Если из-за ошибок джоба пайплайн застрял в `draining`, воспользуйтесь [процедурой восстановления](../devops/vanilla/releases.md#recovery-from-bad-spec).

## Если внутреннее состояние уже накоплено {#existing-internal-state}

Остановка сохраняет внутреннее состояние. При работе в воркере каждая запись содержит сериализованное значение функции. C++ companion ожидает запись с полем `payload`, содержащим байты этого значения в YSON. При простой смене класса компьютейшена число `2` вызовет ошибку чтения. Словарь `{count=2;}` может быть принят как пустое состояние, и следующий вызов запишет `1`.

Если эти значения нужны, оставьте функцию в воркере, пока на копии данных не проверен перенос в обе стороны. В Flow нет штатной команды для такого переноса. Чтобы посмотреть примеры записей для имени `/count`, выполните команду.

```bash
yt flow read-states "$PIPELINE" --computation-id counter --target key_state --name /count
```

При собственной миграции обработайте все ключи каждого затронутого имени состояния, включая сжатые записи. До запуска переведите читателей состояния, в том числе компьютейшены со `state_joiners`, на тот же формат, что и у пишущей функции. При откате преобразуйте обратно актуальные значения, даже если companion не успел запуститься. Если он успел записать данные, сохраните и эти обновления, в том числе значения новых ключей.
