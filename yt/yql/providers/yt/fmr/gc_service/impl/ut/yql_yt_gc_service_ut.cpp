#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/scope.h>
#include <util/generic/yexception.h>

#include <yt/yql/providers/yt/fmr/coordinator/impl/yql_yt_coordinator_impl.h>
#include <yt/yql/providers/yt/fmr/gc_service/impl/yql_yt_gc_service_impl.h>
#include <yt/yql/providers/yt/fmr/table_data_service/local/impl/yql_yt_table_data_service_local.h>

namespace NYql::NFmr {

    namespace {

        class TBlockingTableDataService final: public ITableDataService {
        public:
            NThreading::TFuture<void> RegisterDeletion(const std::vector<TString>&) override {
                return AllowDeletion.GetFuture();
            }

            NThreading::TFuture<bool> Put(const TString&, const TString&, const TString&) override {
                ythrow yexception() << "Unexpected Put";
            }

            NThreading::TFuture<TMaybe<TString>> Get(const TString&, const TString&) const override {
                ythrow yexception() << "Unexpected Get";
            }

            NThreading::TFuture<void> Delete(const TString&, const TString&) override {
                ythrow yexception() << "Unexpected Delete";
            }

            NThreading::TFuture<void> Clear() override {
                ythrow yexception() << "Unexpected Clear";
            }

            NThreading::TPromise<void> AllowDeletion = NThreading::NewPromise<void>();
        };

    } // namespace

    Y_UNIT_TEST_SUITE(GcServiceTests) {
        Y_UNIT_TEST(GroupDeletionRequest) {
            TString group = "table_id_part_id";
            TString content = "test_content";
            ui64 keysNum = 10000;
            auto tableDataService = MakeLocalTableDataService();
            auto gcService = MakeGcService(tableDataService);

            for (ui64 i = 0; i < keysNum; ++i) {
                TString chunkId = ToString(i);
                tableDataService->Put(group, chunkId, content + ToString(i)).GetValueSync();
            }
            gcService->ClearGarbage({group}).GetValueSync();
            Sleep(TDuration::Seconds(3)); // deleting by prefix, after reigster wait some time for actual deletion

            for (ui64 i = 0; i < keysNum; ++i) {
                TString chunkId = ToString(i);
                UNIT_ASSERT(!tableDataService->Get(group, chunkId).GetValueSync());
            }
        }
        Y_UNIT_TEST(MaxInflightGroupDeletionRequestsExceeded) {
            const auto timeout = TDuration::Seconds(5);
            TGcServiceSettings settings;
            settings.GroupDeletionRequestMaxBatchSize = 2;
            settings.MaxInflightGroupDeletionRequests = 4;
            settings.TimeToSleepBetweenGroupDeletionRequests = TDuration::MilliSeconds(1);
            auto tableDataService = MakeIntrusive<TBlockingTableDataService>();
            auto gcService = MakeGcService(tableDataService, settings);
            Y_DEFER {
                tableDataService->AllowDeletion.TrySetValue();
            };

            // The second batch can only enter the queue once the worker takes the first.
            gcService->ClearGarbage({"first", "second"}).GetValue(timeout);
            gcService->ClearGarbage({"third", "fourth"}).GetValue(timeout);

            // RegisterDeletion holds the worker, so another batch would reach the exclusive limit.
            auto pending = gcService->ClearGarbage({"fifth", "sixth"});
            UNIT_ASSERT(!pending.Wait(TDuration::MilliSeconds(100)));

            tableDataService->AllowDeletion.SetValue();
            pending.GetValue(timeout);
        }
        Y_UNIT_TEST(ClearDataServiceAfterCoordinatorReload) {
            auto tableDataService = MakeLocalTableDataService();
            auto gcService = MakeGcService(tableDataService);
            tableDataService->Put("first_group", "first_chunk_id", "first_val").GetValueSync();
            tableDataService->Put("sec_group", "sec_chunk_id", "sec_val").GetValueSync();
            auto coordinator = MakeFmrCoordinator(TFmrCoordinatorSettings(), MakeYtCoordinatorService(), gcService);

            UNIT_ASSERT(!tableDataService->Get("first_group", "first_chunk_id").GetValueSync());
            UNIT_ASSERT(!tableDataService->Get("sec_group", "sec_chunk_id").GetValueSync());
        }
    } // Y_UNIT_TEST_SUITE(GcServiceTests)

} // namespace NYql::NFmr
