#pragma once

#include <util/generic/map.h>
#include <util/generic/maybe.h>
#include <util/generic/noncopyable.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace NYql::NTaskRunnerProxy {

struct TProportionalRunnerKey {
    // Empty for the builtin executable.
    TString ObjectId;
    bool EnablePorto = false;
    TMaybe<ui64> MemoryLimit;
    TString Layer;

    bool operator==(const TProportionalRunnerKey&) const = default;
    bool operator<(const TProportionalRunnerKey& other) const;
};

class TProportionalRunnerPolicy: private TNonCopyable {
public:
    TProportionalRunnerPolicy(int budget, ui32 windowSize, TMaybe<TProportionalRunnerKey> bootstrapKey = Nothing());

    void Observe(const TProportionalRunnerKey& key);
    const TMap<TProportionalRunnerKey, int>& GetTargets() const;
    bool HasRecentDemand(const TProportionalRunnerKey& key) const;

private:
    struct TFrequency {
        ui32 Count = 0;
        ui32 LastSlot = 0;
    };

    const int Budget;
    const ui32 WindowSize;
    using TFrequencies = TMap<TProportionalRunnerKey, TFrequency>;
    TFrequencies Frequencies;
    TVector<TFrequencies::iterator> Window;
    ui32 NextSlot = 0;
    TMap<TProportionalRunnerKey, int> Quotas;
    bool Bootstrap;
};

} // namespace NYql::NTaskRunnerProxy
