#pragma once
#include "public.h"

#include <yt/yt/core/profiling/timing.h>

#include <optional>

namespace NYT::NServer {

////////////////////////////////////////////////////////////////////////////////

//! A max-min balancing device.
/*!
 *  Balances several contenders in a way that aims to minimize their difference
 *  in weight. (It does so by maximizing the weight of the least weighty
 *  contender.) The weights are increased manually by the client of the class
 *  and are then periodically decayed (see ctor parameters).
 *
 *  Contenders are added via #AddContender() and are passed around by-value.
 *  This means that:
 *    1. contenders must be copyable, and copying them must be cheap;
 *    2. comparing two contenders via == must return true iff they're identical,
 *       i.e. represent one and the same contender;
 *    3. contenders must support THash<T>, with equal contenders having equal hashes.
 *  #AddContender() shouldn't be called twice with equal arguments.
 *  Indexes and pointers make ideal contenders. Iterators are suitable if
 *  they have a compatible THash specialization.
 *
 *  The contender with the minimum weight is chosen via #ChooseWinner().
 *
 *  #ChooseRangeWinner() selects among added contenders in a caller-provided range.
 *
 *  To increase the contender's weight, use #AddWeight() for elements known to exist.
 *  #TryAddContender() may be used to initialize contenders lazily before selection.
 *
 *  Not thread safe.
 */
template <typename T, typename W>
class TDecayingMaxMinBalancer
{
public:
    TDecayingMaxMinBalancer(W decayFactor, TDuration decayInterval);

    //! Contender must not be already added.
    void AddContender(T contender, W initialWeight = W());

    //! Returns true if the contender was added, false if it was already present.
    bool TryAddContender(T contender, W initialWeight = W());

    //! Returns null if there aren't any contenders.
    //! Complexity: linear in the number of stored contenders.
    std::optional<T> ChooseWinner() const;

    //! All contenders in the range must have been added to the balancer.
    //! Complexity: linear in the size of the range.
    template <typename R>
    std::optional<T> ChooseRangeWinner(R&& range) const;

    void AddWeight(T winner, W extraWeight);

    void ResetWeights();

private:
    void MaybeDecay();

    W DecayFactor_;
    NProfiling::TCpuDuration DecayInterval_;
    NProfiling::TCpuInstant NextDecayInstant_;

protected: // for testing
    THashMap<T, W> ContenderToWeight_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NServer

#define MAX_MIN_BALANCER_INL_H_
#include "max_min_balancer-inl.h"
#undef MAX_MIN_BALANCER_INL_H_
