#include "job_manager.h"

#include <yt/yt/server/lib/controller_agent/job_size_constraints.h>
#include <yt/yt/server/lib/controller_agent/progress_counter.h>

#include <yt/yt/ytlib/chunk_client/data_slice.h>
#include <yt/yt/ytlib/chunk_client/input_chunk.h>

#include <yt/yt/core/ytree/fluent.h>

namespace NYT::NChunkPools {

using namespace NChunkClient;
using namespace NControllerAgent;
using namespace NLogging;
using namespace NTableClient;
using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

void TJobStub::AddDataSlice(const TDataSlicePtr& dataSlice, IChunkPoolInput::TCookie cookie, bool isPrimary)
{
    auto& stripe = GetStripe(dataSlice->GetInputStreamIndex(), isPrimary);
    stripe->DataSlices().push_back(dataSlice);
    if (cookie != IChunkPoolInput::NullCookie) {
        InputCookies_.emplace_back(cookie);
    }

    if (isPrimary) {
        ++PrimarySliceCount_;
        PrimaryDataWeight_ += dataSlice->GetDataWeight();
        PrimaryRowCount_ += dataSlice->GetRowCount();
        PrimaryCompressedDataSize_ += dataSlice->GetCompressedDataSize();
    } else {
        ++ForeignSliceCount_;
        ForeignDataWeight_ += dataSlice->GetDataWeight();
        ForeignRowCount_ += dataSlice->GetRowCount();
        ForeignCompressedDataSize_ += dataSlice->GetCompressedDataSize();
    }
}

void TJobStub::AddPreliminaryForeignDataSlice(const TDataSlicePtr& dataSlice)
{
    PreliminaryForeignDataWeight_ += dataSlice->GetDataWeight();
    PreliminaryForeignRowCount_ += dataSlice->GetRowCount();
    ++PreliminaryForeignSliceCount_;
}

void TJobStub::Finalize()
{
    std::vector<TChunkStripePtr> stripes;
    stripes.reserve(StripeMap_.size());
    for (auto& [streamIndex, stripe] : StripeMap_) {
        YT_VERIFY(!stripe->DataSlices().empty());
        stripes.push_back(std::move(stripe));
    }
    StripeMap_.clear();

    // This order is crucial for ordered map.
    // NB(coteeq): Key is unique (see |GetStripe|), so sort stability should not matter.
    std::sort(stripes.begin(), stripes.end(), [] (const TChunkStripePtr& lhs, const TChunkStripePtr& rhs) {
        auto& lhsSlice = lhs->DataSlices().front();
        auto& rhsSlice = rhs->DataSlices().front();

        return lhsSlice->GetInputStreamIndex() < rhsSlice->GetInputStreamIndex();
    });

    for (auto& stripe : stripes) {
        StripeList_->AddStripe(std::move(stripe));
    }
}

i64 TJobStub::GetDataWeight() const
{
    return PrimaryDataWeight_ + ForeignDataWeight_;
}

i64 TJobStub::GetCompressedDataSize() const
{
    return PrimaryCompressedDataSize_ + ForeignCompressedDataSize_;
}

i64 TJobStub::GetRowCount() const
{
    return PrimaryRowCount_ + ForeignRowCount_;
}

int TJobStub::GetSliceCount() const
{
    return PrimarySliceCount_ + ForeignSliceCount_;
}

i64 TJobStub::GetPreliminaryDataWeight() const
{
    return PrimaryDataWeight_ + PreliminaryForeignDataWeight_;
}

i64 TJobStub::GetPreliminaryRowCount() const
{
    return PrimaryRowCount_ + PreliminaryForeignRowCount_;
}

int TJobStub::GetPreliminarySliceCount() const
{
    return PrimarySliceCount_ + PreliminaryForeignSliceCount_;
}

std::string TJobStub::GetDebugString() const
{
    TStringBuilder builder;
    builder.AppendString("{");
    bool isFirst = true;
    for (const auto& [streamIndex, stripe] : StripeMap_) {
        builder.AppendFormat("(%v): ", streamIndex);
        for (const auto& dataSlice : stripe->DataSlices()) {
            if (isFirst) {
                isFirst = false;
            } else {
                builder.AppendString(", ");
            }
            std::vector<TChunkId> chunkIds;
            for (const auto& chunkSlice : dataSlice->ChunkSlices) {
                chunkIds.push_back(chunkSlice->GetInputChunk()->GetChunkId());
            }
            builder.AppendFormat("{DataWeight: %v, LowerLimit: %v, UpperLimit: %v, InputStreamIndex: %v, ChunkIds: %v}",
                dataSlice->GetDataWeight(),
                dataSlice->LowerLimit(),
                dataSlice->UpperLimit(),
                dataSlice->GetInputStreamIndex(),
                chunkIds);
        }
    }
    builder.AppendString("}");

    return builder.Flush();
}

const TChunkStripePtr& TJobStub::GetStripe(int streamIndex, bool isStripePrimary)
{
    auto& stripe = StripeMap_[streamIndex];
    if (!stripe) {
        stripe = New<TChunkStripe>(/*foreign*/ !isStripePrimary);
    }

    YT_VERIFY(isStripePrimary == !stripe->IsForeign());
    return stripe;
}

////////////////////////////////////////////////////////////////////////////////

void Serialize(const TJobStub& jobStub, IYsonConsumer* consumer)
{
    BuildYsonFluently(consumer)
        .BeginMap()
            .Item("primary_lower_bound").Value(jobStub.GetPrimaryLowerBound())
            .Item("primary_upper_bound").Value(jobStub.GetPrimaryUpperBound())
            .Item("primary_slice_count").Value(jobStub.GetPrimarySliceCount())
            .Item("foreign_slice_count").Value(jobStub.GetForeignSliceCount())
            .Item("primary_row_count").Value(jobStub.GetPrimaryRowCount())
            .Item("foreign_row_count").Value(jobStub.GetForeignRowCount())
            .Item("primary_data_weight").Value(jobStub.GetPrimaryDataWeight())
            .Item("foreign_data_weight").Value(jobStub.GetForeignDataWeight())
            .Item("primary_compressed_data_size").Value(jobStub.GetPrimaryCompressedDataSize())
            .Item("foreign_compressed_data_size").Value(jobStub.GetForeignCompressedDataSize())
        .EndMap();
}

////////////////////////////////////////////////////////////////////////////////

TJobManager::TJob::TJob(TJobManager* owner, std::unique_ptr<TJobStub> jobStub, IChunkPoolOutput::TCookie cookie)
    : IsBarrier_(jobStub->GetIsBarrier())
    , DataWeight_(jobStub->GetDataWeight())
    , RowCount_(jobStub->GetRowCount())
    , LowerBound_(jobStub->GetPrimaryLowerBound())
    , UpperBound_(jobStub->GetPrimaryUpperBound())
    , StripeList_(std::move(jobStub->StripeList_))
    , InputCookies_(std::move(jobStub->InputCookies_))
    , Owner_(owner)
    , CookiePoolIterator_(Owner_->CookiePool_->end())
    , Cookie_(cookie)
    , DataWeightProgressCounterGuard_(owner->DataWeightCounter(), jobStub->GetDataWeight())
    , RowProgressCounterGuard_(owner->RowCounter(), jobStub->GetRowCount())
    , JobProgressCounterGuard_(owner->JobCounter())
{ }

void TJobManager::TJob::SetState(EJobState state)
{
    State_ = state;
    UpdateSelf();
}

void TJobManager::TJob::SetInterruptionReason(NScheduler::EInterruptionReason reason)
{
    InterruptionReason_ = reason;
}

void TJobManager::TJob::ChangeSuspendedStripeCountBy(int delta)
{
    SuspendedStripeCount_ += delta;
    YT_VERIFY(SuspendedStripeCount_ >= 0);
    UpdateSelf();
}

void TJobManager::TJob::Invalidate()
{
    YT_VERIFY(!Invalidated_);
    Invalidated_ = true;
    StripeList_.Reset();
    UpdateSelf();
}

void TJobManager::TJob::Revalidate()
{
    YT_VERIFY(Invalidated_);
    // NB: Only for vanilla jobs.
    YT_VERIFY(!StripeList_);
    StripeList_ = New<TChunkStripeList>();
    Invalidated_ = false;
    UpdateSelf();
}

void TJobManager::TJob::Remove()
{
    YT_VERIFY(!Removed_);
    Removed_ = true;
    StripeList_.Reset();
    UpdateSelf();
}

bool TJobManager::TJob::IsInvalidated() const
{
    return Invalidated_;
}

void TJobManager::TJob::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, State_);
    PHOENIX_REGISTER_FIELD(2, IsBarrier_);
    PHOENIX_REGISTER_FIELD(3, DataWeight_);
    PHOENIX_REGISTER_FIELD(4, RowCount_);
    PHOENIX_REGISTER_FIELD(5, LowerBound_);
    PHOENIX_REGISTER_FIELD(6, UpperBound_);
    PHOENIX_REGISTER_FIELD(7, StripeList_);
    PHOENIX_REGISTER_FIELD(8, InputCookies_);
    PHOENIX_REGISTER_FIELD(9, Owner_);
    PHOENIX_REGISTER_FIELD(10, SuspendedStripeCount_);
    PHOENIX_REGISTER_FIELD(11, Cookie_);
    PHOENIX_REGISTER_FIELD(12, Invalidated_);
    PHOENIX_REGISTER_FIELD(13, Removed_);
    PHOENIX_REGISTER_FIELD(14, DataWeightProgressCounterGuard_);
    PHOENIX_REGISTER_FIELD(15, RowProgressCounterGuard_);
    PHOENIX_REGISTER_FIELD(16, JobProgressCounterGuard_);
    PHOENIX_REGISTER_FIELD(17, InterruptionReason_);

    registrar.AfterLoad([] (TThis* this_, auto& /*context*/) {
        // We must add ourselves to the job pool.
        this_->CookiePoolIterator_ = this_->Owner_->CookiePool_->end();
        this_->UpdateSelf();
    });
}

void TJobManager::TJob::UpdateSelf()
{
    EProgressCategory newProgressCategory;
    if (IsBarrier_ || Removed_) {
        newProgressCategory = EProgressCategory::None;
    } else if (Invalidated_) {
        newProgressCategory = EProgressCategory::Invalidated;
    } else if (State_ == EJobState::Pending) {
        if (SuspendedStripeCount_ == 0) {
            newProgressCategory = EProgressCategory::Pending;
        } else {
            newProgressCategory = EProgressCategory::Suspended;
        }
    } else if (State_ == EJobState::Running) {
        newProgressCategory = EProgressCategory::Running;
    } else if (State_ == EJobState::Completed) {
        newProgressCategory = EProgressCategory::Completed;
    } else {
        YT_ABORT();
    }

    bool inPoolDesired = (newProgressCategory == EProgressCategory::Pending);
    if (InPool() && !inPoolDesired) {
        RemoveSelf();
    } else if (!InPool() && inPoolDesired) {
        AddSelf();
    }

    bool suspendedDesired = (newProgressCategory == EProgressCategory::Suspended);
    if (Suspended_ && !suspendedDesired) {
        ResumeSelf();
    } else if (!Suspended_ && suspendedDesired) {
        SuspendSelf();
    }

    if (newProgressCategory == EProgressCategory::Completed) {
        CallProgressCounterGuards(&TProgressCounterGuard::SetCompletedCategory, InterruptionReason_);
    } else {
        CallProgressCounterGuards(&TProgressCounterGuard::SetCategory, newProgressCategory);
    }
}

void TJobManager::TJob::RemoveSelf()
{
    YT_VERIFY(InPool());
    Owner_->CookiePool_->erase(CookiePoolIterator_);
    CookiePoolIterator_ = Owner_->CookiePool_->end();
}

void TJobManager::TJob::AddSelf()
{
    YT_VERIFY(!InPool());
    CookiePoolIterator_ = Owner_->CookiePool_->insert(Owner_->CookiePool_->end(), Cookie_);
}

bool TJobManager::TJob::InPool() const
{
    return CookiePoolIterator_ != Owner_->CookiePool_->end();
}

void TJobManager::TJob::SuspendSelf()
{
    YT_VERIFY(!Suspended_);
    Suspended_ = true;
}

void TJobManager::TJob::ResumeSelf()
{
    YT_VERIFY(Suspended_);
    Suspended_ = false;
}

template <class... TArgs>
void TJobManager::TJob::CallProgressCounterGuards(void (TProgressCounterGuard::*Method)(TArgs...), const TArgs&... args)
{
    (DataWeightProgressCounterGuard_.*Method)(args...);
    (RowProgressCounterGuard_.*Method)(args...);
    (JobProgressCounterGuard_.*Method)(args...);
}

PHOENIX_DEFINE_TYPE(TJobManager::TJob);

////////////////////////////////////////////////////////////////////////////////

TJobManager::TStripeListComparator::TStripeListComparator(TJobManager* owner)
    : Owner_(owner)
{ }

bool TJobManager::TStripeListComparator::operator()(IChunkPoolOutput::TCookie lhs, IChunkPoolOutput::TCookie rhs) const
{
    const auto& lhsJob = Owner_->Jobs_[lhs];
    const auto& rhsJob = Owner_->Jobs_[rhs];
    if (lhsJob.GetDataWeight() != rhsJob.GetDataWeight()) {
        return lhsJob.GetDataWeight() > rhsJob.GetDataWeight();
    }
    return lhs < rhs;
}

////////////////////////////////////////////////////////////////////////////////

class TJobManager::TJobOrder
{
public:
    //! Position of first cookie.
    DEFINE_BYVAL_RO_PROPERTY(std::optional<int>, FirstCookie);

    //! Subsequent pushes will insert new jobs after |cookie|.
    void Seek(TOutputCookie cookie)
    {
        YT_VERIFY(0 <= cookie && cookie < std::ssize(Neighbors_));
        Current_ = cookie;
    }

    //! Insert job with index |cookie| after current.
    void Push(TOutputCookie cookie)
    {
        EnsureVectorIndex(Neighbors_, cookie);

        auto next = Current_ ? Neighbors_[*Current_].Next : std::nullopt;
        auto prev = Current_;

        if (next) {
            Neighbors_[*next].Prev = cookie;
        }
        Neighbors_[cookie].Next = next;

        if (prev) {
            Neighbors_[*prev].Next = cookie;
        } else {
            YT_VERIFY(!FirstCookie_);
            FirstCookie_ = cookie;
        }
        Neighbors_[cookie].Prev = prev;

        Current_ = cookie;
    }

    //! Removes current job and returns its cookie.
    //! The next job will become current.
    TOutputCookie Remove()
    {
        YT_VERIFY(Current_);
        auto next = Neighbors_[*Current_].Next;
        auto prev = Neighbors_[*Current_].Prev;

        if (prev) {
            Neighbors_[*prev].Next = next;
        }
        if (next) {
            Neighbors_[*next].Prev = prev;
        }

        // Just for sanity.
        Neighbors_[*Current_].Next = std::nullopt;
        Neighbors_[*Current_].Prev = std::nullopt;

        YT_VERIFY(FirstCookie_);
        if (*Current_ == *FirstCookie_) {
            FirstCookie_ = next;
        }

        auto oldCurrent = *Current_;
        Current_ = next;
        return oldCurrent;
    }

    //! Forgets all jobs. Useful for |InvalidateAllJobs|.
    void Reset()
    {
        Neighbors_.clear();
        Current_ = std::nullopt;
        FirstCookie_ = std::nullopt;
    }

    std::optional<TOutputCookie> Next(TOutputCookie cookie) const
    {
        YT_VERIFY(0 <= cookie && cookie < std::ssize(Neighbors_));
        return Neighbors_[cookie].Next;
    }

    std::optional<TOutputCookie> Prev(TOutputCookie cookie) const
    {
        YT_VERIFY(0 <= cookie && cookie < std::ssize(Neighbors_));
        return Neighbors_[cookie].Prev;
    }

    // COMPAT(coteeq)
    void InitializeCompat(int jobCount)
    {
        // Form a bunch of disjoint cycles among jobs.
        // This is fine as long as we do not enlarge jobs at runtime
        // (which we shouldn't do for compatted operations).
        EnsureVectorSize(Neighbors_, jobCount);
    }

private:
    struct TNeighbors
    {
        std::optional<TOutputCookie> Next;
        std::optional<TOutputCookie> Prev;

        PHOENIX_DECLARE_TYPE(TNeighbors, 0xe3fecf76);
    };

    // Maps cookie to its neighbors.
    std::vector<TNeighbors> Neighbors_;

    std::optional<int> Current_;

    PHOENIX_DECLARE_TYPE(TJobOrder, 0xe7c3d856);
};

void TJobManager::TJobOrder::TNeighbors::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, Next);
    PHOENIX_REGISTER_FIELD(2, Prev);
}

PHOENIX_DEFINE_TYPE(TJobManager::TJobOrder::TNeighbors);

void TJobManager::TJobOrder::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, FirstCookie_);
    PHOENIX_REGISTER_FIELD(2, Neighbors_);
    PHOENIX_REGISTER_FIELD(3, Current_);
}

PHOENIX_DEFINE_TYPE(TJobManager::TJobOrder);

////////////////////////////////////////////////////////////////////////////////

TJobManager::TJobManager()
    : CookiePool_(std::make_unique<TCookiePool>(TJobManager::TStripeListComparator(this /*owner*/)))
    , JobOrder_(std::make_unique<TJobOrder>())
{ }

TJobManager::TJobManager(const NLogging::TLogger& logger)
    : CookiePool_(std::make_unique<TCookiePool>(TJobManager::TStripeListComparator(this /*owner*/)))
    , JobOrder_(std::make_unique<TJobOrder>())
    , Logger(logger)
{ }

TJobManager::~TJobManager() = default;

std::vector<IChunkPoolOutput::TCookie> TJobManager::AddJobs(std::vector<std::unique_ptr<TJobStub>> jobStubs)
{
    if (jobStubs.empty()) {
        return {};
    }
    YT_TLOG_DEBUG("Adding jobs to job manager")
        .With("JobCount", jobStubs.size());
    std::vector<IChunkPoolOutput::TCookie> outputCookies;
    outputCookies.reserve(jobStubs.size());
    for (auto& jobStub : jobStubs) {
        auto outputCookie = AddJob(std::move(jobStub));
        outputCookies.push_back(outputCookie);
    }
    return outputCookies;
}

//! Add a job that is built from the given stub.
IChunkPoolOutput::TCookie TJobManager::AddJob(std::unique_ptr<TJobStub> jobStub)
{
    YT_VERIFY(jobStub);
    IChunkPoolOutput::TCookie outputCookie = Jobs_.size();
    YT_VERIFY(ValidJobCount_ == std::ssize(Jobs_));
    ++ValidJobCount_;

    JobOrder_->Push(outputCookie);

    if (jobStub->GetIsBarrier()) {
        YT_TLOG_DEBUG("Adding barrier to job manager")
            .With("Index", outputCookie);
        Jobs_.emplace_back(this, std::move(jobStub), outputCookie);
        Jobs_.back().SetState(EJobState::Completed);
        // TODO(max42): do not assign cookie to barriers.
        return outputCookie;
    }

    YT_TLOG_DEBUG("Job added to job manager")
        .With("OutputCookie", outputCookie)
        .With("PrimaryDataWeight", jobStub->GetPrimaryDataWeight())
        .With("PrimaryCompressedDataSize", jobStub->GetPrimaryCompressedDataSize())
        .With("PrimaryRowCount", jobStub->GetPrimaryRowCount())
        .With("PrimarySliceCount", jobStub->GetPrimarySliceCount())
        .With("ForeignDataWeight", jobStub->GetForeignDataWeight())
        .With("ForeignCompressedDataSize", jobStub->GetForeignCompressedDataSize())
        .With("ForeignRowCount", jobStub->GetForeignRowCount())
        .With("ForeignSliceCount", jobStub->GetForeignSliceCount())
        .With("LowerPrimaryKey", jobStub->GetPrimaryLowerBound())
        .With("UpperPrimaryKey", jobStub->GetPrimaryUpperBound());

    int initialSuspendedStripeCount = 0;

    //! We know which input cookie formed this job, so for each of them we
    //! have to remember newly created job in order to be able to suspend/resume it
    //! when some input cookie changes its state.
    for (auto inputCookie : jobStub->InputCookies_) {
        if (std::ssize(InputCookieToAffectedOutputCookies_) <= inputCookie) {
            InputCookieToAffectedOutputCookies_.resize(inputCookie + 1);
        }
        InputCookieToAffectedOutputCookies_[inputCookie].emplace_back(outputCookie);
        if (SuspendedInputCookies_.contains(inputCookie)) {
            ++initialSuspendedStripeCount;
        }
    }

    Jobs_.emplace_back(this /*owner*/, std::move(jobStub), outputCookie);
    Jobs_.back().SetState(EJobState::Pending);
    Jobs_.back().ChangeSuspendedStripeCountBy(initialSuspendedStripeCount);

    return outputCookie;
}

void TJobManager::Completed(IChunkPoolOutput::TCookie cookie, EInterruptionReason reason)
{
    auto& job = Jobs_[cookie];
    YT_VERIFY(job.GetState() == EJobState::Running);
    job.SetInterruptionReason(reason);
    job.SetState(EJobState::Completed);
}

IChunkPoolOutput::TCookie TJobManager::ExtractCookie()
{
    if (CookiePool_->empty()) {
        return IChunkPoolInput::NullCookie;
    }

    auto cookie = *CookiePool_->begin();

    DoExtractCookie(cookie);

    return cookie;
}

void TJobManager::ExtractCookie(IChunkPoolOutput::TCookie cookie)
{
    YT_VERIFY(CookiePool_->contains(cookie));
    DoExtractCookie(cookie);
}

void TJobManager::DoExtractCookie(IChunkPoolOutput::TCookie cookie)
{
    auto& job = Jobs_[cookie];
    YT_VERIFY(!job.GetIsBarrier());
    YT_VERIFY(job.GetState() == EJobState::Pending);

    job.SetState(EJobState::Running);
}

void TJobManager::Failed(IChunkPoolOutput::TCookie cookie)
{
    auto& job = Jobs_[cookie];
    YT_VERIFY(job.GetState() == EJobState::Running);
    job.CallProgressCounterGuards(&TProgressCounterGuard::OnFailed);
    job.SetState(EJobState::Pending);
}

void TJobManager::Aborted(IChunkPoolOutput::TCookie cookie, EAbortReason reason)
{
    auto& job = Jobs_[cookie];
    YT_VERIFY(job.GetState() == EJobState::Running);
    job.CallProgressCounterGuards(&TProgressCounterGuard::OnAborted, reason);
    job.SetState(EJobState::Pending);
}

void TJobManager::Lost(IChunkPoolOutput::TCookie cookie, bool force)
{
    auto& job = Jobs_[cookie];

    if (!force && job.GetState() != EJobState::Completed) {
        return;
    }

    YT_VERIFY(job.GetState() == EJobState::Completed);
    job.CallProgressCounterGuards(&TProgressCounterGuard::OnLost);
    job.SetState(EJobState::Pending);
}

void TJobManager::Suspend(IChunkPoolInput::TCookie inputCookie)
{
    YT_VERIFY(SuspendedInputCookies_.insert(inputCookie).second);

    if (std::ssize(InputCookieToAffectedOutputCookies_) <= inputCookie) {
        // This may happen if jobs that use this input were not added yet
        // (note that suspend may happen in Finish() before DoFinish()).
        return;
    }

    for (auto outputCookie : InputCookieToAffectedOutputCookies_[inputCookie]) {
        auto& job = Jobs_[outputCookie];
        job.ChangeSuspendedStripeCountBy(+1);
    }
}

void TJobManager::Resume(IChunkPoolInput::TCookie inputCookie)
{
    YT_VERIFY(SuspendedInputCookies_.erase(inputCookie) == 1);

    if (std::ssize(InputCookieToAffectedOutputCookies_) <= inputCookie) {
        // This may happen if jobs that use this input were not added yet
        // (note that suspend may happen in Finish() before DoFinish()).
        return;
    }

    for (auto outputCookie : InputCookieToAffectedOutputCookies_[inputCookie]) {
        auto& job = Jobs_[outputCookie];
        job.ChangeSuspendedStripeCountBy(-1);
    }
}

std::vector<IChunkPoolOutput::TCookie> TJobManager::SetJobCount(int desiredJobCount)
{
    if (desiredJobCount < ValidJobCount_) {
        return DecreaseJobCount(ValidJobCount_ - desiredJobCount);
    }
    if (desiredJobCount > ValidJobCount_) {
        IncreaseJobCount(desiredJobCount - ValidJobCount_);
        return {};
    }
    return {};
}

void TJobManager::IncreaseJobCount(int delta)
{
    YT_VERIFY(delta > 0);
    int changedJobCount = 0;
    for (int index = 0; index < std::ssize(Jobs_) && changedJobCount < delta; ++index) {
        if (Jobs_[index].IsInvalidated()) {
            Jobs_[index].Revalidate();
            ++changedJobCount;
            ++ValidJobCount_;
        }
    }
    while (changedJobCount < delta) {
        AddJob(std::make_unique<TJobStub>());
        ++changedJobCount;
    }
}

std::vector<IChunkPoolOutput::TCookie> TJobManager::DecreaseJobCount(int delta)
{
    YT_VERIFY(delta > 0);
    std::vector<IChunkPoolOutput::TCookie> cookies;
    int changedJobCount = 0;
    cookies.reserve(delta);

    // NB: Invalidate jobs from the back to:
    // 1. Try to keep cookies in [0, job_count) range.
    // 2. Try to abort youngest jobs if possible.
    for (int index = std::ssize(Jobs_) - 1; index >= 0 && changedJobCount < delta; --index) {
        auto& job = Jobs_[index];
        if (!job.IsInvalidated() && job.GetState() != EJobState::Completed) {
            if (job.GetState() == EJobState::Running) {
                cookies.push_back(index);
            }
            job.Invalidate();
            --ValidJobCount_;
            ++changedJobCount;
        }
    }

    // NB: It is okay if cookies.size() < delta. We will abort everything we can and
    // operation will be completed automatically.

    return cookies;
}

void TJobManager::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, DataWeightCounter_);
    PHOENIX_REGISTER_FIELD(2, RowCounter_);
    PHOENIX_REGISTER_FIELD(3, JobCounter_);
    PHOENIX_REGISTER_FIELD(4, DataSliceCounter_);
    PHOENIX_REGISTER_FIELD(5, InputCookieToAffectedOutputCookies_);
    PHOENIX_REGISTER_FIELD(6, FirstValidJobIndex_);
    PHOENIX_REGISTER_FIELD(7, SuspendedInputCookies_);
    PHOENIX_REGISTER_FIELD(8, Jobs_);
    PHOENIX_REGISTER_FIELD(9, Logger);
    PHOENIX_REGISTER_FIELD(10, ValidJobCount_,
        .SinceVersion(ESnapshotVersion::DynamicVanillaJobCount)
        .WhenMissing([] (TThis* this_, auto& /*context*/) {
            this_->ValidJobCount_ = std::ssize(this_->Jobs_);
        }));

    PHOENIX_REGISTER_FIELD(11, JobOrder_,
        .SinceVersion(ESnapshotVersion::OrderedAndSortedJobSizeAdjuster)
        .WhenMissing([] (TThis* this_, auto& /*context*/) {
            this_->JobOrder_ = std::make_unique<TJobOrder>();
            this_->JobOrder_->InitializeCompat(this_->Jobs_.size());
        }));
}

TChunkStripeStatisticsVector TJobManager::GetApproximateStripeStatistics() const
{
    if (CookiePool_->size() == 0) {
        return TChunkStripeStatisticsVector();
    }
    auto cookie = *(CookiePool_->begin());
    const auto& job = Jobs_[cookie];
    return job.StripeList()->GetPerStripeStatistics();
}

const TChunkStripeListPtr& TJobManager::GetStripeList(IChunkPoolOutput::TCookie cookie) const
{
    YT_VERIFY(cookie < std::ssize(Jobs_));
    const auto& job = Jobs_[cookie];
    return job.StripeList();
}

bool TJobManager::IsRemainingInput(IChunkPoolInput::TCookie inputCookie) const
{
    YT_VERIFY(inputCookie >= 0);
    if (inputCookie >= std::ssize(InputCookieToAffectedOutputCookies_)) {
        return false;
    }

    return std::ranges::any_of(
        InputCookieToAffectedOutputCookies_[inputCookie],
        [this] (TOutputCookie outputCookie) {
            const auto& job = Jobs_[outputCookie];
            return job.StripeList() && job.GetState() != EJobState::Completed;
        });
}

void TJobManager::DiscardPendingJobs()
{
    YT_VERIFY(JobCounter_->GetRunning() == 0);

    std::optional<TOutputCookie> lastRetainedCookie;
    for (auto nextCookie = JobOrder_->GetFirstCookie(); nextCookie;) {
        auto cookie = *nextCookie;
        nextCookie = JobOrder_->Next(cookie);
        auto& job = Jobs_[cookie];
        if (!job.StripeList() || job.GetState() != EJobState::Pending) {
            lastRetainedCookie = cookie;
            continue;
        }
        JobOrder_->Seek(cookie);
        YT_VERIFY(JobOrder_->Remove() == cookie);
        job.Remove();
    }

    if (lastRetainedCookie) {
        // Removing the tail can leave the cursor unset while earlier jobs remain.
        JobOrder_->Seek(*lastRetainedCookie);
    }
}

void TJobManager::InvalidateAllJobs()
{
    while (FirstValidJobIndex_ < std::ssize(Jobs_)) {
        auto& job = Jobs_[FirstValidJobIndex_];
        if (!job.IsInvalidated()) {
            job.Invalidate();
        }
        FirstValidJobIndex_++;
    }
    JobOrder_->Reset();
}

void TJobManager::Enlarge(
    i64 dataWeightPerJob,
    i64 primaryDataWeightPerJob,
    const IJobSizeConstraintsPtr& jobSizeConstraints)
{
    YT_TLOG_DEBUG("Enlarging jobs")
        .With("DataWeightPerJob", dataWeightPerJob)
        .With("PrimaryDataWeightPerJob", primaryDataWeightPerJob);

    auto shouldJoinJob = [&] (const TJobStub* currentJobStub, const TJob& job, bool force) -> bool {
        i64 primaryDataWeight = currentJobStub->GetPrimaryDataWeight();
        i64 foreignDataWeight = currentJobStub->GetForeignDataWeight();
        i64 compressedDataSize = currentJobStub->GetCompressedDataSize();
        i64 sliceCount = currentJobStub->GetSliceCount();
        for (const auto& stripe : job.StripeList()->Stripes()) {
            if (!force && stripe->IsForeign()) {
                YT_TLOG_DEBUG("Stopping enlargement due to the foreign data stripe");
                return false;
            }
            for (const auto& dataSlice : stripe->DataSlices()) {
                (stripe->IsForeign() ? foreignDataWeight : primaryDataWeight) += dataSlice->GetDataWeight();
                compressedDataSize += dataSlice->GetCompressedDataSize();
                ++sliceCount;
            }
        }

        bool primaryDataWeightFits = primaryDataWeight <= primaryDataWeightPerJob;
        bool totalDataWeightFits = foreignDataWeight + primaryDataWeight <= dataWeightPerJob &&
            foreignDataWeight + primaryDataWeight <= jobSizeConstraints->GetMaxDataWeightPerJob();
        bool compressedDataSizeFits = compressedDataSize <= jobSizeConstraints->GetMaxCompressedDataSizePerJob();
        bool sliceCountFits = sliceCount <= jobSizeConstraints->GetMaxDataSlicesPerJob();
        bool fits = primaryDataWeightFits && totalDataWeightFits && compressedDataSizeFits && sliceCountFits;

        if (fits || force) {
            return true;
        }
        YT_TLOG_DEBUG("Stopping enlargement due to size constraints")
            .WithFormat(
                "NewSize",
                "{DataWeight: %v, PrimaryDataWeight: %v, CompressedDataSize: %v, SliceCount: %v}",
                foreignDataWeight + primaryDataWeight,
                primaryDataWeight,
                compressedDataSize,
                sliceCount)
            .WithFormat(
                "NewConstraints",
                "{DataWeightPerJob: %v, PrimaryDataWeightPerJob: %v, MaxDataWeightPerJob: %v, "
                "MaxCompressedDataSizePerJob: %v, MaxDataSlicesPerJob: %v}",
                dataWeightPerJob,
                primaryDataWeightPerJob,
                jobSizeConstraints->GetMaxDataWeightPerJob(),
                jobSizeConstraints->GetMaxCompressedDataSizePerJob(),
                jobSizeConstraints->GetMaxDataSlicesPerJob());
        return false;
    };

    auto isJobJoinable = [&] (int index) {
        const auto& job = Jobs_[index];
        // NB(coteeq): We do not want to join running or completed jobs.
        return job.GetIsBarrier() || job.GetState() != EJobState::Pending;
    };

    for (
        auto startIndex = JobOrder_->GetFirstCookie(), finishIndex = JobOrder_->GetFirstCookie();
        startIndex.has_value();
        startIndex = finishIndex)
    {
        if (isJobJoinable(*startIndex)) {
            // There is no job to flush, so just skip non-joinable job.
            finishIndex = JobOrder_->Next(*startIndex);
            continue;
        }

        std::unique_ptr<TJobStub> currentJobStub = std::make_unique<TJobStub>();
        std::vector<IChunkPoolOutput::TCookie> joinedJobCookies;

        while (true) {
            if (!finishIndex) {
                YT_TLOG_DEBUG("Stopping enlargement due to end of job list")
                    .With("StartIndex", startIndex)
                    .With("FinishIndex", finishIndex);
                break;
            }

            YT_VERIFY(!Jobs_[*finishIndex].IsInvalidated());

            if (isJobJoinable(*finishIndex)) {
                YT_TLOG_DEBUG("Stopping enlargement due to non-joinable job")
                    .With("StartIndex", startIndex)
                    .With("FinishIndex", finishIndex);
                break;
            }

            const auto& job = Jobs_[*finishIndex];
            if (shouldJoinJob(currentJobStub.get(), job, finishIndex == startIndex /*force*/)) {
                for (const auto& stripe : job.StripeList()->Stripes()) {
                    for (const auto& dataSlice : stripe->DataSlices()) {
                        // TODO(coteeq): Do not duplicate rows in foreign slices here.
                        // For primary slices everything is simple - we just throw more slices to
                        // the currentJobStub and it works because everything is ordered.
                        // For foreign slices that does not work in the following case:
                        // 1. enable_key_guarantee=%false
                        // 2. We have two separate jobs, both containing primary rows with key="asdf"
                        // 3. We have a foreign table containing row with key="asdf"
                        // Then both jobs have to contain foreign row with key="asdf" and it's
                        // exactly where "join all slices" logic fails, because we are going to duplicate
                        // foreign row with key="asdf".
                        // It is probably possible to carefully examine foreign slices and deduplicate
                        // rows, but does not seem to be easy :/
                        //
                        // See also YT-25074.
                        currentJobStub->AddDataSlice(dataSlice, IChunkPoolInput::NullCookie, !stripe->IsForeign());
                    }
                }
                currentJobStub->InputCookies_.insert(currentJobStub->InputCookies_.end(), job.InputCookies().begin(), job.InputCookies().end());
                joinedJobCookies.emplace_back(*finishIndex);

            } else {
                // This case is logged in shouldJoinJob.
                break;
            }

            finishIndex = JobOrder_->Next(*finishIndex);
        }

        if (joinedJobCookies.size() > 1) {
            std::vector<IChunkPoolOutput::TCookie> outputCookies;
            YT_TLOG_DEBUG("Joining together jobs")
                .With("JoinedJobCookies", MakeCompactIntervalView(joinedJobCookies))
                .With("DataWeight", currentJobStub->GetDataWeight())
                .With("PrimaryDataWeight", currentJobStub->GetPrimaryDataWeight());

            currentJobStub->Finalize();
            JobOrder_->Seek(joinedJobCookies.back());
            AddJob(std::move(currentJobStub));

            JobOrder_->Seek(*startIndex);
            for (int index : joinedJobCookies) {
                auto& job = Jobs_[index];
                job.Remove();
                YT_VERIFY(JobOrder_->Remove() == index);
            }
        } else {
            YT_TLOG_DEBUG("Leaving job as is")
                .With("Cookie", startIndex);
        }
    }
}

void TJobManager::SeekOrder(TOutputCookie cookie)
{
    JobOrder_->Seek(cookie);
}

std::vector<int> TJobManager::GetCookieToPosition() const
{
    int position = 0;
    std::vector<int> cookieToPosition;
    cookieToPosition.resize(Jobs_.size(), -1);
    for (auto cookie = JobOrder_->GetFirstCookie(); cookie; cookie = JobOrder_->Next(*cookie)) {
        YT_VERIFY(cookieToPosition[*cookie] == -1);
        cookieToPosition[*cookie] = position++;
    }

    return cookieToPosition;
}

std::pair<TKeyBound, TKeyBound> TJobManager::GetBounds(IChunkPoolOutput::TCookie cookie) const
{
    YT_VERIFY(cookie >= 0);
    YT_VERIFY(cookie < std::ssize(Jobs_));
    const auto& job = Jobs_[cookie];
    return {job.GetLowerBound(), job.GetUpperBound()};
}

PHOENIX_DEFINE_TYPE(TJobManager);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkPools
