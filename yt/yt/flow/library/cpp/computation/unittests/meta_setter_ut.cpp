#include <yt/yt/flow/library/cpp/computation/computation_base.h>
#include <yt/yt/flow/library/cpp/computation/event_timestamp_assigner.h>
#include <yt/yt/flow/library/cpp/computation/meta_setter.h>
#include <yt/yt/flow/library/cpp/computation/passthrough_computation.h>

#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/process_function/host/swift_stable_batch_source_computation.h>

#include <yt/yt/core/test_framework/framework.h>

namespace NYT::NFlow {
namespace {

////////////////////////////////////////////////////////////////////////////////

class TSwiftMergeMetaSetterTest
    : public ::testing::Test
{
protected:
    const TStreamId InputStreamId = TStreamId("in");
    const TStreamId OutputStreamId = TStreamId("out");
    const TUniqueSeqNo SeqNo = TUniqueSeqNo(42);

    TComputationSpecPtr MakeSpec()
    {
        auto spec = New<TComputationSpec>();
        spec->InputStreamIds = {InputStreamId};
        spec->OutputStreamIds = {OutputStreamId};
        spec->StreamsDependency = {
            {OutputStreamId, {InputStreamId}},
        };
        return spec;
    }

    TInputMessageConstPtr MakeParent(
        const std::string& messageId,
        ui64 systemTimestamp,
        ui64 eventTimestamp,
        ui64 alignmentTimestamp)
    {
        auto schema = New<NTableClient::TTableSchema>();
        TMessageBuilder builder(InputStreamId, schema);
        builder.SetMessageId(TMessageId(messageId));
        builder.SetSystemTimestamp(TSystemTimestamp(systemTimestamp));
        builder.SetEventTimestamp(TSystemTimestamp(eventTimestamp));
        builder.SetAlignmentTimestamp(TSystemTimestamp(alignmentTimestamp));
        return New<TInputMessage>(builder.Finish(), MakeKey(messageId));
    }

    TMessage MakeTrivialOutputMessage()
    {
        TMessage msg;
        msg.StreamId = OutputStreamId;
        return msg;
    }

    TMessage MakeOutputMessage(ui64 value)
    {
        auto schema = New<NTableClient::TTableSchema>(std::vector<NTableClient::TColumnSchema>{
            NTableClient::TColumnSchema("value", NTableClient::EValueType::Uint64),
        });
        TMessageBuilder builder(OutputStreamId, schema);
        builder.Payload().Set(value, 0);
        return builder.Finish();
    }

    IMetaSetterPtr MakeSetter(TComputationSpecPtr spec = nullptr)
    {
        return CreateSwiftMergeMetaSetter(
            spec ? std::move(spec) : MakeSpec(),
            SeqNo,
            CreateEventTimestampAssigner(/*spec=*/nullptr));
    }

    IMetaSetterPtr MakeDeterministicSetter()
    {
        return CreateDeterministicMetaSetter(
            MakeSpec(),
            CreateEventTimestampAssigner(/*spec=*/nullptr));
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST_F(TSwiftMergeMetaSetterTest, FailedMessageCaptureRequiresEnabledHandler)
{
    auto parent = MakeParent("p1", /*systemTimestamp*/ 100, /*eventTimestamp*/ 90, /*alignmentTimestamp*/ 95);
    auto unsupported = New<TRootOutputCollector>(MakeSpec(), MakeDeterministicSetter());
    EXPECT_THROW(unsupported->SetParents({parent}, {}, {})->AddFailedMessage(parent, TError("bad")), TErrorException);
    auto disabled = New<TRootOutputCollector>(
        MakeSpec(),
        MakeDeterministicSetter(),
        /*supportsDistribute*/ false,
        TRootOutputCollector::EFailureHandlerMode::Disabled);
    EXPECT_THROW(disabled->SetParents({parent}, {}, {})->AddFailedMessage(parent, TError("bad")), TErrorException);
    auto enabled = New<TRootOutputCollector>(
        MakeSpec(),
        MakeDeterministicSetter(),
        /*supportsDistribute*/ false,
        TRootOutputCollector::EFailureHandlerMode::Enabled);
    auto output = enabled->SetParents({parent}, {}, {});
    EXPECT_THROW(output->AddFailedMessage(nullptr, TError("bad")), TErrorException);
    output->AddFailedMessage(parent, TError("invalid value"));
    auto result = enabled->CollectResult();
    ASSERT_EQ(result.FailedMessages.size(), 1u);
    EXPECT_EQ(result.FailedMessages[0].Message, parent);
    EXPECT_EQ(result.FailedMessages[0].Reason.GetMessage(), "invalid value");
    EXPECT_TRUE(result.OutputMessages.empty());
    EXPECT_TRUE(enabled->CollectResult().FailedMessages.empty());
}

TEST_F(TSwiftMergeMetaSetterTest, BatchFailedMessageCaptureDoesNotDependOnCollectorParents)
{
    constexpr int InputCount = 1'000;
    std::vector<TInputMessageConstPtr> parents;
    parents.reserve(InputCount);
    for (int index = 0; index < InputCount; ++index) {
        parents.push_back(MakeParent(
            std::to_string(index),
            /*systemTimestamp*/ 100,
            /*eventTimestamp*/ 90,
            /*alignmentTimestamp*/ 95));
    }

    auto root = New<TRootOutputCollector>(
        MakeSpec(),
        MakeDeterministicSetter(),
        /*supportsDistribute*/ false,
        TRootOutputCollector::EFailureHandlerMode::Enabled);
    auto output = root->SetParents({}, {}, {});
    for (const auto& parent : parents) {
        output->AddFailedMessage(parent, TError("Invalid value"));
    }

    auto result = root->CollectResult();
    ASSERT_EQ(std::ssize(result.FailedMessages), InputCount);
    for (int index = 0; index < InputCount; ++index) {
        EXPECT_EQ(result.FailedMessages[index].Message, parents[index]);
    }
}

TEST_F(TSwiftMergeMetaSetterTest, SingleParentInheritsIdAndTimestamps)
{
    auto setter = MakeSetter();
    auto parent = MakeParent("p1", /*systemTimestamp=*/100, /*eventTimestamp=*/90, /*alignmentTimestamp=*/95);
    auto parents = New<TMessageParents>(
        std::vector<TInputMessageConstPtr>{parent},
        std::vector<TInputTimerConstPtr>{},
        std::vector<TInputVisitConstPtr>{});

    auto out = MakeTrivialOutputMessage();
    auto expectedSuffix = TOutputMessageIdSuffix::FromSequenceNumber().Resolve(out, 0);
    setter->Fill(out, parents);

    EXPECT_EQ(out.MessageId, GenerateInheritedMessageId(parent->MessageId, OutputStreamId, expectedSuffix));
    EXPECT_EQ(out.SystemTimestamp, parent->SystemTimestamp);
    EXPECT_EQ(out.AlignmentTimestamp, parent->AlignmentTimestamp);
    EXPECT_EQ(out.EventTimestamp, parent->EventTimestamp);
}

TEST_F(TSwiftMergeMetaSetterTest, SingleParentDistinctOutputIndices)
{
    auto setter = MakeSetter();
    auto parent = MakeParent("p1", 100, 90, 95);
    auto parents = New<TMessageParents>(
        std::vector<TInputMessageConstPtr>{parent},
        std::vector<TInputTimerConstPtr>{},
        std::vector<TInputVisitConstPtr>{});

    auto out1 = MakeTrivialOutputMessage();
    setter->Fill(out1, parents);
    auto out2 = MakeTrivialOutputMessage();
    setter->Fill(out2, parents);

    EXPECT_NE(out1.MessageId, out2.MessageId);
}

TEST_F(TSwiftMergeMetaSetterTest, SingleParentUsesUserDefinedSuffix)
{
    auto setter = MakeDeterministicSetter();
    auto parent = MakeParent("p1", 100, 90, 95);
    auto parents = New<TMessageParents>(
        std::vector<TInputMessageConstPtr>{parent},
        std::vector<TInputTimerConstPtr>{},
        std::vector<TInputVisitConstPtr>{});

    auto out = MakeTrivialOutputMessage();
    auto suffix = TOutputMessageIdSuffix::FromUserDefined("semantic-key");
    auto expectedSuffix = suffix.Resolve(out, 0);
    setter->Fill(out, parents, suffix);

    EXPECT_EQ(out.MessageId, GenerateInheritedMessageId(parent->MessageId, OutputStreamId, expectedSuffix));
}

TEST_F(TSwiftMergeMetaSetterTest, UserDefinedSuffixAdvancesSequenceNumber)
{
    auto parent = MakeParent("p1", 100, 90, 95);
    auto parents = New<TMessageParents>(
        std::vector<TInputMessageConstPtr>{parent},
        std::vector<TInputTimerConstPtr>{},
        std::vector<TInputVisitConstPtr>{});

    auto setterWithCustom = MakeDeterministicSetter();
    auto custom = MakeTrivialOutputMessage();
    setterWithCustom->Fill(custom, parents, TOutputMessageIdSuffix::FromUserDefined("semantic-key"));
    auto afterCustom = MakeTrivialOutputMessage();
    setterWithCustom->Fill(afterCustom, parents);

    auto sequentialSetter = MakeDeterministicSetter();
    auto firstSequential = MakeTrivialOutputMessage();
    sequentialSetter->Fill(firstSequential, parents);
    auto secondSequential = MakeTrivialOutputMessage();
    sequentialSetter->Fill(secondSequential, parents);

    EXPECT_EQ(afterCustom.MessageId, secondSequential.MessageId);
}

TEST_F(TSwiftMergeMetaSetterTest, PayloadHashIsIndependentOfOutputIndex)
{
    auto parent = MakeParent("p1", 100, 90, 95);

    auto collect = [&] (bool addLeadingMessage, ui64 value) {
        auto root = New<TRootOutputCollector>(MakeSpec(), MakeDeterministicSetter());
        auto output = root->SetParents({parent}, {}, {});
        if (addLeadingMessage) {
            output->AddMessage(MakeOutputMessage(0));
        }
        output->AddMessage(
            MakeOutputMessage(value),
            TAddMessageOptions{.MessageIdSuffix = TOutputMessageIdSuffix::FromPayloadHash()});
        return root->CollectResult().OutputMessages.back().MessageId;
    };

    auto first = collect(false, 42);
    auto afterLeadingMessage = collect(true, 42);
    auto differentPayload = collect(false, 43);

    EXPECT_EQ(first, afterLeadingMessage);
    EXPECT_NE(first, differentPayload);
    EXPECT_EQ(first.Underlying().size(), std::string_view("p1-out:").size() + 32);
}

TEST_F(TSwiftMergeMetaSetterTest, MultiParentUsesDeterministicIdAndMergedTimestamps)
{
    auto setter = MakeSetter();
    auto p1 = MakeParent("p1", /*systemTimestamp=*/100, /*eventTimestamp=*/80, /*alignmentTimestamp=*/95);
    auto p2 = MakeParent("p2", /*systemTimestamp=*/150, /*eventTimestamp=*/90, /*alignmentTimestamp=*/110);
    auto p3 = MakeParent("p3", /*systemTimestamp=*/120, /*eventTimestamp=*/70, /*alignmentTimestamp=*/100);
    auto parents = New<TMessageParents>(
        std::vector<TInputMessageConstPtr>{p1, p2, p3},
        std::vector<TInputTimerConstPtr>{},
        std::vector<TInputVisitConstPtr>{});

    auto out = MakeTrivialOutputMessage();
    setter->Fill(out, parents);

    // SystemTimestamp = max over parents; AlignmentTimestamp / EventTimestamp = min over parents.
    EXPECT_EQ(out.SystemTimestamp, TSystemTimestamp(150));
    EXPECT_EQ(out.AlignmentTimestamp, TSystemTimestamp(95));
    EXPECT_EQ(out.EventTimestamp, TSystemTimestamp(70));

    // Merged ID format: "<min parent id>-<32-hex parent digest>-<stream>:<offset>"; derived from
    // parents, NOT the seqno. The min-parent prefix keeps merged ids in the seqno-prefixed family.
    const auto idView = out.MessageId.Underlying();
    EXPECT_TRUE(idView.starts_with("p1-")) << "MessageId=" << idView;
    EXPECT_NE(idView.find("-out:"), std::string_view::npos) << "MessageId=" << idView;
    EXPECT_FALSE(idView.starts_with("000000000000002a-")) << "merged id must not derive from UniqueSeqNo";
}

TEST_F(TSwiftMergeMetaSetterTest, MultiParentMessageIdIsDeterministicAcrossSeqNo)
{
    // Regression: the merged MessageId must NOT depend on the per-epoch (non-deterministic) UniqueSeqNo.
    // A replay after a job restart uses a fresh seq no but must produce the SAME id — otherwise the
    // distributor loses the re-routed OnDistributed callback and the merge deadlocks (parents never
    // persist; the stall amplifies up the graph via fan-in).
    auto p1 = MakeParent("p1", 100, 80, 95);
    auto p2 = MakeParent("p2", 150, 90, 110);
    auto parents = New<TMessageParents>(
        std::vector<TInputMessageConstPtr>{p1, p2},
        std::vector<TInputTimerConstPtr>{},
        std::vector<TInputVisitConstPtr>{});

    auto setterA = CreateSwiftMergeMetaSetter(MakeSpec(), TUniqueSeqNo(42), CreateEventTimestampAssigner(/*spec=*/nullptr));
    auto setterB = CreateSwiftMergeMetaSetter(MakeSpec(), TUniqueSeqNo(999999), CreateEventTimestampAssigner(/*spec=*/nullptr));

    auto outA = MakeTrivialOutputMessage();
    setterA->Fill(outA, parents);
    auto outB = MakeTrivialOutputMessage();
    setterB->Fill(outB, parents);

    EXPECT_EQ(outA.MessageId, outB.MessageId) << "merged id must be independent of UniqueSeqNo";
}

TEST_F(TSwiftMergeMetaSetterTest, MultiParentDistinctParentSetsGiveDistinctIds)
{
    auto setter = MakeSetter();
    auto p1 = MakeParent("p1", 100, 80, 95);
    auto p2 = MakeParent("p2", 150, 90, 110);
    auto p3 = MakeParent("p3", 120, 70, 100);
    auto parentsAB = New<TMessageParents>(
        std::vector<TInputMessageConstPtr>{p1, p2},
        std::vector<TInputTimerConstPtr>{},
        std::vector<TInputVisitConstPtr>{});
    auto parentsAC = New<TMessageParents>(
        std::vector<TInputMessageConstPtr>{p1, p3},
        std::vector<TInputTimerConstPtr>{},
        std::vector<TInputVisitConstPtr>{});

    auto outAB = MakeTrivialOutputMessage();
    setter->Fill(outAB, parentsAB);
    auto outAC = MakeTrivialOutputMessage();
    setter->Fill(outAC, parentsAC);

    EXPECT_NE(outAB.MessageId, outAC.MessageId) << "different parent sets must yield different ids";
}

TEST_F(TSwiftMergeMetaSetterTest, MultiParentDistinctOutputIndices)
{
    auto setter = MakeSetter();
    auto p1 = MakeParent("p1", 100, 80, 95);
    auto p2 = MakeParent("p2", 150, 90, 110);
    auto parents = New<TMessageParents>(
        std::vector<TInputMessageConstPtr>{p1, p2},
        std::vector<TInputTimerConstPtr>{},
        std::vector<TInputVisitConstPtr>{});

    auto out1 = MakeTrivialOutputMessage();
    setter->Fill(out1, parents);
    auto out2 = MakeTrivialOutputMessage();
    setter->Fill(out2, parents);

    EXPECT_NE(out1.MessageId, out2.MessageId);
}

TEST_F(TSwiftMergeMetaSetterTest, MultiParentUsesUserDefinedSuffix)
{
    auto setter = MakeSetter();
    auto p1 = MakeParent("p1", 100, 80, 95);
    auto p2 = MakeParent("p2", 150, 90, 110);
    auto parents = New<TMessageParents>(
        std::vector<TInputMessageConstPtr>{p1, p2},
        std::vector<TInputTimerConstPtr>{},
        std::vector<TInputVisitConstPtr>{});

    auto out = MakeTrivialOutputMessage();
    auto suffix = TOutputMessageIdSuffix::FromUserDefined("semantic-key");
    auto expectedSuffix = suffix.Resolve(out, 0);
    setter->Fill(out, parents, suffix);

    EXPECT_TRUE(out.MessageId.Underlying().ends_with(std::string("-out:") + expectedSuffix));
}

TEST_F(TSwiftMergeMetaSetterTest, MaterializedComputationRejectsCustomSuffix)
{
    auto setter = CreateUniqueMetaSetter(
        MakeSpec(),
        SeqNo,
        TSystemTimestamp(200),
        CreateEventTimestampAssigner(/*spec=*/nullptr));
    auto parent = MakeParent("p1", 100, 90, 95);
    auto parents = New<TMessageParents>(
        std::vector<TInputMessageConstPtr>{parent},
        std::vector<TInputTimerConstPtr>{},
        std::vector<TInputVisitConstPtr>{});

    auto out = MakeTrivialOutputMessage();
    EXPECT_THROW_WITH_SUBSTRING(
        setter->Fill(out, parents, TOutputMessageIdSuffix::FromUserDefined("semantic-key")),
        "only by Swift computations");
}

TEST_F(TSwiftMergeMetaSetterTest, UserDefinedSuffixMustNotBeEmpty)
{
    EXPECT_THROW_WITH_SUBSTRING(
        TOutputMessageIdSuffix::FromUserDefined(""),
        "must not be empty");
}

TEST_F(TSwiftMergeMetaSetterTest, UserDefinedSuffixCannotCollideWithSequenceNumber)
{
    auto parent = MakeParent("p1", 100, 90, 95);

    auto collect = [&] (TAddMessageOptions options) {
        auto root = New<TRootOutputCollector>(MakeSpec(), MakeDeterministicSetter());
        auto output = root->SetParents({parent}, {}, {});
        output->AddMessage(MakeTrivialOutputMessage(), std::move(options));
        return root->CollectResult().OutputMessages.front().MessageId;
    };

    auto sequenceId = collect({});
    auto sequenceSuffix = sequenceId.Underlying().substr(sequenceId.Underlying().find(':') + 1);
    auto userDefinedId = collect({
        .MessageIdSuffix = TOutputMessageIdSuffix::FromUserDefined(std::string(sequenceSuffix)),
    });

    EXPECT_NE(sequenceId, userDefinedId);
}

TEST_F(TSwiftMergeMetaSetterTest, MixedSingleAndMultiParentsShareTheSetter)
{
    auto setter = MakeSetter();
    auto p1 = MakeParent("p1", 100, 80, 95);
    auto p2 = MakeParent("p2", 150, 90, 110);

    auto singleParents = New<TMessageParents>(
        std::vector<TInputMessageConstPtr>{p1},
        std::vector<TInputTimerConstPtr>{},
        std::vector<TInputVisitConstPtr>{});
    auto mergedParents = New<TMessageParents>(
        std::vector<TInputMessageConstPtr>{p1, p2},
        std::vector<TInputTimerConstPtr>{},
        std::vector<TInputVisitConstPtr>{});

    auto outSingle = MakeTrivialOutputMessage();
    setter->Fill(outSingle, singleParents);

    auto outMerged = MakeTrivialOutputMessage();
    setter->Fill(outMerged, mergedParents);

    EXPECT_TRUE(outSingle.MessageId.Underlying().starts_with(std::string(p1->MessageId.Underlying()) + "-out:"));
    // Merged id is the min parent id + the deterministic parent digest (not the seqno), and is distinct
    // from the single one.
    EXPECT_TRUE(outMerged.MessageId.Underlying().starts_with(std::string(p1->MessageId.Underlying()) + "-"));
    EXPECT_NE(outMerged.MessageId.Underlying().find("-out:"), std::string_view::npos);
    EXPECT_FALSE(outMerged.MessageId.Underlying().starts_with("000000000000002a-"));
    EXPECT_NE(outSingle.MessageId, outMerged.MessageId);
    EXPECT_EQ(outSingle.SystemTimestamp, p1->SystemTimestamp);
    EXPECT_EQ(outMerged.SystemTimestamp, p2->SystemTimestamp); // max(100, 150).
}

TEST_F(TSwiftMergeMetaSetterTest, EmptyParentsThrow)
{
    auto setter = MakeSetter();
    auto parents = New<TMessageParents>(
        std::vector<TInputMessageConstPtr>{},
        std::vector<TInputTimerConstPtr>{},
        std::vector<TInputVisitConstPtr>{});

    auto out = MakeTrivialOutputMessage();
    EXPECT_THROW(setter->Fill(out, parents), std::exception);
}

////////////////////////////////////////////////////////////////////////////////

class TSwiftStableBatchMetaSetterTest
    : public TSwiftMergeMetaSetterTest
{
protected:
    IMetaSetterPtr MakeStableBatchSetter()
    {
        return CreateSwiftStableBatchMetaSetter(
            MakeSpec(),
            CreateEventTimestampAssigner(/*spec=*/nullptr));
    }

    TMessageId MakeExpectedId(const TInputMessageConstPtr& maxParent, i64 index)
    {
        auto out = MakeTrivialOutputMessage();
        return GenerateInheritedMessageId(
            maxParent->MessageId,
            OutputStreamId,
            TOutputMessageIdSuffix::FromSequenceNumber().Resolve(out, index));
    }

    static TMessageParentsConstPtr MakeParents(std::vector<TInputMessageConstPtr> messages)
    {
        return New<TMessageParents>(
            std::move(messages),
            std::vector<TInputTimerConstPtr>{},
            std::vector<TInputVisitConstPtr>{});
    }
};

TEST_F(TSwiftStableBatchMetaSetterTest, NonSequenceSuffixesAllowedUntilProducerOptsIn)
{
    auto parent = MakeParent("p1", 100, 90, 95);
    for (bool stableBatch : {false, true}) {
        auto spec = MakeSpec();
        spec->ComputationClassName = stableBatch
            ? TypeName<TSwiftStableBatchSourceComputation>()
            : TypeName<TSwiftPassthroughOrderedSourceComputation>();

        auto addMessage = [&] (const TOutputMessageIdSuffix& suffix) {
            auto root = New<TRootOutputCollector>(spec, stableBatch ? MakeStableBatchSetter() : MakeDeterministicSetter());
            root->SetParents({parent}, {}, {})->AddMessage(MakeOutputMessage(42), TAddMessageOptions{.MessageIdSuffix = suffix});
            return root->CollectResult().OutputMessages.size();
        };

        auto custom = TOutputMessageIdSuffix::FromUserDefined("k");
        auto hash = TOutputMessageIdSuffix::FromPayloadHash();
        EXPECT_EQ(addMessage(custom), 1u);
        EXPECT_EQ(addMessage(hash), 1u);

        spec->DisableFrontierDeduplication = false;
        EXPECT_THROW_WITH_SUBSTRING(addMessage(custom), "disable_frontier_deduplication");
        EXPECT_THROW_WITH_SUBSTRING(addMessage(hash), "disable_frontier_deduplication");
        EXPECT_EQ(addMessage(TOutputMessageIdSuffix::FromSequenceNumber()), 1u);
    }
}

TEST_F(TSwiftStableBatchMetaSetterTest, SingleParentMatchesDeterministicSetter)
{
    auto parent = MakeParent("p1", /*systemTimestamp=*/100, /*eventTimestamp=*/90, /*alignmentTimestamp=*/95);
    auto parents = MakeParents({parent});

    auto setter = MakeStableBatchSetter();
    auto deterministicSetter = MakeDeterministicSetter();
    for (int index = 0; index < 2; ++index) {
        auto out = MakeTrivialOutputMessage();
        setter->Fill(out, parents);
        auto expected = MakeTrivialOutputMessage();
        deterministicSetter->Fill(expected, parents);

        EXPECT_EQ(out.MessageId, expected.MessageId);
        EXPECT_EQ(out.SystemTimestamp, expected.SystemTimestamp);
        EXPECT_EQ(out.EventTimestamp, expected.EventTimestamp);
        EXPECT_EQ(out.AlignmentTimestamp, expected.AlignmentTimestamp);
    }
}

TEST_F(TSwiftStableBatchMetaSetterTest, MultiParentTakesIdAndAlignmentFromMaxParent)
{
    auto p1 = MakeParent("p1", /*systemTimestamp=*/100, /*eventTimestamp=*/80, /*alignmentTimestamp=*/95);
    auto p3 = MakeParent("p3", /*systemTimestamp=*/120, /*eventTimestamp=*/90, /*alignmentTimestamp=*/110);
    auto p2 = MakeParent("p2", /*systemTimestamp=*/150, /*eventTimestamp=*/70, /*alignmentTimestamp=*/100);

    auto setter = MakeStableBatchSetter();
    auto out = MakeTrivialOutputMessage();
    setter->Fill(out, MakeParents({p1, p3, p2}));

    EXPECT_EQ(out.MessageId, MakeExpectedId(p3, 0));
    EXPECT_EQ(out.AlignmentTimestamp, p3->AlignmentTimestamp);
    EXPECT_EQ(out.SystemTimestamp, p3->SystemTimestamp);
    EXPECT_EQ(out.EventTimestamp, TSystemTimestamp(70));
}

TEST_F(TSwiftStableBatchMetaSetterTest, CounterIsPerMaxParent)
{
    auto p1 = MakeParent("p1", 100, 80, 95);
    auto p2 = MakeParent("p2", 100, 80, 95);
    auto p3 = MakeParent("p3", 100, 80, 95);

    auto setter = MakeStableBatchSetter();
    auto single = MakeTrivialOutputMessage();
    setter->Fill(single, MakeParents({p3}));
    auto first = MakeTrivialOutputMessage();
    setter->Fill(first, MakeParents({p1, p3}));
    auto second = MakeTrivialOutputMessage();
    setter->Fill(second, MakeParents({p2, p3}));

    EXPECT_EQ(single.MessageId, MakeExpectedId(p3, 0));
    EXPECT_EQ(first.MessageId, MakeExpectedId(p3, 1));
    EXPECT_EQ(second.MessageId, MakeExpectedId(p3, 2));
}

TEST_F(TSwiftStableBatchMetaSetterTest, IdIsStableWhenParentPrefixIsRemoved)
{
    auto p1 = MakeParent("p1", 100, 80, 95);
    auto p2 = MakeParent("p2", 100, 90, 95);
    auto p3 = MakeParent("p3", 100, 85, 95);

    auto full = MakeTrivialOutputMessage();
    MakeStableBatchSetter()->Fill(full, MakeParents({p1, p2, p3}));
    auto trimmed = MakeTrivialOutputMessage();
    MakeStableBatchSetter()->Fill(trimmed, MakeParents({p2, p3}));

    EXPECT_EQ(full.MessageId, trimmed.MessageId);
}

TEST_F(TSwiftStableBatchMetaSetterTest, MultiParentUsesUserDefinedSuffix)
{
    auto p1 = MakeParent("p1", 100, 80, 95);
    auto p2 = MakeParent("p2", 100, 90, 95);

    auto out = MakeTrivialOutputMessage();
    auto suffix = TOutputMessageIdSuffix::FromUserDefined("semantic-key");
    MakeStableBatchSetter()->Fill(out, MakeParents({p1, p2}), suffix);

    EXPECT_EQ(out.MessageId, GenerateInheritedMessageId(p2->MessageId, OutputStreamId, suffix.Resolve(out, 0)));
}

TEST_F(TSwiftStableBatchMetaSetterTest, PayloadHashRequiresSingleParent)
{
    auto p1 = MakeParent("p1", 100, 80, 95);
    auto p2 = MakeParent("p2", 100, 90, 95);
    auto setter = MakeStableBatchSetter();

    auto single = MakeOutputMessage(42);
    setter->Fill(single, MakeParents({p1}), TOutputMessageIdSuffix::FromPayloadHash());

    auto multi = MakeOutputMessage(42);
    EXPECT_THROW_WITH_SUBSTRING(
        setter->Fill(multi, MakeParents({p1, p2}), TOutputMessageIdSuffix::FromPayloadHash()),
        "several parents");
}

TEST_F(TSwiftStableBatchMetaSetterTest, RejectsEmptyAndTimerParents)
{
    auto setter = MakeStableBatchSetter();

    auto empty = MakeTrivialOutputMessage();
    EXPECT_THROW(setter->Fill(empty, MakeParents({})), std::exception);

    TTimer timerData;
    timerData.MessageId = TMessageId("timer");
    timerData.StreamId = InputStreamId;
    timerData.SystemTimestamp = TSystemTimestamp(100);
    timerData.EventTimestamp = TSystemTimestamp(100);
    timerData.TriggerTimestamp = TSystemTimestamp(100);
    timerData.KeySchema = New<NTableClient::TTableSchema>();
    timerData.Key = MakeKey();
    auto timer = New<TInputTimer>(std::move(timerData));
    auto timerParents = New<TMessageParents>(
        std::vector<TInputMessageConstPtr>{MakeParent("p1", 100, 80, 95)},
        std::vector<TInputTimerConstPtr>{timer},
        std::vector<TInputVisitConstPtr>{});
    auto withTimer = MakeTrivialOutputMessage();
    EXPECT_THROW_WITH_SUBSTRING(setter->Fill(withTimer, timerParents), "timers");
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
