#include "table_settings.h"
#include "config.h"

#include <yt/yt/server/lib/tablet_balancer/config.h>

#include <yt/yt/library/re2/re2.h>

#include <yt/yt/core/ytree/convert.h>

namespace NYT::NTabletNode {

using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

NYTree::IMapNodePtr DefaultMapNodeCtor()
{
    return GetEphemeralNodeFactory()->CreateMap();
}

////////////////////////////////////////////////////////////////////////////////

void TTableIOConfigPatch::Register(TRegistrar registrar)
{
    registrar.Parameter("store_reader_config", &TThis::StoreReaderConfig)
        .DefaultCtor(&DefaultMapNodeCtor)
        .ResetOnLoad();
    registrar.Parameter("hunk_reader_config", &TThis::HunkReaderConfig)
        .DefaultCtor(&DefaultMapNodeCtor)
        .ResetOnLoad();
    registrar.Parameter("store_writer_config", &TThis::StoreWriterConfig)
        .DefaultCtor(&DefaultMapNodeCtor)
        .ResetOnLoad();
    registrar.Parameter("hunk_writer_config", &TThis::HunkWriterConfig)
        .DefaultCtor(&DefaultMapNodeCtor)
        .ResetOnLoad();

    // Unrecognized parameters are undesired at the top level. We keep them and
    // validate their absence during postprocessing.
    registrar.UnrecognizedStrategy(EUnrecognizedStrategy::Keep);

    registrar.Postprocessor([&] (TTableIOConfigPatch* config) {
        ConvertTo<TTabletStoreReaderConfigPtr>(config->StoreReaderConfig);
        ConvertTo<TTabletHunkReaderConfigPtr>(config->HunkReaderConfig);
        ConvertTo<TTabletStoreWriterConfigPtr>(config->StoreWriterConfig);
        ConvertTo<TTabletHunkWriterConfigPtr>(config->HunkWriterConfig);

        auto unrecognized = config->GetLocalUnrecognized();
        if (unrecognized && unrecognized->GetChildCount() > 0) {
            THROW_ERROR_EXCEPTION("Unrecognized fields in table io config patch: %v",
                MakeFormattableView(
                    unrecognized->GetKeys(),
                    TDefaultFormatter{}));
        }
    });
}

bool TTableIOConfigPatch::IsEqual(const TTableIOConfigPatchPtr& other) const
{
    return
        AreNodesEqual(StoreReaderConfig, other->StoreReaderConfig) &&
        AreNodesEqual(HunkReaderConfig, other->HunkReaderConfig) &&
        AreNodesEqual(StoreWriterConfig, other->StoreWriterConfig) &&
        AreNodesEqual(HunkWriterConfig, other->HunkWriterConfig);
}

////////////////////////////////////////////////////////////////////////////////

namespace {

void ValidateNoForbiddenKeysInPatch(const NYTree::IMapNodePtr& keys, TStringBuf patchKind)
{
    for (auto forbiddenKey : TBuiltinTableMountConfig::NonDynamicallyModifiableFields) {
        if (keys->FindChild(forbiddenKey)) {
            THROW_ERROR_EXCEPTION("Field %Qlv cannot be set in the experiment, fix your %v",
                forbiddenKey,
                patchKind);
        }
    }
}

template <class TConfig>
TIntrusivePtr<TConfig> DeserializeIOConfig(
    TStringBuf configType,
    const IMapNodePtr& node,
    std::vector<TError>* errors)
{
    try {
        return ConvertTo<TIntrusivePtr<TConfig>>(node);
    } catch (const std::exception& ex) {
        if (errors) {
            errors->push_back(TError("Error deserializing %v config", configType)
                .With(ex));
        }
        return New<TConfig>();
    }
}

} // namespace

void TTableConfigPatch::Register(TRegistrar registrar)
{
    registrar.Parameter("mount_config_template_patch", &TThis::MountConfigTemplatePatch)
        .DefaultCtor(&DefaultMapNodeCtor)
        .ResetOnLoad();
    registrar.Parameter("mount_config_patch", &TThis::MountConfigPatch)
        .DefaultCtor(&DefaultMapNodeCtor)
        .ResetOnLoad();
    registrar.Parameter("io_config_template_patch", &TThis::IOConfigTemplatePatch)
        .DefaultNew();
    registrar.Parameter("io_config_patch", &TThis::IOConfigPatch)
        .DefaultNew();

    registrar.Postprocessor([&] (TTableConfigPatch* config) {
        ValidateNoForbiddenKeysInPatch(config->MountConfigTemplatePatch, "template patch");
        ValidateNoForbiddenKeysInPatch(config->MountConfigPatch, "patch");

        if (config->MountConfigTemplatePatch &&
            config->MountConfigTemplatePatch->GetChildCount() > 0)
        {
            ConvertTo<TCustomTableMountConfigPtr>(config->MountConfigTemplatePatch);
        }

        if (config->MountConfigPatch &&
            config->MountConfigPatch->GetChildCount() > 0)
        {
            ConvertTo<TCustomTableMountConfigPtr>(config->MountConfigPatch);
        }
    });
}

bool TTableConfigPatch::IsEqual(const TTableConfigPatchPtr& other) const
{
    return
        AreNodesEqual(MountConfigTemplatePatch, other->MountConfigTemplatePatch) &&
        AreNodesEqual(MountConfigPatch, other->MountConfigPatch) &&
        IOConfigTemplatePatch->IsEqual(other->IOConfigTemplatePatch) &&
        IOConfigPatch->IsEqual(other->IOConfigPatch);
}

////////////////////////////////////////////////////////////////////////////////

void TTableConfigExperiment::Register(TRegistrar registrar)
{
    registrar.Parameter("salt", &TThis::Salt)
        .Default();
    registrar.Parameter("fraction", &TThis::Fraction)
        .InRange(0, 1);

    registrar.Parameter("patch", &TThis::Patch)
        .DefaultNew();

    registrar.Parameter("path_re", &TThis::PathRe)
        .Default();
    registrar.Parameter("exclude_path_re", &TThis::ExcludePathRe)
        .Default();
    registrar.Parameter("tablet_cell_bundle", &TThis::TabletCellBundle)
        .Default();
    registrar.Parameter("exclude_tablet_cell_bundle", &TThis::ExcludeTabletCellBundle)
        .Default();
    registrar.Parameter("in_memory_mode", &TThis::InMemoryMode)
        .Default();
    registrar.Parameter("sorted", &TThis::Sorted)
        .Default();
    registrar.Parameter("replicated", &TThis::Replicated)
        .Default();
    registrar.Parameter("auto_apply", &TThis::AutoApply)
        .Default(false);

    registrar.Postprocessor([&] (TTableConfigExperiment* experiment) {
        double numerator = experiment->Fraction * experiment->FractionDenominator;
        experiment->FractionNumerator = std::llround(numerator);

        static constexpr double AbsoluteError = 1e-6;
        if (std::abs(numerator - experiment->FractionNumerator) > AbsoluteError) {
            THROW_ERROR_EXCEPTION("Fraction must be a multiple of 1/%v",
                experiment->FractionDenominator);
        }
    });
}

bool TTableConfigExperiment::Matches(const TTableDescriptor& descriptor) const
{
    if (Sorted.has_value() && *Sorted != descriptor.Sorted) {
        return false;
    }

    if (Replicated.has_value() && *Replicated != descriptor.Replicated) {
        return false;
    }

    if (PathRe && !NRe2::TRe2::FullMatch(re2::StringPiece(descriptor.TablePath), *PathRe)) {
        return false;
    }

    if (ExcludePathRe && NRe2::TRe2::FullMatch(re2::StringPiece(descriptor.TablePath), *ExcludePathRe)) {
        return false;
    }

    if (TabletCellBundle && !NRe2::TRe2::FullMatch(re2::StringPiece(descriptor.TabletCellBundle), *TabletCellBundle)) {
        return false;
    }

    if (ExcludeTabletCellBundle &&
        NRe2::TRe2::FullMatch(re2::StringPiece(descriptor.TabletCellBundle), *ExcludeTabletCellBundle))
    {
        return false;
    }

    if (InMemoryMode && !NRe2::TRe2::FullMatch(re2::StringPiece(FormatEnum(descriptor.InMemoryMode)), *InMemoryMode)) {
        return false;
    }

    auto hash = ComputeHash(descriptor.TableId);
    HashCombine(hash, ComputeHash(Salt));

    return static_cast<int>(hash % FractionDenominator) < FractionNumerator;
}

////////////////////////////////////////////////////////////////////////////////

void TClusterTableConfigPatchSet::Register(TRegistrar registrar)
{
    registrar.Parameter("table_config_experiments", &TThis::TableConfigExperiments)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

TTableSettings TTableSettings::CreateNew()
{
    return {
        .MountConfig = New<TTableMountConfig>(),
        .StoreReaderConfig = New<TTabletStoreReaderConfig>(),
        .HunkReaderConfig = New<TTabletHunkReaderConfig>(),
        .StoreWriterConfig = New<TTabletStoreWriterConfig>(),
        .StoreWriterOptions = New<TTabletStoreWriterOptions>(),
        .HunkWriterConfig = New<TTabletHunkWriterConfig>(),
        .HunkWriterOptions = New<TTabletHunkWriterOptions>(),
        .TabletBalancerConfig = New<NTabletBalancer::TTableTabletBalancerConfig>(),
    };
}

////////////////////////////////////////////////////////////////////////////////

void TRawTableSettings::DeserializePatches(
    const NYson::TYsonString& globalPatch,
    const NYson::TYsonString& experiments)
{
    DeserializationErrors.clear();
    GlobalPatch = New<TTableConfigPatch>();
    Experiments.clear();

    if (globalPatch) {
        try {
            GlobalPatch = ConvertTo<TTableConfigPatchPtr>(ConvertTo<INodePtr>(globalPatch)->AsMap());
        } catch (const std::exception& ex) {
            DeserializationErrors.push_back(TError("Error deserializing global table config patch")
                .With(ex));
        }
    }

    if (experiments) {
        try {
            auto experimentNodes = ConvertTo<std::map<std::string, INodePtr>>(experiments);
            for (const auto& [name, node] : experimentNodes) {
                try {
                    auto experiment = ConvertTo<TTableConfigExperimentPtr>(node->AsMap());
                    Experiments.emplace(name, std::move(experiment));
                } catch (const std::exception& ex) {
                    DeserializationErrors.push_back(TError("Error deserializing table config experiment %Qv", name)
                        .With(ex));
                }
            }
        } catch (const std::exception& ex) {
            DeserializationErrors.push_back(TError("Error deserializing table config experiments")
                .With(ex));
        }
    }
}

void TRawTableSettings::CreateNewProvidedConfigs()
{
    Provided.StoreReaderConfig = DefaultMapNodeCtor();
    Provided.HunkReaderConfig = DefaultMapNodeCtor();
    Provided.StoreWriterConfig = DefaultMapNodeCtor();
    Provided.StoreWriterOptions = New<TTabletStoreWriterOptions>();
    Provided.HunkWriterConfig = DefaultMapNodeCtor();
    Provided.HunkWriterOptions = New<TTabletHunkWriterOptions>();
    Provided.TabletBalancerConfig = GetEphemeralNodeFactory()->CreateMap();
}

void TRawTableSettings::DropIrrelevantExperiments(
    const TTableConfigExperiment::TTableDescriptor& descriptor)
{
    for (auto it = Experiments.begin(); it != Experiments.end(); ) {
        if (it->second->Matches(descriptor)) {
            ++it;
        } else {
            it = Experiments.erase(it);
        }
    }
}

NTabletBalancer::TTableTabletBalancerConfigPtr DeserializeTabletBalancerConfig(
    const IMapNodePtr& configNode,
    std::vector<TError>* errors)
{
    try {
        return ConvertTo<NTabletBalancer::TTableTabletBalancerConfigPtr>(configNode);
    } catch (const std::exception& ex) {
        if (errors) {
            errors->push_back(TError("Error deserializing table tablet balancer config")
                .With(ex));
        }
        return New<NTabletBalancer::TTableTabletBalancerConfig>();
    }
}

std::pair<TTableMountConfigPtr, IMapNodePtr> DeserializeTableMountConfig(
    const IMapNodePtr& configNode,
    const IMapNodePtr& extraAttributes,
    std::vector<TError>* errors)
{
    try {
        if (!extraAttributes) {
            return {ConvertTo<TTableMountConfigPtr>(configNode), configNode};
        }

        auto mountConfigMap = ConvertTo<IMapNodePtr>(configNode);
        auto patchedMountConfigMap = PatchNode(mountConfigMap, extraAttributes);

        try {
            return {
                ConvertTo<TTableMountConfigPtr>(patchedMountConfigMap),
                patchedMountConfigMap->AsMap()
            };
        } catch (const std::exception& ex) {
            if (errors) {
                errors->push_back(TError(
                    "Error deserializing tablet mount config "
                    "with extra attributes patch")
                        .With(ex));
            }
            return {
                ConvertTo<TTableMountConfigPtr>(mountConfigMap),
                mountConfigMap->AsMap()
            };
        }
    } catch (const std::exception& ex) {
        if (errors) {
            errors->push_back(TError(
                "Error deserializing tablet mount config")
                    .With(ex));
        }
        return {
            New<TTableMountConfig>(),
            GetEphemeralNodeFactory()->CreateMap()
        };
    }
}

std::pair<TTableSettings, TTableConfigPatchPtr> TryApplySinglePatch(
    TTableSettings settings,
    const IMapNodePtr& initialMountConfigNode,
    const IMapNodePtr& initialStoreReaderConfigNode,
    const IMapNodePtr& initialHunkReaderConfigNode,
    const IMapNodePtr& initialStoreWriterConfigNode,
    const IMapNodePtr& initialHunkWriterConfigNode,
    const TTableConfigPatchPtr& existingPatch,
    const TTableConfigPatchPtr& newPatch)
{
    auto resultingPatch = New<TTableConfigPatch>();

    auto patchNodeLazy = [] (const auto& lhs, const auto& rhs) {
        return rhs->GetChildCount() > 0
            ? PatchNode(lhs, rhs)->AsMap()
            : lhs;
    };

    auto applyPatch = [&] (auto&& getter) {
        getter(resultingPatch) = patchNodeLazy(getter(existingPatch), getter(newPatch));
    };

    applyPatch([] (auto&& x) -> auto& { return x->MountConfigTemplatePatch; });
    applyPatch([] (auto&& x) -> auto& { return x->MountConfigPatch; });
    applyPatch([] (auto&& x) -> auto& { return x->IOConfigTemplatePatch->StoreReaderConfig; });
    applyPatch([] (auto&& x) -> auto& { return x->IOConfigTemplatePatch->HunkReaderConfig; });
    applyPatch([] (auto&& x) -> auto& { return x->IOConfigTemplatePatch->StoreWriterConfig; });
    applyPatch([] (auto&& x) -> auto& { return x->IOConfigTemplatePatch->HunkWriterConfig; });
    applyPatch([] (auto&& x) -> auto& { return x->IOConfigPatch->StoreReaderConfig; });
    applyPatch([] (auto&& x) -> auto& { return x->IOConfigPatch->HunkReaderConfig; });
    applyPatch([] (auto&& x) -> auto& { return x->IOConfigPatch->StoreWriterConfig; });
    applyPatch([] (auto&& x) -> auto& { return x->IOConfigPatch->HunkWriterConfig; });

    // New patch is built, now try applying it to the provided settings.

    {
        const auto& templatePatch = resultingPatch->MountConfigTemplatePatch;
        const auto& patch = resultingPatch->MountConfigPatch;
        if (templatePatch->GetChildCount() > 0 || patch->GetChildCount() > 0) {
            try {
                auto node = PatchNode(templatePatch, initialMountConfigNode);
                node = PatchNode(node, patch);
                settings.MountConfig = ConvertTo<TTableMountConfigPtr>(node);
            } catch (const std::exception& ex) {
                THROW_ERROR_EXCEPTION("Failed to apply table mount config patch")
                    .With(ex);
            }
        }
    }

    auto convertIOPatch = [&] (
        TStringBuf configType,
        const IMapNodePtr& providedNode,
        auto&& getter)
    {
        const auto& templatePatch = getter(*resultingPatch->IOConfigTemplatePatch);
        const auto& patch = getter(*resultingPatch->IOConfigPatch);
        if (templatePatch->GetChildCount() == 0 && patch->GetChildCount() == 0)
        {
            return;
        }

        try {
            auto node = PatchNode(templatePatch, providedNode);
            node = PatchNode(node, patch);
            getter(settings) = ConvertTo<std::decay_t<decltype(getter(settings))>>(node);
        } catch (const std::exception& ex) {
            THROW_ERROR_EXCEPTION("Failed to apply %v patch", configType)
                .With(ex);
        }
    };

    convertIOPatch(
        "store reader",
        initialStoreReaderConfigNode,
        [] (auto&& x) -> auto& { return x.StoreReaderConfig; });
    convertIOPatch(
        "hunk reader",
        initialHunkReaderConfigNode,
        [] (auto&& x) -> auto& { return x.HunkReaderConfig; });
    convertIOPatch(
        "store writer",
        initialStoreWriterConfigNode,
        [] (auto&& x) -> auto& { return x.StoreWriterConfig; });
    convertIOPatch(
        "hunk writer",
        initialHunkWriterConfigNode,
        [] (auto&& x) -> auto& { return x.HunkWriterConfig; });

    return {std::move(settings), std::move(resultingPatch)};
}

TTableSettings TRawTableSettings::BuildEffectiveSettings(
    std::vector<TError>* errors,
    std::vector<std::string>* unappliedExperimentNames) const
{
    if (errors) {
        errors->insert(errors->end(), DeserializationErrors.begin(), DeserializationErrors.end());
    }

    TTableSettings initialSettings{
        .StoreReaderConfig = DeserializeIOConfig<TTabletStoreReaderConfig>(
            "store reader",
            Provided.StoreReaderConfig,
            errors),
        .HunkReaderConfig = DeserializeIOConfig<TTabletHunkReaderConfig>(
            "hunk reader",
            Provided.HunkReaderConfig,
            errors),
        .StoreWriterConfig = DeserializeIOConfig<TTabletStoreWriterConfig>(
            "store writer",
            Provided.StoreWriterConfig,
            errors),
        .StoreWriterOptions = Provided.StoreWriterOptions,
        .HunkWriterConfig = DeserializeIOConfig<TTabletHunkWriterConfig>(
            "hunk writer",
            Provided.HunkWriterConfig,
            errors),
        .HunkWriterOptions = Provided.HunkWriterOptions,
        .TabletBalancerConfig = DeserializeTabletBalancerConfig(
            Provided.TabletBalancerConfig,
            errors),
    };

    // All configs have already been deserialized except mount config.
    // We check that it can be deserialized and that extra attributes are applied.
    IMapNodePtr initialMountConfigNode;
    std::tie(initialSettings.MountConfig, initialMountConfigNode) =
        DeserializeTableMountConfig(
            Provided.MountConfigNode,
            Provided.ExtraMountConfig,
            errors);

    auto resultingSettings = initialSettings;
    auto resultingPatch = New<TTableConfigPatch>();

    try {
        std::tie(resultingSettings, resultingPatch) =
            TryApplySinglePatch(
                initialSettings,
                initialMountConfigNode,
                Provided.StoreReaderConfig,
                Provided.HunkReaderConfig,
                Provided.StoreWriterConfig,
                Provided.HunkWriterConfig,
                resultingPatch,
                GlobalPatch);
    } catch (const std::exception& ex) {
        if (errors) {
            errors->push_back(TError("Failed to apply global table config patch")
                .With(ex));
        }
    }

    for (const auto& [name, experiment] : Experiments) {
        try {
            std::tie(resultingSettings, resultingPatch) =
                TryApplySinglePatch(
                    initialSettings,
                    initialMountConfigNode,
                    Provided.StoreReaderConfig,
                    Provided.HunkReaderConfig,
                    Provided.StoreWriterConfig,
                    Provided.HunkWriterConfig,
                    resultingPatch,
                    experiment->Patch);
        } catch (const std::exception& ex) {
            if (errors) {
                errors->push_back(TError("Failed to apply table config patch experiment %Qlv",
                    name)
                    .With(ex));
            }
            if (unappliedExperimentNames) {
                unappliedExperimentNames->push_back(name);
            }
        }
    }

    return resultingSettings;
}

void TRawTableSettings::MaterializeProvidedConfigs(std::vector<TError>* errors)
{
    Provided.StoreReaderConfig = ConvertToNode(
        DeserializeIOConfig<TTabletStoreReaderConfig>(
            "store reader",
            Provided.StoreReaderConfig,
            errors))->AsMap();
    Provided.HunkReaderConfig = ConvertToNode(
        DeserializeIOConfig<TTabletHunkReaderConfig>(
            "hunk reader",
            Provided.HunkReaderConfig,
            errors))->AsMap();
    Provided.StoreWriterConfig = ConvertToNode(
        DeserializeIOConfig<TTabletStoreWriterConfig>(
            "store writer",
            Provided.StoreWriterConfig,
            errors))->AsMap();
    Provided.HunkWriterConfig = ConvertToNode(
        DeserializeIOConfig<TTabletHunkWriterConfig>(
            "hunk writer",
            Provided.HunkWriterConfig,
            errors))->AsMap();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTabletNode
