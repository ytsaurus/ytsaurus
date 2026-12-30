#include "match.h"

#include <util/generic/size_literals.h>

#include <util/system/byteorder.h>
#include <util/system/unaligned_mem.h>

#include <algorithm>
#include <array>
#include <cstdlib>
#include <limits>
#include <memory>

#if defined(__SSE2__)
    #include <emmintrin.h>
#endif

namespace NYT::NFleaDelta::NDetail {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui32 MaxQuickGap = 4_KB;
constexpr ui32 KeySize = sizeof(ui32);
constexpr ui32 MaxEntries = 1u << 20;

Y_FORCE_INLINE ui32 Prefix(const char* left, const char* right, ui32 size)
{
    ui32 i = 0;
#if defined(__SSE2__)
    while (i + 16 <= size) {
        const auto a = _mm_loadu_si128(reinterpret_cast<const __m128i*>(left + i));
        const auto b = _mm_loadu_si128(reinterpret_cast<const __m128i*>(right + i));
        const ui32 same = _mm_movemask_epi8(_mm_cmpeq_epi8(a, b));
        if (same != 0xffff) {
            return i + std::countr_one(same);
        }
        i += 16;
    }
#endif
    while (i + sizeof(ui64) <= size) {
        const auto diff = ReadUnaligned<ui64>(left + i) ^ ReadUnaligned<ui64>(right + i);
        if (diff) {
            return i + std::countr_zero(LittleToHost(diff)) / 8;
        }
        i += sizeof(ui64);
    }
    while (i < size && left[i] == right[i]) {
        ++i;
    }
    return i;
}

template <class TLink>
class TMatcher
{
public:
    TMatcher(std::string_view base, std::string_view value, ui32 maxProbes)
        : Base_(base)
        , Value_(value)
        , MaxProbes_(maxProbes)
    {
    }

    TEdits Run(ui32 stride, bool bounded)
    {
        TEdits result;
        const bool aligned = stride == 0;
        Stride_ = stride;
        Y_ASSERT(!aligned || Base_.size() == Value_.size());
        ui32 src = 0;
        ui32 dst = 0;
        int lastJump = 0;
        ui32 limit = bounded ? QuickEditBudget : MaxEdits;
        ui32 literals = 0;
        while (true) {
            const ui32 keep = Prefix(Base_.data() + src, Value_.data() + dst, std::min(Base_.size() - src, Value_.size() - dst));
            src += keep;
            dst += keep;
            if (src == Base_.size() && dst == Value_.size()) {
                return result;
            }
            if (result.size() == limit) {
                limit = limit == QuickEditBudget ? ExtendQuickSearch(result, dst, literals) : 0;
                if (!limit) {
                    return {};
                }
            }
            auto edit = aligned ? Replace(src) : Find(src, dst, lastJump, bounded);
            if (PreferLocal_ && edit.Add <= KeySize && edit.Drop == static_cast<int>(edit.Add)) {
                // Quick can encode a recurring replacement as a single repeat command.
                limit = std::min(limit + 1, MaxEdits);
            } else if (bounded) {
                literals += edit.Add;
                if (edit.Add >= MaxQuickGap || (literals >= 16_KB && literals > (dst + edit.Add) / 2)) {
                    return {};
                }
            }
            edit.Keep = keep;
            result.push_back(edit);
            if (edit.Drop && edit.Drop != static_cast<int>(edit.Add)) {
                lastJump = edit.Drop - static_cast<int>(edit.Add);
            }
            src += edit.Drop;
            dst += edit.Add;
        }
    }

private:
    bool HasChangesAt(size_t distanceFromEnd, size_t length) const
    {
        return distanceFromEnd > Base_.size() ||
            Base_.substr(Base_.size() - distanceFromEnd, length) != Value_.substr(Value_.size() - distanceFromEnd, length);
    }

    bool HasCompressibleLiterals(const TEdits& edits, ui32 minCount) const
    {
        // Sample one byte per insertion. Random bytes rarely repeat, while
        // almost constant replacements are cheap to encode in Quick.
        std::array<ui16, 256> counts{};
        ui32 pos = 0;
        for (const auto& edit : edits) {
            pos += edit.Keep;
            if (edit.Add) {
                ++counts[static_cast<ui8>(Value_[pos])];
                pos += edit.Add;
            }
        }
        const auto peak = *std::max_element(counts.begin(), counts.end());
        return peak >= minCount && peak < QuickEditBudget / 2;
    }

    ui32 ExtendQuickSearch(const TEdits& edits, ui32 dst, ui32 literalBytes)
    {
        // A long common prefix says nothing about the density of later edits.
        const auto span = dst - edits.front().Keep;
        const auto remaining = Value_.size() - dst;
        const bool sparse = literalBytes <= span / 8;
        if (sparse && remaining < span) {
            return 8192;
        }

        ui32 replacements = 0;
        ui32 jumps = 0;
        ui32 backwardCopies = 0;
        ui32 shortRuns = 0;
        ui64 keepLengths = 0;
        for (const auto& edit : edits) {
            replacements += edit.Add <= KeySize && edit.Drop == static_cast<int>(edit.Add);
            jumps += std::abs(edit.Drop - static_cast<int>(edit.Add)) > 16;
            backwardCopies += edit.Drop < 0;
            shortRuns += edit.Keep < MinDenseCopy;
            keepLengths |= ui64{1} << std::min(edit.Keep, 63u);
        }

        const bool mostlyWords = replacements >= 3 * QuickEditBudget / 4;
        if (!sparse) {
            // Keep full probes on short tails to recover alignment after a shift.
            PreferLocal_ = mostlyWords && remaining > span / 4;
            return 2048;
        }

        // Dense packs nearby replacements together. Check that edits continue
        // beyond the sample before abandoning Quick on a long unchanged tail.
        const bool fragmented = !mostlyWords && shortRuns >= QuickEditBudget / 2;
        if (fragmented && literalBytes >= 3 * QuickEditBudget && remaining >= 2 * span &&
            HasChangesAt(remaining - span, 1_KB) && HasCompressibleLiterals(edits, QuickEditBudget / 16))
        {
            return 0;
        }

        // Repeated edits are cheap to encode even in long lists.
        if (std::popcount(keepLengths) < 16) {
            return 8192;
        }

        const bool mixed = jumps >= QuickEditBudget / 8 && jumps + replacements >= 3 * QuickEditBudget / 4;
        // Dense handles fragmented moves well. Backward jumps distinguish them
        // from deletions, and short matches rule out simple block permutations.
        if (!mostlyWords && backwardCopies >= QuickEditBudget / 16 && shortRuns >= QuickEditBudget / 8 &&
            remaining >= 2 * span && HasChangesAt(remaining - span, 1_KB))
        {
            const bool scattered = jumps >= QuickEditBudget / 4 && jumps >= shortRuns && literalBytes <= MaxQuickGap;
            if (scattered || (mixed && HasCompressibleLiterals(edits, QuickEditBudget / 8))) {
                return 0;
            }
        }

        // Check for an unchanged suffix where Quick would reach its next limit.
        if (remaining >= 8 * span && mixed && !mostlyWords && HasChangesAt(remaining - 2 * span, 64)) {
            return 0;
        }

        const bool manyJumps = jumps >= QuickEditBudget / 4 && literalBytes <= 8 * jumps;
        return manyJumps || (fragmented && remaining >= 4 * span) ? 3 * QuickEditBudget : 8192;
    }

    ui32 Hash(ui32 word) const
    {
        return (word * 0x9e3779b1u) >> Shift_;
    }

    void BuildIndex()
    {
        const ui32 size = Base_.size();
        const ui32 stride = std::max(Stride_, (size + MaxEntries - 1) / MaxEntries);
        const ui32 count = (size - KeySize) / stride + 1;
        Shift_ = 32 - std::clamp<ui32>(std::bit_width(count), 6, 18);
        const ui32 slots = 1u << (32 - Shift_);
        Index_ = std::make_unique_for_overwrite<TLink[]>(slots + count);
        auto* heads = Index_.get();
        std::fill_n(heads, slots, 0);
        auto* links = heads + slots;
        const auto* base = Base_.data();
        auto hashAt = [this, base, stride] (ui32 i) {
            return Hash(ReadUnaligned<ui32>(base + i * stride));
        };
        auto add = [=] (ui32 i, ui32 hash) {
            links[i] = heads[hash];
            heads[hash] = i + 1;
        };
        ui32 i = 0;
        // Compute the hashes together, but link collisions in input order.
        for (; i + 4 <= count; i += 4) {
            const auto a = hashAt(i);
            const auto b = hashAt(i + 1);
            const auto c = hashAt(i + 2);
            const auto d = hashAt(i + 3);
            add(i, a);
            add(i + 1, b);
            add(i + 2, c);
            add(i + 3, d);
        }
        for (; i < count; ++i) {
            add(i, hashAt(i));
        }
        Previous_ = links;
        Stride_ = stride;
    }

    TEdit Replace(ui32 src) const
    {
        ui32 size = 1;
        while (src + size < Base_.size() && Base_[src + size] != Value_[src + size]) {
            ++size;
        }
        return {0, static_cast<int>(size), size};
    }

    TEdit Find(ui32 src, ui32 dst, int lastJump, bool bounded)
    {
        const ui32 n = Base_.size();
        const ui32 m = Value_.size();
        ui32 from = n;
        ui32 add = m - dst;
        constexpr int NoMatch = std::numeric_limits<int>::min();
        int best = NoMatch;

        auto consider = [&] (ui32 a, ui32 b) {
            const ui32 len = Prefix(Base_.data() + a, Value_.data() + b, std::min({n - a, m - b, 512u}));
            const int jump = static_cast<int>(a) - static_cast<int>(src + b - dst);
            const bool tail = a + len == n && b + len == m;
            if (!len || (jump && !tail && len < (PreferLocal_ ? 2u : KeySize))) {
                return false;
            }

            int cost = 0;
            if (jump) {
                cost = (a == src || b == dst ? 10 : 12) + std::bit_width(static_cast<ui32>(std::abs(jump)));
                if (lastJump && std::abs(lastJump) == std::abs(jump)) {
                    cost = 4;
                }
                if (lastJump && std::abs(jump + lastJump) < 9) {
                    cost = 8;
                }
            }
            const int score = 6 * static_cast<int>(len) - cost - 3 * static_cast<int>(b - dst) + (tail ? 16 : 0);
            if (score > best) {
                best = score;
                from = a;
                add = b - dst;
            }
            return tail;
        };

        for (ui32 i = 1; i <= 4 && src + i < n && dst + i < m; ++i) {
            if (Base_[src + i] == Value_[dst + i]) {
                if (PreferLocal_ || consider(src + i, dst + i)) {
                    return {0, static_cast<int>(i), i};
                }
                break;
            }
        }

        const int threshold = n - src == m - dst ? 24 : 128;
        if (best < threshold && dst + KeySize <= m && n >= KeySize) {
            constexpr int GoodMatch = 256;
            const ui32 last = bounded ? std::min(m - KeySize, dst + MaxQuickGap - 1) : m - KeySize;
            for (ui32 b = dst; b <= last && b <= dst + add + 2 && best <= GoodMatch; ++b) {
                const auto key = ReadUnaligned<ui32>(Value_.data() + b);
                const ui32 aligned = src + b - dst;
                const int delta = static_cast<int>(n - src) - static_cast<int>(m - dst);
                const auto probe = [&] (int displacement) {
                    const ui32 a = aligned + displacement;
                    // Between short replacements, two equal bytes can be enough
                    // to recover the alignment after an insertion or deletion.
                    if (a <= n - KeySize && (PreferLocal_ || ReadUnaligned<ui32>(Base_.data() + a) == key)) {
                        consider(a, b);
                    }
                };
                if (lastJump) {
                    probe(-lastJump);
                    probe(lastJump);
                }
                if (delta && delta != lastJump && delta != -lastJump) {
                    probe(delta);
                }
                if (aligned < n && Base_[aligned] == Value_[b]) {
                    consider(aligned, b);
                }
                if (best > GoodMatch) {
                    break;
                }
                if (!Index_) {
                    BuildIndex();
                }
                ui32 link = Index_[Hash(key)];
                for (ui32 i = 0; link && i < MaxProbes_; ++i) {
                    const ui32 a = (link - 1) * Stride_;
                    if (ReadUnaligned<ui32>(Base_.data() + a) == key && consider(a, b)) {
                        break;
                    }
                    link = Previous_[link - 1];
                }
            }
        }

        const ui32 lower = best == NoMatch ? src : 0;
        while (from > lower && add && Base_[from - 1] == Value_[dst + add - 1]) {
            --from;
            --add;
        }
        return {0, static_cast<int>(from) - static_cast<int>(src), add};
    }

    const std::string_view Base_;
    const std::string_view Value_;
    const ui32 MaxProbes_;
    bool PreferLocal_ = false;
    ui32 Shift_ = 0;
    ui32 Stride_ = 1;
    std::unique_ptr<TLink[]> Index_;
    const TLink* Previous_ = nullptr;
};

void MergeDense(std::string_view base, std::string_view value, TEdits& edits)
{
    ui32 src = 0;
    ui32 dst = 0;
    size_t write = 0;
    for (size_t i = 0; i < edits.size();) {
        const auto first = edits[i];
        size_t end = i + 1;
        ui32 changed = first.Add;
        ui32 span = first.Add;
        if (first.Drop == static_cast<int>(first.Add)) {
            while (end < edits.size() && edits[end].Keep <= 10 && edits[end].Drop == static_cast<int>(edits[end].Add)) {
                changed += edits[end].Add;
                span += edits[end].Keep + edits[end].Add;
                ++end;
            }
        }

        if (end > i + 1 && span >= 12) {
            const auto cost = DeltaCost(base.substr(src + first.Keep, span), value.substr(dst + first.Keep, span));
            if (cost + 2 * span + 8 < 8 * changed + 5 * (end - i - 1)) {
                edits[write++] = {first.Keep, static_cast<int>(span), span};
                src += first.Keep + span;
                dst += first.Keep + span;
                i = end;
                continue;
            }
        }
        while (i < end) {
            const auto edit = edits[i++];
            edits[write++] = edit;
            src += edit.Keep + edit.Drop;
            dst += edit.Keep + edit.Add;
        }
    }
    edits.resize(write);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

ui32 CommonPrefix(std::string_view base, std::string_view value)
{
    return Prefix(base.data(), value.data(), std::min(base.size(), value.size()));
}

ui32 DeltaCost(std::string_view base, std::string_view value)
{
    ui32 total = 0;
    for (size_t i = 0; i < value.size(); ++i) {
        total += std::bit_width(ByteDelta(value[i], base[i]));
    }
    return total;
}

TEdits FindEdits(std::string_view base, std::string_view value, ui32 stride, EMatchMode mode, ui32 maxProbes)
{
    const bool small = base.size() <= static_cast<size_t>(stride) * std::numeric_limits<ui16>::max();
    auto edits = small
        ? TMatcher<ui16>(base, value, maxProbes).Run(stride, mode == EMatchMode::BoundedQuick)
        : TMatcher<ui32>(base, value, maxProbes).Run(stride, mode == EMatchMode::BoundedQuick);
    if (mode == EMatchMode::Compact) {
        MergeDense(base, value, edits);
    }
    return edits;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta::NDetail
