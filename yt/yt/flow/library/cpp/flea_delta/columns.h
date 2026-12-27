#pragma once

#include "recent.h"
#include "wire.h"

namespace NYT::NFleaDelta::NDetail {

////////////////////////////////////////////////////////////////////////////////

class TColumns
{
public:
    void WriteNumber(TRangeWriter& out, ui64 base, ui64 value, ui32 width);
    void ReadNumber(TRangeReader& in, TOutput& out, ui64 base, ui32 width);

    bool WriteArray(TRangeWriter& out, std::string_view base, std::string_view value, ui32 width);
    void ReadArray(TRangeReader& in, TOutput& out, std::string_view base, ui32 width);

    TWorkBudget Budget;
    TModel<13, 24> Delete{168, 24, 12, 7, 4, 2};

private:
    template <size_t N>
    struct TNumberModel
    {
        TRecent<> Recent;
        TRecent<> Differences{20, 1};
        TModel<2> Trailing{18, 1};
        TModel<6, 8> LowZeros{1, 1, 1, 1, 6, 2};
        TModel<2> Previous;
        TModel<2, N == 9 ? 64 : 2> Absolute{N == 9 ? 112 : 10, N == 9 ? 1 : 2};
        TModel<2> Unit{16, 1};
        const bool Monotone;
        TModel<2> Negative;
        TModel<N, 32> Scale;
        TModel<4> Remainder[N - 1];

        Y_FORCE_INLINE TNumberModel(std::initializer_list<ui16> scale, TModel<2> negative = {7, 2}, bool monotone = false)
            : Recent(monotone ? 2 : 4, monotone ? 3 : 1)
            , Previous{static_cast<ui16>(monotone ? 5 : 8), static_cast<ui16>(monotone ? 3 : 1)}
            , Monotone(monotone)
            , Negative(negative)
            , Scale(scale)
        {
            if constexpr (N == 9) {
                if (monotone) {
                    Remainder[4] = {2, 4, 2};
                } else {
                    Remainder[3] = {3, 4, 7, 10};
                    Remainder[6] = {8, 4, 2};
                }
            } else {
                Remainder[0] = {1, 9, 6, 3};
            }
        }

        template <class TStream>
        ui64 Code(TStream& stream, ui64 base, ui64 value, bool hasBase);
    };

    struct TChange
    {
        ui32 Skip;
        ui32 Drop;
        ui32 Add;
    };

    struct TValues;

    template <class TStream>
    ui64 Number(TStream& stream, ui64 base, ui64 value, ui32 width, bool hasBase);

    bool Unpack(std::string_view bytes, ui32 width, TValues& values);
    bool Fits(const TValues& base, const TValues& value) const;
    void Align(const TValues& base, const TValues& value, bool sorted);
    ui32 AlignedCount() const;

    template <class TStream>
    void TransferLayout(TStream& stream, ui32 width);

    template <class TStream>
    void TransferPositions(TStream& stream, ui32 count);

    TNumberModel<17> Varint_{{28, 17, 32, 21, 19, 11, 9, 5, 2}, {4, 3}};
    TNumberModel<17> Wide_{{10, 1, 1, 1, 2, 4, 4, 4, 2, 6, 14, 8, 6, 8, 20, 62}};
    TNumberModel<17> Fixed64_{{5, 1, 1, 1, 1, 1, 1, 2, 4, 4, 9, 46, 50, 14, 4, 7}};
    TNumberModel<9> Fixed32_{{12, 19, 24, 35, 54, 5}, {10, 1}, true};
    TNumberModel<9> Float_{{1, 1, 4, 12, 34, 53, 12, 4}, {4, 3}};

    TModel<2, 12> Single_{1, 17};
    TModel<2> Shared_{1, 8};

    struct TLayout
    {
        TModel<2> More;
        TModel<13> Gap;
        TModel<6> Shape;
        TModel<13> Add;
    };

    TLayout VarintLayout_{{4, 4}, {3, 3, 3, 4, 4, 5, 6, 7, 8, 7, 6, 3, 2}, {1, 2, 2, 1, 4, 3}, {36, 48, 12, 4}};
    TLayout FixedLayout_{{4, 11}, {4, 6, 5, 5, 4, 3, 6, 12, 10, 9, 7, 2}, {5, 1, 4, 1, 6, 4}, {56, 40, 18, 12, 6, 3, 7}};
    TModel<13, 24> Append_{112, 20, 8, 3};
    TModel<2> Aligned_{1, 8};
    TModel<13> Count_{20, 4, 3, 2};

    ui32 BaseCount_ = 0;
    TStackVec<TChange, 8> Changes_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta::NDetail
