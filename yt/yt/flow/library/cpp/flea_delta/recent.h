#pragma once

#include "range.h"

#include <cstring>
#include <type_traits>

namespace NYT::NFleaDelta::NDetail {

////////////////////////////////////////////////////////////////////////////////

template <class T = ui64, ui32 Capacity = 64>
class TRecent
{
public:
    TRecent(ui16 miss, ui16 hit)
        : Hit_{miss, hit}
    {
    }

    template <class TStream>
    bool Reuse(TStream& stream, T& value, ui32 weight = 2)
    {
        if (!Count_) {
            return false;
        }
        ui32 index = 0;
        if constexpr (!TStream::Reading) {
            while (index < Count_ && Words_[index] != value) {
                ++index;
            }
        }
        if (!Hit_.Symbol(stream, index < Count_, weight)) {
            return false;
        }
        if (Count_ > 1) {
            index = Distance_.Subset(stream, Count_, index, 4);
        }
        value = Words_[index];
        MoveToFront(value, index);
        return true;
    }

    bool Empty() const
    {
        return Count_ == 0;
    }

    const T& Last() const
    {
        Y_ASSERT(!Empty());
        return Words_[0];
    }

    void Remember(const T& value)
    {
        MoveToFront(value, std::min<ui32>(Count_, Capacity - 1));
        Count_ = std::min<ui32>(Count_ + 1, Capacity);
    }

private:
    void MoveToFront(const T& value, ui32 index)
    {
        if (index) {
            std::memmove(Words_ + 1, Words_, index * sizeof(T));
        }
        Words_[0] = value;
    }

    static_assert(std::is_trivially_copyable_v<T>);
    TModel<2> Hit_;
    TModel<Capacity> Distance_{16, 8, 6, 4, 3, 3, 2, 2, 2, 2};
    T Words_[Capacity]{};
    ui32 Count_ = 0;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta::NDetail
