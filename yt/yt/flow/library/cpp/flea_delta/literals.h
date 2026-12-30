#pragma once

#include "output.h"
#include "recent.h"

namespace NYT::NFleaDelta::NDetail {

////////////////////////////////////////////////////////////////////////////////

class TLiteralModel
{
    struct TByteModel
    {
        TModel<16, 8> High[16];
        TModel<16, 8> Low[16];
        TModel<2> Hit[3];
        std::array<ui16, 1024> Next{};

        TByteModel()
            : Hit{{1, 2}, {1, 2}, {1, 4}}
        { }

        // A literal transmitted verbatim must train the same model on the reader.
        template <class TStream, class TByte>
        void Transfer(TStream* stream, TByte* bytes, ui32 size)
        {
            ui16 previous = 1;
            ui32 run = 0;
            for (ui32 i = 0; i < size; ++i) {
                ui8 byte = 0;
                if constexpr (!TStream::Reading) {
                    byte = bytes[i];
                }

                // The index and the six-bit tag jointly identify both preceding bytes.
                const ui16 key = previous * 0x9e37u;
                auto& slot = Next[key >> 6];
                const ui16 tag = ((key & 63) + 1) << 8;
                bool copy = false;
                if ((slot & 0xff00) == tag) {
                    auto& model = Hit[run == 0 ? 0 : run <= 4 ? 1
                                                              : 2];
                    const ui8 predicted = static_cast<ui8>(slot);
                    if (stream) {
                        copy = model.Symbol(*stream, byte == predicted);
                    } else {
                        copy = byte == predicted;
                        model.Update(copy);
                    }
                    if (copy) {
                        byte = predicted;
                    }
                }
                run = copy ? run + 1 : 0;
                if (!copy) {
                    auto& high = High[(previous >> 4) & 15];
                    if (stream) {
                        const ui8 top = high.Symbol(*stream, byte >> 4);
                        byte = (top << 4) | Low[top].Symbol(*stream, byte & 15);
                    } else {
                        high.Update(byte >> 4);
                        Low[byte >> 4].Update(byte & 15);
                    }
                }
                if constexpr (TStream::Reading) {
                    bytes[i] = static_cast<char>(byte);
                }
                slot = tag | byte;
                previous = (previous << 8) | byte;
            }
        }
    };

    using TSmall = std::array<char, 32>;

public:
    static bool CanPack(size_t size)
    {
        return size >= 2 && size <= 32_KB;
    }

    void Write(TRangeWriter& out, std::string_view bytes)
    {
        if (IsSmall(bytes.size())) {
            auto small = Pad(bytes);
            if (Recent_.Reuse(out, small, 12)) {
                return;
            }
            Recent_.Remember(small);
        }
        if (CanPack(bytes.size())) {
            auto trial = out.Fork();
            auto flag = Packed_;
            flag.Symbol(trial, 1);
            GetModel().Transfer(&trial, bytes.data(), bytes.size());
            auto raw = out.Fork();
            auto plain = Packed_;
            plain.Symbol(raw, 0);
            if (trial.ShorterThan(raw, bytes.size())) {
                Packed_ = flag;
                out.Commit(trial);
                return;
            }
            Packed_ = plain;
            out.Commit(raw);
        }
        for (ui8 byte : bytes) {
            out.Bits(byte, 8);
        }
    }

    void Read(TRangeReader& in, TOutput& out, ui32 size)
    {
        if (IsSmall(size)) {
            TSmall small;
            if (Recent_.Reuse(in, small, 12)) {
                out.Append({small.data(), size});
                return;
            }
        }
        const bool packed = CanPack(size) && Packed_.Symbol(in);
        Require(packed || size <= in.BytesLeft());
        char* dst = out.Extend(size);
        if (packed) {
            GetModel().Transfer(&in, dst, size);
        } else {
            in.ReadBytes(dst, size);
            if (CanPack(size)) {
                GetModel().Transfer<TRangeWriter>(nullptr, dst, size);
            }
        }
        if (IsSmall(size)) {
            Recent_.Remember(Pad({dst, size}));
        }
    }

private:
    static bool IsSmall(size_t size)
    {
        return size >= 2 && size <= std::tuple_size_v<TSmall>;
    }

    static TSmall Pad(std::string_view bytes)
    {
        TSmall word{};
        std::memcpy(word.data(), bytes.data(), bytes.size());
        return word;
    }

    TByteModel& GetModel()
    {
        if (!Model_) {
            Model_.emplace();
        }
        return *Model_;
    }

    TRecent<TSmall, 16> Recent_{6, 4};
    TModel<2> Packed_{11, 3};
    std::optional<TByteModel> Model_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta::NDetail
