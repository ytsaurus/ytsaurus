#include "random_text.h"

namespace NYT::NTrigrep::NTesting {

////////////////////////////////////////////////////////////////////////////////

std::string PickPiece(const std::vector<std::string>& pieces, TNonNullPtr<std::mt19937> random)
{
    return pieces[(*random)() % pieces.size()];
}

std::string MakeRandomRegex(int depth, TNonNullPtr<std::mt19937> random)
{
    int choice = (*random)() % (depth > 3 ? 3 : 10);
    switch (choice) {
        case 0:
        case 1:
            return PickPiece({"a", "b", "k", "K", "s", "S", "x", "ab", "ka", "afka", "low", "\\.", "1"}, random);
        case 2:
            return PickPiece({"[Kk]", "[Ss]", "[ab]", "[kK]", "[a-c]", "[Kx]", "[sz]", "\\n", "[k\\n]", "."}, random);
        case 3:
        case 4: {
            std::string concatenation;
            for (int index = 0; index < choice - 1; ++index) {
                concatenation += MakeRandomRegex(depth + 1, random);
            }
            return concatenation;
        }
        case 5:
        case 7: {
            auto left = MakeRandomRegex(depth + 1, random);
            auto right = MakeRandomRegex(depth + 1, random);
            return (choice == 5 ? "(" : "(?:") + left + "|" + right + ")";
        }
        case 6:
            return "(" + MakeRandomRegex(depth + 1, random) + ")?";
        case 8:
            return "(?i:" + MakeRandomRegex(depth + 1, random) + ")";
        default: {
            auto anchor = PickPiece({"^", "$", "\\b", "\\A", "\\z", ""}, random);
            return anchor + MakeRandomRegex(depth + 1, random);
        }
    }
}

std::string MakeRandomText(int size, TNonNullPtr<std::mt19937> random)
{
    std::string text;
    while (std::ssize(text) < size) {
        text += PickPiece(
            {"a", "b", "k", "K", "s", "S", "x", "afka", "low", "\xE2\x84\xAA", "\xC5\xBF", "\n", " ", "1", ".", "A", "B"},
            random);
    }

    if ((*random)() % 2) {
        text += '\n';
    }

    return text;
}

std::string Repeat(std::string_view piece, int count)
{
    std::string result;
    for (int index = 0; index < count; ++index) {
        result += piece;
    }

    return result;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NTesting
