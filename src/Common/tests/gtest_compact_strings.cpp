#include <string>
#include <vector>

#include <gtest/gtest.h>

#include <Common/CompactStrings.h>

using namespace RK;

TEST(Common, CompactStringsToStrings)
{
    {
        CompactStrings empty;
        EXPECT_TRUE(empty.toStrings().empty());
    }

    {
        CompactStrings one;
        one.push_back("a");
        EXPECT_EQ(one.toStrings(), Strings{"a"});
    }

    {
        CompactStrings strings;
        const Strings expected{"first", "", "duplicate", "duplicate", "last"};
        for (const String & value : expected)
            strings.push_back(value);

        EXPECT_EQ(strings.toStrings(), expected);
        ASSERT_EQ(strings.size(), expected.size());
        for (size_t i = 0; i < expected.size(); ++i)
        {
            EXPECT_EQ(strings.getString(i), expected[i]);
            EXPECT_EQ(std::string(strings[i].data, strings[i].size), expected[i]);
        }

        Strings iterated;
        for (StringRef value : strings)
            iterated.push_back(value.toString());
        EXPECT_EQ(iterated, expected);
    }
}
