#include <yt/cpp/mapreduce/tests/yt_unittest_lib/yt_unittest_lib.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <yt/cpp/mapreduce/interface/errors.h>
#include <yt/cpp/mapreduce/interface/patchable_field.h>

using namespace NYT;
using namespace NYT::NTesting;

////////////////////////////////////////////////////////////////////////////////

TEST(TPatchableFieldTest, ReadsClusterNameFromCypress)
{
    auto config = MakeIntrusive<TConfig>();
    TTestFixture fixture(TCreateClientOptions().Config(config));
    auto client = fixture.GetClient();

    auto clusterName = client->Get("//sys/@cluster_name").AsString();
    EXPECT_EQ(config->ClusterName.Get(client), TMaybe<TString>(clusterName));
}

TEST(TPatchableFieldTest, SharedConfigFieldsKeepIndependentOverrides)
{
    struct TConfigWithFields
        : TConfig
    {
        explicit TConfigWithFields(const TYPath& path)
            : OptionalField(path, Nothing())
            , StringField(path, "fallback")
        { }

        TPatchableField<TMaybe<TString>> OptionalField;
        TPatchableField<TString> StringField;
    };

    TTestFixture fixture;
    auto path = fixture.GetWorkingDir() + "/@patchable_value";
    auto config = MakeIntrusive<TConfigWithFields>(path);
    auto options = TCreateClientOptions().Config(config);
    auto firstClient = fixture.CreateClient(options);
    auto secondClient = fixture.CreateClient(options);

    firstClient->Set(path, "initial");
    EXPECT_EQ(config->OptionalField.Get(firstClient), TMaybe<TString>("initial"));

    firstClient->Set(path, "updated");
    EXPECT_EQ(config->OptionalField.Get(secondClient), TMaybe<TString>("updated"));
    EXPECT_EQ(config->StringField.Get(firstClient), "initial");
    EXPECT_EQ(config->StringField.Get(secondClient), "updated");

    config->OptionalField.Set(TMaybe<TString>("override"));
    EXPECT_EQ(config->OptionalField.Get(firstClient), TMaybe<TString>("override"));
    EXPECT_EQ(config->OptionalField.Get(secondClient), TMaybe<TString>("override"));

    config->OptionalField.Set(Nothing());
    EXPECT_FALSE(config->OptionalField.Get(firstClient).Defined());
    EXPECT_FALSE(config->OptionalField.Get(secondClient).Defined());
    EXPECT_EQ(config->StringField.Get(firstClient), "initial");
    EXPECT_EQ(config->StringField.Get(secondClient), "updated");
}

TEST(TPatchableFieldTest, MissingCypressValueIsCached)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto path = fixture.GetWorkingDir() + "/@patchable_value";

    TPatchableField<TMaybe<TString>> emptyDefault(path, Nothing());
    TPatchableField<TMaybe<TString>> optionalDefault(path, TMaybe<TString>("fallback"));
    TPatchableField<TString> stringDefault(path, "fallback");

    EXPECT_FALSE(emptyDefault.Get(client).Defined());

    client->Set(path, "created");
    EXPECT_EQ(emptyDefault.Get(fixture.CreateClient()), TMaybe<TString>("created"));
    EXPECT_FALSE(emptyDefault.Get(client).Defined());
    EXPECT_EQ(optionalDefault.Get(client), TMaybe<TString>("fallback"));
    EXPECT_EQ(stringDefault.Get(client), "fallback");
}

TEST(TPatchableFieldTest, CypressValueTypes)
{
    TTestFixture fixture;
    auto client = fixture.GetClient();
    auto entityPath = fixture.GetWorkingDir() + "/@empty_value";
    auto numberPath = fixture.GetWorkingDir() + "/@number_value";
    client->Set(entityPath, TNode::CreateEntity());
    client->Set(numberPath, 42);

    TPatchableField<TMaybe<TString>> entityField(entityPath, TMaybe<TString>("fallback"));
    TPatchableField<TMaybe<TString>> optionalStringField(numberPath, Nothing());
    TPatchableField<TString> stringField(numberPath, "fallback");

    EXPECT_FALSE(entityField.Get(client).Defined());
    EXPECT_THROW(optionalStringField.Get(client), yexception);
    EXPECT_THROW(stringField.Get(client), yexception);
}

TEST(TPatchableFieldTest, CypressAccessErrorIsNotCached)
{
    TTestFixture fixture;
    auto writer = fixture.GetClient();
    const TString user = "patchable-field-reader";
    writer->Create("", NT_USER, TCreateOptions().Attributes(TNode()("name", user)));

    auto options = TCreateClientOptions()
        .ImpersonationUser(user)
        .UseCoreHttpClient(!UseDefaultHttpClient());
    auto proxy = TTestFixture::GetYtProxy();
    auto reader = UseRpcClient() ? CreateRpcClient(proxy, options) : CreateClient(proxy, options);
    ASSERT_EQ(reader->WhoAmI().Login, user);

    auto path = fixture.GetWorkingDir() + "/restricted_value";
    writer->Create(path, NT_DOCUMENT, TCreateOptions().Attributes(TNode()("inherit_acl", false)));
    writer->Set(path, "value");

    TPatchableField<TMaybe<TString>> field(path, Nothing());
    EXPECT_THROW(field.Get(reader), TErrorResponse);

    TPatchableField<TMaybe<TString>> optionalOverride(path, Nothing());
    TPatchableField<TString> stringOverride(path, "fallback");
    optionalOverride.Set(TMaybe<TString>("override"));
    stringOverride.Set("override");
    EXPECT_EQ(optionalOverride.Get(reader), TMaybe<TString>("override"));
    EXPECT_EQ(stringOverride.Get(reader), "override");

    auto allowRead = TNode()
        ("subjects", TNode().Add(user))
        ("permissions", TNode().Add("read"))
        ("action", "allow");
    writer->Set(path + "/@acl", TNode().Add(allowRead));

    EXPECT_EQ(field.Get(reader), TMaybe<TString>("value"));
}

TEST(TPatchableFieldTest, OptionalRemoteConfigValues)
{
    auto config = MakeIntrusive<TConfig>();
    TTestFixture fixture(TCreateClientOptions().Config(config));
    auto client = fixture.GetClient();
    auto configPath = fixture.GetWorkingDir() + "/client_config";
    auto profilePath = configPath + "/" + TPatchableField<TMaybe<TString>>::ConfigProfile;
    client->Create(configPath, NT_MAP);
    client->Create(profilePath, NT_DOCUMENT);
    client->Set(profilePath, TNode()
        ("cluster_name", "cluster")
        ("empty_name", TNode::CreateEntity())
        ("bad_name", 42));
    config->ConfigRemotePatchPath = configPath;

    TPatchableField<TMaybe<TString>> present("cluster_name", Nothing());
    TPatchableField<TMaybe<TString>> empty("empty_name", TMaybe<TString>("fallback"));
    TPatchableField<TMaybe<TString>> missing("missing_name", TMaybe<TString>("fallback"));
    TPatchableField<TMaybe<TString>> bad("bad_name", Nothing());

    EXPECT_EQ(present.Get(client), TMaybe<TString>("cluster"));
    EXPECT_FALSE(empty.Get(client).Defined());
    EXPECT_EQ(missing.Get(client), TMaybe<TString>("fallback"));
    EXPECT_THROW(bad.Get(client), yexception);
}

////////////////////////////////////////////////////////////////////////////////
