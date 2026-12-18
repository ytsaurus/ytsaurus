from yt_env_setup import YTEnvSetup, Restarter, MASTERS_SERVICE

from yt_commands import (
    add_member, authors, build_snapshot, commit_transaction, copy, create, create_user,
    exists, get, get_driver, link, lock, make_ace, move, raises_yt_error, remove, set,
    start_transaction,
)

import pytest


class TestUserLinks(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 0

    @authors("khlebnikov")
    def test_only_superusers_can_create(self):
        create_user("u")
        create_user("admin")
        add_member("admin", "superusers")
        set("//tmp/target", 1)
        set("//sys/users/u/@user_links", {"home": "//tmp/target"})

        with raises_yt_error("only superusers can create user links"):
            create("user_link", "//tmp/forbidden", attributes={"user_links": "home", "target_path": "//tmp/fallback"}, authenticated_user="u")
        assert not exists("//tmp/forbidden&")

        create("map_node", "//tmp/tree")
        create("user_link", "//tmp/tree/home", attributes={"user_links": "home", "target_path": "//tmp/fallback"}, authenticated_user="admin")
        assert get("//tmp/tree/home", authenticated_user="u") == 1

        for source in ("//tmp/tree/home&", "//tmp/tree"):
            with raises_yt_error("only superusers can create user links"):
                copy(source, "//tmp/forbidden", authenticated_user="u")
            assert not exists("//tmp/forbidden&")
        copy("//tmp/tree/home&", "//tmp/copy", authenticated_user="admin")
        assert get("//tmp/copy&/@user_links") == "home"
        assert get("//tmp/copy&/@target_path") == "//tmp/fallback"
        assert get("//tmp/copy", authenticated_user="u") == 1

    @authors("khlebnikov")
    def test_resolution(self):
        for user in ("alice", "bob"):
            create_user(user)
            create("map_node", f"//tmp/{user}")
            set(f"//tmp/{user}/value", user)
            set(f"//sys/users/{user}/@user_links", {"home": f"//tmp/{user}"})

        node_id = create("user_link", "//tmp/alias", attributes={"user_links": "home", "target_path": "//tmp/fallback"})
        assert get("//tmp/alias&/@type") == "user_link"
        assert get("//tmp/alias&/@user_links") == "home"
        assert get("//tmp/alias&/@key") == "alias"
        assert get("//tmp/alias&/@target_path") == "//tmp/fallback"

        # Alternating identities must never reuse another user's target.
        for user in ("alice", "bob", "alice", "bob"):
            for path in ("//tmp/alias", f"#{node_id}"):
                assert get(path + "/value", authenticated_user=user) == user
                assert get(path + "&/@user_links", authenticated_user=user) == "home"
                assert get(path + "&/@target_path", authenticated_user=user) == "//tmp/fallback"
                assert not get(path + "&/@broken", authenticated_user=user)
                assert not get(path + "&/@resolve_cached")

        set("//sys/users/alice/@user_links/home", "//tmp/bob")
        assert get("//tmp/alias/value", authenticated_user="alice") == "bob"

    @authors("khlebnikov")
    def test_fallback(self):
        create_user("u")
        create("map_node", "//tmp/fallback")
        set("//tmp/fallback/value", "fallback")
        create("map_node", "//tmp/personal")
        set("//tmp/personal/value", "personal")
        create("user_link", "//tmp/home", attributes={"user_links": "home", "target_path": "//tmp/fallback"})
        assert exists("//tmp/home&", authenticated_user="u")
        assert get("//tmp/home/value", authenticated_user="u") == "fallback"
        assert not get("//tmp/home&/@broken", authenticated_user="u")

        for links in ({}, {"other": "//tmp/personal"}, {"//tmp/fallback": "//tmp/personal"}, {"home": ""}):
            set("//sys/users/u/@user_links", links)
            assert exists("//tmp/home", authenticated_user="u")
            assert get("//tmp/home/value", authenticated_user="u") == "fallback"
            assert not get("//tmp/home&/@broken", authenticated_user="u")

        set("//sys/users/u/@user_links/home", "//tmp/personal")
        assert get("//tmp/home/value", authenticated_user="u") == "personal"
        remove("//sys/users/u/@user_links/home")
        assert get("//tmp/home/value", authenticated_user="u") == "fallback"
        remove("//sys/users/u/@user_links")
        assert get("//tmp/home/value", authenticated_user="u") == "fallback"

        # A nonempty override is used even if its target does not exist.
        set("//sys/users/u/@user_links", {"home": "//tmp/missing"})
        assert not exists("//tmp/home", authenticated_user="u")
        assert not exists("//tmp/home/value", authenticated_user="u")
        assert get("//tmp/home&/@broken", authenticated_user="u")
        with raises_yt_error():
            get("//tmp/home", authenticated_user="u")

        remove("//sys/users/u/@user_links")
        remove("//tmp/fallback")
        assert not exists("//tmp/home", authenticated_user="u")
        assert get("//tmp/home&/@broken", authenticated_user="u")

    @authors("khlebnikov")
    def test_user_links_map(self):
        create_user("u")
        assert get("//sys/users/u/@user_links") == {}
        set("//tmp/fallback", "fallback")
        set("//tmp/target", "personal")
        create("user_link", "//tmp/home", attributes={"user_links": "home", "target_path": "//tmp/fallback"})
        set("//sys/users/u/@user_links", {"home": "//tmp/target"})
        for links in ([], {"home": 42}, {"home": []}):
            with raises_yt_error():
                set("//sys/users/u/@user_links", links)
            assert get("//sys/users/u/@user_links") == {"home": "//tmp/target"}
            assert get("//tmp/home", authenticated_user="u") == "personal"
        with raises_yt_error():
            set("//sys/users/u/@user_links/home", 42)
        assert get("//sys/users/u/@user_links/home") == "//tmp/target"

        remove("//sys/users/u/@user_links")
        assert get("//sys/users/u/@user_links") == {}
        assert get("//tmp/home", authenticated_user="u") == "fallback"

    @authors("khlebnikov")
    def test_selector_with_special_characters(self):
        create_user("u")
        set("//tmp/target", "personal")
        set("//tmp/fallback", "fallback")
        set("//sys/users/u/@user_links", {"home/alias": "//tmp/target"})
        node_id = create("user_link", "//tmp/alias", attributes={"user_links": "home/alias", "target_path": "//tmp/fallback"})
        assert get("//tmp/alias&/@user_links") == "home/alias"
        assert get("//tmp/alias", authenticated_user="u") == "personal"
        assert get(f"#{node_id}", authenticated_user="u") == "personal"
        assert get("//tmp/alias") == "fallback"

    @authors("khlebnikov")
    def test_user_links_attribute(self):
        with raises_yt_error():
            create("user_link", "//tmp/home", attributes={"target_path": "//tmp/fallback"})
        with raises_yt_error("User link selector must not be empty"):
            create("user_link", "//tmp/home", attributes={"user_links": "", "target_path": "//tmp/fallback"})

        create("user_link", "//tmp/home", attributes={"user_links": "home", "target_path": "//tmp/fallback"})
        assert get("//tmp/home&/@user_links") == "home"
        with raises_yt_error():
            set("//tmp/home&/@user_links", "other")
        with raises_yt_error():
            remove("//tmp/home&/@user_links")

    @authors("khlebnikov")
    def test_target_path_attribute(self):
        with raises_yt_error():
            create("user_link", "//tmp/home", attributes={"user_links": "home"})
        with raises_yt_error("User link target path must not be empty"):
            create("user_link", "//tmp/home", attributes={"user_links": "home", "target_path": ""})

        create("user_link", "//tmp/home", attributes={"user_links": "home", "target_path": "//tmp/fallback"})
        with raises_yt_error():
            set("//tmp/home&/@target_path", "other")
        with raises_yt_error():
            remove("//tmp/home&/@target_path")

    @authors("khlebnikov")
    def test_writes_and_permissions(self):
        for user in ("alice", "bob"):
            create_user(user)
            create("map_node", f"//tmp/{user}", attributes={
                "inherit_acl": False,
                "acl": [make_ace("allow", user, ["read", "write", "create", "remove"])],
            })
            set(f"//sys/users/{user}/@user_links", {"home": f"//tmp/{user}"})

        create("user_link", "//tmp/home", attributes={"user_links": "home", "target_path": "//tmp/fallback"})
        for user in ("alice", "bob"):
            set("//tmp/home/value", user, authenticated_user=user)
            assert get(f"//tmp/{user}/value") == user

        set("//sys/users/alice/@user_links/home", "//tmp/bob")
        with raises_yt_error("Access denied"):
            get("//tmp/home/value", authenticated_user="alice")
        with raises_yt_error("Access denied"):
            set("//tmp/home/value", "alice", authenticated_user="alice")

    @authors("khlebnikov")
    def test_copy_move_remove_and_transactions(self):
        create_user("u")
        for name in ("home", "copy", "moved"):
            create("map_node", f"//tmp/{name}_target")
            set(f"//tmp/{name}_target/value", name)
        set("//sys/users/u/@user_links", {name: f"//tmp/{name}_target" for name in ("home", "copy", "moved")})
        tx = start_transaction()
        create("user_link", "//tmp/home", attributes={"user_links": "home", "target_path": "//tmp/fallback"}, tx=tx)
        assert get("//tmp/home&/@target_path", tx=tx) == "//tmp/fallback"
        assert get("//tmp/home&/@user_links", tx=tx) == "home"
        assert get("//tmp/home/value", tx=tx, authenticated_user="u") == "home"
        commit_transaction(tx)

        tx = start_transaction()
        lock("//tmp/home&", mode="snapshot", tx=tx)
        copy("//tmp/home&", "//tmp/copy", tx=tx)
        assert get("//tmp/copy&/@target_path", tx=tx) == "//tmp/fallback"
        assert get("//tmp/copy&/@user_links", tx=tx) == "home"
        assert get("//tmp/copy/value", tx=tx, authenticated_user="u") == "home"
        commit_transaction(tx)
        move("//tmp/copy&", "//tmp/moved")
        assert get("//tmp/moved&/@target_path") == "//tmp/fallback"
        assert get("//tmp/moved&/@key") == "moved"
        assert get("//tmp/moved&/@user_links") == "home"
        assert get("//tmp/moved/value", authenticated_user="u") == "home"
        assert get("//tmp/home/value", authenticated_user="u") == "home"

        remove("//tmp/home")
        assert not exists("//tmp/home&")
        assert exists("//tmp/home_target")

    @authors("khlebnikov")
    def test_ordinary_links_and_broken_attribute(self):
        create_user("u")
        set("//tmp/target", 1)
        set("//sys/users/u/@user_links", {"home": "//tmp/target"})
        create("user_link", "//tmp/home", attributes={"user_links": "home", "target_path": "//tmp/fallback"})
        # Root has no mapping; creating an ordinary link must still succeed.
        link("//tmp/home", "//tmp/indirect", force=True)
        assert get("//tmp/indirect", authenticated_user="u") == 1
        assert not get("//tmp/indirect&/@broken", authenticated_user="u")
        assert get("//tmp/indirect&/@broken")

    @authors("khlebnikov")
    @pytest.mark.parametrize("indirect", [False, True])
    def test_cycles(self, indirect):
        create_user("u")
        create("user_link", "//tmp/home", attributes={"user_links": "home", "target_path": "//tmp/fallback"})
        if indirect:
            link("//tmp/home", "//tmp/indirect", force=True)
        set("//sys/users/u/@user_links", {"home": "//tmp/indirect" if indirect else "//tmp/home"})
        with raises_yt_error("depth"):
            get("//tmp/home", authenticated_user="u")
        assert get("//tmp/home&/@broken", authenticated_user="u")

    @authors("khlebnikov")
    @pytest.mark.parametrize("indirect", [False, True])
    def test_fallback_cycle(self, indirect):
        if indirect:
            create("link", "//tmp/indirect", attributes={"target_path": "//tmp/home"})
        target_path = "//tmp/indirect" if indirect else "//tmp/home"
        with raises_yt_error("Failed to create link: link is cyclic"):
            create("user_link", "//tmp/home", attributes={"user_links": "home", "target_path": target_path})
        assert not exists("//tmp/home&")

    @authors("khlebnikov")
    def test_cached_responses_are_per_user(self):
        for user in ("alice", "bob"):
            create_user(user)
            set(f"//tmp/{user}", user)
            set(f"//sys/users/{user}/@user_links", {"home": f"//tmp/{user}"})
        create("user_link", "//tmp/home", attributes={"user_links": "home", "target_path": "//tmp/fallback"})
        for user in ("alice", "bob", "alice", "bob"):
            assert get("//tmp/home", authenticated_user=user, read_from="cache") == user

    @authors("khlebnikov")
    def test_snapshot(self):
        create_user("u")
        set("//tmp/target", 1)
        set("//sys/users/u/@user_links", {"home": "//tmp/target"})
        create("user_link", "//tmp/home", attributes={"user_links": "home", "target_path": "//tmp/fallback"})
        build_snapshot(cell_id=get("//sys/@cell_id"), set_read_only=False)
        with Restarter(self.Env, MASTERS_SERVICE):
            pass
        assert get("//sys/users/u/@user_links") == {"home": "//tmp/target"}
        assert get("//tmp/home&/@user_links") == "home"
        assert get("//tmp/home&/@target_path") == "//tmp/fallback"
        assert get("//tmp/home", authenticated_user="u") == 1


class TestUserLinksMulticell(YTEnvSetup):
    ENABLE_MULTIDAEMON = True
    NUM_MASTERS = 1
    NUM_NODES = 0
    NUM_SECONDARY_MASTER_CELLS = 2

    MASTER_CELL_DESCRIPTORS = {
        "11": {"roles": ["cypress_node_host"]},
        "12": {"roles": ["cypress_node_host"]},
    }

    @authors("khlebnikov")
    def test_cross_cell_copy_requires_superuser(self):
        create_user("u")
        create_user("admin")
        add_member("admin", "superusers")
        create("portal_entrance", "//tmp/p", attributes={"exit_cell_tag": 11})
        create("map_node", "//tmp/tree")
        create("user_link", "//tmp/tree/alias", attributes={"user_links": "home", "target_path": "//tmp/fallback"})
        for source, destination in (("//tmp/tree", "//tmp/p/copy"), ("//tmp/p/copy", "//tmp/copy")):
            with raises_yt_error("only superusers can create user links"):
                copy(source, destination, authenticated_user="u")
            assert not exists(destination + "&")
            copy(source, destination, authenticated_user="admin")
            assert get(destination + "/alias&/@user_links") == "home"
            assert get(destination + "/alias&/@target_path") == "//tmp/fallback"

    @authors("khlebnikov")
    @pytest.mark.parametrize("link_in_portal", [False, True])
    @pytest.mark.parametrize("target_by_id", [False, True])
    def test_resolve_cache_isolation(self, link_in_portal, target_by_id):
        set("//sys/@config/cypress_manager/enable_cross_cell_links", True)
        targets = {}
        for user, cell_tag in (("alice", 11), ("bob", 12)):
            create_user(user)
            path = f"//tmp/{user}"
            node_id = create("portal_entrance", path, attributes={"exit_cell_tag": cell_tag})
            set(path + "/value", user)
            # The exit's ID is on the cell that actually hosts the target.
            targets[user] = "#" + get(path + "/@id") if target_by_id else path
            assert node_id != get(path + "/@id")
            set(f"//sys/users/{user}/@user_links", {"home": targets[user]})
            for cell_index in (1, 2):
                assert get(f"//sys/users/{user}/@user_links", driver=get_driver(cell_index)) == {"home": targets[user]}

        path = "//tmp/alice/alias" if link_in_portal else "//tmp/alias"
        node_id = create("user_link", path, attributes={"user_links": "home", "target_path": targets["alice"]})
        assert get(path + "&/@user_links") == "home"
        link(path, "//tmp/indirect", force=True)
        for alias in (path, "//tmp/indirect", f"#{node_id}"):
            assert get(alias + "/value") == "alice"
        assert not get(path + "&/@resolve_cached")
        for user in ("alice", "bob", "alice", "bob"):
            for alias in (path, "//tmp/indirect", f"#{node_id}"):
                assert get(alias + "/value", authenticated_user=user) == user
            assert not get(path + "&/@resolve_cached")

        set("//sys/users/alice/@user_links/home", targets["bob"])
        set("//sys/users/bob/@user_links/home", targets["alice"])
        for user, expected in (("alice", "bob"), ("bob", "alice")):
            assert get(path + "/value", authenticated_user=user) == expected
            set(path + "/new", user, authenticated_user=user)
            assert get(f"//tmp/{expected}/new") == user
        assert not get(path + "&/@resolve_cached")

        remove("//sys/users/bob/@user_links/home")
        assert get(path + "/value", authenticated_user="bob") == "alice"
        assert not get(path + "&/@resolve_cached")
