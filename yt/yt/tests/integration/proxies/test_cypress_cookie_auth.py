from yt_env_setup import YTEnvSetup, Restarter, HTTP_PROXIES_SERVICE
from yt_commands import (
    authors, get, create_user, exists,
    print_debug, remove, set, set_user_password, wait,
)

from yt.common import datetime_to_string

import dateutil
import datetime
import requests
import time
import pytest

from requests.auth import HTTPBasicAuth


##################################################################


class TestCypressCookieAuth(YTEnvSetup):
    NUM_MASTERS = 1

    ENABLE_HTTP_PROXY = True
    NUM_HTTP_PROXIES = 1

    DELTA_HTTP_PROXY_CONFIG = {
        "auth": {
            "enable_authentication": True,
            "cypress_cookie_manager": {
                "cookie_generator": {
                    "cookie_expiration_timeout": "2m",
                    "cookie_renewal_period": "1m",
                },
                "cookie_store": {
                    "full_fetch_period": 200,
                },
                "cookie_authenticator": {
                    "cache": {
                        "cache_ttl": 100,
                        "optimistic_cache_ttl": 100,
                        "error_ttl": 100,
                    },
                },
            },
        },
    }

    ENABLE_MULTIDAEMON = False  # There are component restarts.

    def teardown_method(self, method):
        super().teardown_method(method)
        remove("//sys/cypress_cookies/*")

    def _get_proxy_address(self):
        return "http://" + self.Env.get_proxy_address()

    def _check_login_page(self, rsp, check_generic_msg=False):
        assert rsp.status_code == 401
        print_debug(rsp.content)
        assert rsp.headers["WWW-Authenticate"] == "Basic"
        if check_generic_msg:
            assert rsp.json()["message"] == "Incorrect login or password"

    def _try_login(self, user, password):
        auth = HTTPBasicAuth(user, password)
        return requests.get(self._get_proxy_address() + "/login", auth=auth)

    def _login(self, user, password):
        rsp = self._try_login(user, password)
        return rsp.cookies["YTCypressCookie"]

    def _set_cookie_expiration(self, cookie, expires_at):
        path = f"//sys/cypress_cookies/{cookie}"
        timestamp = datetime_to_string(expires_at)
        set(f"{path}/@expiration_time", timestamp)
        set(f"{path}/expires_at", timestamp)

    def _make_request(self, cookie=None):
        cookies = {}
        if cookie:
            cookies = {"YTCypressCookie": cookie}
        return requests.get(
            self._get_proxy_address() + "/api/v4/get?path=//@",
            cookies=cookies)

    def _check_allow(self, cookie=None):
        rsp = self._make_request(cookie)
        rsp.raise_for_status()

    def _check_deny(self, cookie=None):
        rsp = self._make_request(cookie)
        assert rsp.status_code == 401
        assert "YTCypressCookie" not in rsp.cookies

    @authors("ermolovd")
    def test_login_401(self):
        def check(path_suffix):
            rsp = requests.get(self._get_proxy_address() + path_suffix)
            self._check_login_page(rsp)

        check("/login")
        check("/login/")
        check("/login/foo?bar=a&baz=b")

    @authors("ermolovd")
    def test_cookie_in_cypress(self):
        create_user("u")
        set_user_password("u", "1234")
        password_revision = get("//sys/users/u/@password_revision")

        requested_at = datetime.datetime.now(datetime.timezone.utc)
        cookie = self._login("u", "1234")
        assert get(f"//sys/cypress_cookies/{cookie}/value") == cookie
        assert get(f"//sys/cypress_cookies/{cookie}/user") == "u"
        assert get(f"//sys/cypress_cookies/{cookie}/password_revision") == password_revision
        expiration_time = dateutil.parser.parse(get(f"//sys/cypress_cookies/{cookie}/@expiration_time"))
        expected_expiration = requested_at + datetime.timedelta(minutes=2)
        assert abs(expiration_time - expected_expiration) <= datetime.timedelta(seconds=10)

    @authors("ermolovd")
    def test_cookie_format(self):
        create_user("u")
        set_user_password("u", "u")
        rsp = self._try_login("u", "u")
        header = rsp.headers["Set-Cookie"]
        cookie, expire, secure, http_only, path = header.split(';')

        assert cookie.startswith("YTCypressCookie=")
        cookie = cookie[len("YTCypressCookie="):]
        assert exists(f"//sys/cypress_cookies/{cookie}")

        assert expire.startswith(" Expires=")
        expire_time = dateutil.parser.parse(expire[len(" Expires="):])
        expiration_time = dateutil.parser.parse(get(f"//sys/cypress_cookies/{cookie}/@expiration_time"))
        assert expire_time == expiration_time.replace(microsecond=0)

        assert secure == " Secure"
        assert http_only == " HttpOnly"
        assert path == " Path=/"

    @authors("ermolovd")
    def test_login_failed(self):
        # No such user.
        self._check_login_page(self._try_login("v", "1234"), True)

        create_user("u")
        # User has no password set.
        self._check_login_page(self._try_login("u", ""), True)

        set_user_password("u", "1234")
        # Invalid password.
        self._check_login_page(self._try_login("u", "123"), True)

    @authors("ermolovd")
    def test_weird_password(self):
        PASSWORD = "  :  -_-"

        create_user("u")
        set_user_password("u", PASSWORD)
        self._login("u", PASSWORD)

    @pytest.mark.skip(reason="Unstable")
    @authors("ermolovd")
    def test_request_with_cookie(self):
        create_user("u")
        set_user_password("u", "1234")
        cookie = self._login("u", "1234")
        rsp = self._make_request(cookie)
        rsp.raise_for_status()

    @pytest.mark.skip(reason="Unstable")
    @authors("ermolovd")
    def test_request_with_invalid_cookie(self):
        # No cookie.
        self._check_deny()

        # Non-existent cookie.
        self._check_deny("ABCDDCBA")

        # Password changed.
        create_user("u")
        set_user_password("u", "1234")
        cookie = self._login("u", "1234")
        self._check_allow(cookie)
        set_user_password("u", "1235")
        # Create another cookie that should not be used for rotation on failure.
        self._login("u", "1235")
        time.sleep(0.5)
        self._check_deny(cookie)

        # Cookie expired.
        cookie = self._login("u", "1235")
        self._check_allow(cookie)
        # Create another cookie that should not be used for rotation on failure.
        self._login("u", "1235")
        # Keep the Cypress node alive so the authenticator checks the expired timestamp.
        expired_at = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(seconds=1)
        set(f"//sys/cypress_cookies/{cookie}/expires_at", datetime_to_string(expired_at))
        wait(lambda: self._make_request(cookie).status_code == 401)
        self._check_deny(cookie)

    @authors("ermolovd")
    def test_cookie_rotation(self):
        create_user("u")
        set_user_password("u", "1234")
        cookie1 = self._login("u", "1234")

        expires_at = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=45)
        self._set_cookie_expiration(cookie1, expires_at)
        cookie2 = None

        def try_rotation():
            nonlocal cookie2
            rsp = self._make_request(cookie1)
            rsp.raise_for_status()
            cookie2 = rsp.cookies.get("YTCypressCookie")
            return cookie2 is not None

        wait(try_rotation)
        assert cookie2 != cookie1

        assert \
            dateutil.parser.parse(get(f"//sys/cypress_cookies/{cookie2}/expires_at")) > \
            dateutil.parser.parse(get(f"//sys/cypress_cookies/{cookie1}/expires_at"))

        # Both cookies are still valid.
        self._check_allow(cookie1)
        self._check_allow(cookie2)

    @authors("ermolovd")
    def test_periodic_cookie_fetch(self):
        create_user("u")
        set_user_password("u", "1234")
        cookie1 = self._login("u", "1234")
        cookie2 = self._login("u", "1234")
        assert cookie1 != cookie2

        with Restarter(self.Env, HTTP_PROXIES_SERVICE):
            now = datetime.datetime.now(datetime.timezone.utc)
            self._set_cookie_expiration(cookie1, now + datetime.timedelta(seconds=45))
            # Keep cookie2 newer than any cookie issued before the first full fetch.
            self._set_cookie_expiration(cookie2, now + datetime.timedelta(minutes=3))

        def returns_cookie2():
            rsp = self._make_request(cookie1)
            return rsp.status_code == 200 and rsp.cookies.get("YTCypressCookie") == cookie2

        wait(returns_cookie2)
