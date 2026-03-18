from __future__ import annotations

import getpass
import importlib.metadata
import logging
import os
import platform
import shutil
from netrc import NetrcParseError
from pathlib import Path
from typing import Any, Dict, Mapping, Optional
from urllib.parse import urlparse

import requests
import requests.cookies
from tinynetrc import Netrc
from typing_extensions import deprecated

from earthaccess.daac import DAACS
from earthaccess.exceptions import LoginAttemptFailure, LoginStrategyUnavailable
from earthaccess.system import PROD, System

try:
    user_agent = f"earthaccess v{importlib.metadata.version('earthaccess')}"
except importlib.metadata.PackageNotFoundError:
    user_agent = "earthaccess"


logger = logging.getLogger(__name__)


def netrc_path() -> Path:
    """Return the path of the `.netrc` file.

    The path may or may not exist.

    See [the `.netrc` file](https://www.gnu.org/software/inetutils/manual/html_node/The-_002enetrc-file.html).

    Returns:
        `Path` of the `NETRC` environment variable, if the value is non-empty;
        otherwise, the path of the platform-specific default location:
        `~/_netrc` on Windows systems, `~/.netrc` on non-Windows systems.
    """
    sys_netrc_name = "_netrc" if platform.system() == "Windows" else ".netrc"
    env_netrc = os.environ.get("NETRC")

    return Path(env_netrc) if env_netrc else Path.home() / sys_netrc_name


class BasicAuthResponseHook:
    def __init__(self, hostname: str, auth: tuple[str, str]) -> None:
        self.hostname = hostname
        self.auth = auth

    def __call__(self, r: requests.Response, **kwargs: Any) -> requests.Response:
        from http.cookiejar import CookieJar

        # If the response's URL is not for the EDL system we're authenticating
        # against, then simply return the response unchanged.  Otherwise, we'll
        # prepare a new request below with the user's EDL credentials.
        if urlparse(r.url).hostname != self.hostname:
            return r

        # Consume content and release the original connection to allow our new
        # request to reuse the same one.
        r.content
        r.close()

        prepared_request = r.request.copy()
        cookies: CookieJar = prepared_request._cookies  # type: ignore
        requests.cookies.extract_cookies_to_jar(cookies, r.request, r.raw)
        prepared_request.prepare_cookies(cookies)
        prepared_request.prepare_auth(self.auth)

        new_r = r.connection.send(prepared_request, **kwargs)
        new_r.history.append(r)
        new_r.request = prepared_request

        return new_r


class SessionWithHeaderRedirection(requests.Session):
    """Requests removes auth headers if the redirect happens outside the
    original req domain.
    """

    def __init__(self, edl_hostname: str, auth: tuple[str, str] | None = None) -> None:
        super().__init__()
        self.headers.update({"User-Agent": user_agent})

        if auth:
            hook = BasicAuthResponseHook(edl_hostname, auth)
            self.hooks["response"].append(hook)


class Auth(object):
    """Authentication class for operations that require Earthdata login (EDL)."""

    def __init__(self) -> None:
        """Initialize the Auth object."""
        self._username: Optional[str] = None
        self._password: Optional[str] = None
        self._token: Optional[str] = None
        self._session: Optional[requests.Session] = None
        self._system: System = PROD

    def login(self, strategy: str = 'netrc', persist: bool = False, system: Optional[System] = None) -> Any:
        """Authenticate with Earthdata login.

        Parameters:
            strategy:
                The authentication method.

                * **"interactive"**: Enter a username and password.
                * **"netrc"**: (default) Retrieve a username and password from ~/.netrc.
                * **"environment"**:
                    Retrieve either a username and password pair from the
                    `EARTHDATA_USERNAME` and `EARTHDATA_PASSWORD` environment variables,
                    or an Earthdata login token from the `EARTHDATA_TOKEN` environment
                    variable.
            persist: Will persist username and password credentials in a `.netrc` file.
            system: the EDL endpoint to log in to Earthdata, defaults to PROD

        Returns:
            An instance of Auth.

        Raises:
            LoginAttemptFailure: If the NASA Earthdata Login service rejects
                credentials.
        """
        if system is not None:
            self._set_earthdata_system(system)

        if strategy == "interactive":
            success = self._interactive(persist_credentials=persist)
        elif strategy == "netrc":
            success = self._netrc()
        elif strategy == "environment":
            success = self._environment()
        else:
            raise LoginStrategyUnavailable(f"Login strategy '{strategy}' is not supported.")

        if not success:
            raise LoginAttemptFailure(
                f"Login failed using strategy '{strategy}'. "
                "Please check your credentials and try again."
            )

        return self

    def _set_earthdata_system(self, system: System) -> None:
        """Set the Earthdata system to use for authentication."""
        self._system = system

    @deprecated('No replacement, as tokens are now refreshed automatically.')
    def refresh_tokens(self) -> bool:
        """Refresh CMR tokens.

        Tokens are used to do authenticated queries on CMR for restricted and early access datasets.
        This method renews the tokens to make sure we can query the collections allowed to our EDL user.
        """
        return True

    def get_s3_credentials(self, daac: Optional[str] = None, provider: Optional[str] = None, endpoint: Optional[str] = None) -> Dict[str, str]:
        """Gets AWS S3 credentials for a given NASA cloud provider.

        The easier way is to use the DAAC short name; provider is optional if we know it.

        Parameters:
            daac: The name of a NASA DAAC, e.g. NSIDC or PODAAC.
            provider: A valid cloud provider. Each DAAC has a provider code for their cloud distributions.
            endpoint: Getting the credentials directly from the S3Credentials URL.

        Returns:
            A Python dictionary with the temporary AWS S3 credentials.
        """
        if endpoint is None:
            endpoint = self._get_cloud_auth_url(daac_shortname=daac, provider=provider)

        if not endpoint:
            raise ValueError("Could not determine S3 credentials endpoint. Please provide a valid daac or provider.")

        session = self.get_session()
        response = session.get(endpoint)
        response.raise_for_status()
        return response.json()

    def get_session(self) -> requests.Session:
        """Returns a new request session instance.

        Returns:
            class Session instance with Auth and bearer token headers
        """
        auth: tuple[str, str] | None = None
        if self._username and self._password:
            auth = (self._username, self._password)

        session = SessionWithHeaderRedirection(self._system.hostname, auth)

        if self._token:
            session.headers.update({"Authorization": f"Bearer {self._token}"})

        return session

    def _interactive(self, persist_credentials: bool = False) -> bool:
        """Prompt for username and password interactively."""
        username = input("Earthdata username: ")
        password = getpass.getpass("Earthdata password: ")

        success = self._get_credentials(username, password, None)

        if success and persist_credentials:
            self._persist_user_credentials(username, password)

        return success

    def _netrc(self) -> bool:
        """Authenticate using .netrc file."""
        try:
            netrc_file = Netrc(netrc_path())
            if netrc_file:
                authenticators = netrc_file.authenticators(self._system.hostname)
                if authenticators:
                    username, _, password = authenticators
                    return self._get_credentials(username, password, None)
        except (NetrcParseError, FileNotFoundError):
            pass
        return False

    def _environment(self) -> bool:
        """Authenticate using environment variables."""
        username = os.environ.get("EARTHDATA_USERNAME")
        password = os.environ.get("EARTHDATA_PASSWORD")
        token = os.environ.get("EARTHDATA_TOKEN")

        if token:
            return self._get_credentials(None, None, token)
        elif username and password:
            return self._get_credentials(username, password, None)

        return False

    def _get_credentials(self, username: Optional[str], password: Optional[str], user_token: Optional[str]) -> bool:
        """Get and validate credentials."""
        if user_token:
            self._token = user_token
            return True

        if username and password:
            self._username = username
            self._password = password

            # Try to get a token
            response = self._find_or_create_token()
            if response.status_code == 200:
                return True

        return False

    def _find_or_create_token(self) -> requests.Response:
        """Find or create a token for the user."""
        url = f"{self._system.base_url}/api/users/tokens"
        session = self.get_session()
        token_data = {
            "client_id": "earthaccess",
            "user_id": self._username,
            "token_type": "Bearer"
        }
        response = session.post(url, json=token_data)
        if response.status_code == 200:
            tokens = response.json()
            if tokens and len(tokens) > 0:
                self._token = tokens[0].get("token_value")
        return response

    def _persist_user_credentials(self, username: str, password: str) -> bool:
        """Save credentials to .netrc file."""
        netrc_file = Netrc(netrc_path())
        netrc_file.authenticators[self._system.hostname] = (username, None, password)
        netrc_file.save()
        return True

    def _get_cloud_auth_url(self, daac_shortname: Optional[str] = '', provider: Optional[str] = '') -> str:
        """Get the cloud auth URL for a DAAC or provider."""
        if daac_shortname and daac_shortname in DAACS:
            return DAACS[daac_shortname].get("s3_credentials", "")
        return ""
