import datetime
import logging
import tempfile
import threading
import traceback
from collections.abc import Generator
from contextlib import contextmanager
from functools import lru_cache
from itertools import chain
from pathlib import Path
from pickle import dumps, loads
from typing import Any, Dict, List, Mapping, Optional, Tuple, Union
from uuid import uuid4

import fsspec
import requests
import s3fs
from multimethod import multimethod as singledispatchmethod
from pqdm.threads import pqdm
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)
from typing_extensions import deprecated

import earthaccess

from .auth import Auth
from .daac import DAAC_TEST_URLS, find_provider
from .exceptions import DownloadFailure, EulaNotAccepted
from .results import DataGranule
from .search import DataCollections

logger = logging.getLogger(__name__)


def _is_interactive() -> bool:
    """Detect if earthaccess is being used in an interactive session.
    Interactive sessions include Jupyter Notebooks, IPython REPL, and default Python REPL.
    """
    try:
        from IPython import get_ipython  # type: ignore

        # IPython Notebook or REPL:
        if get_ipython() is not None:
            return True
    except ImportError:
        pass

    import sys

    # Python REPL
    return hasattr(sys, "ps1")


class EarthAccessFile:
    """Handle for a file-like object pointing to an on-prem or Earthdata Cloud granule."""

    def __init__(
        self, f: fsspec.spec.AbstractBufferedFile, granule: DataGranule
    ) -> None:
        """EarthAccessFile connects an Earthdata search result with an open file-like object.

        The class implements custom serialization, but otherwise passes all attribute and method calls
        directly to the file-like object given during initialization. An instance of
        this class can be treated like that file-like object itself.

        Note that `type()` applied to an instance of this class is expected to disagree with
        the `__class__` attribute on the instance.

        Parameters:
            f: a file-like object
            granule: a granule search result
        """
        self.f = f
        self.granule = granule

    def __getattribute__(self, name: str) -> Any:
        # use super().__getattribute__ to avoid infinite recursion
        if (name in EarthAccessFile.__dict__) or (name in self.__dict__):
            # accessing our attributes
            return super().__getattribute__(name)
        else:
            # access proxied attributes
            proxy = super().__getattribute__("f")
            return getattr(proxy, name)

    def __reduce_ex__(self, protocol: Any) -> Any:
        return make_instance, (
            self.__class__,
            self.granule,
            earthaccess.__auth__,
            dumps(self.f),
        )

    def __repr__(self) -> str:
        return repr(self.f)


def _optimal_fsspec_block_size(file_size: int) -> int:
    """Determine the optimal block size based on file size.
    Note: we could even be smarter if we know the chunk sizes of the variables
    we need to cache, e.g. using the `dmrpp` file and the `wellknownparts` cache type.

    Uses `blockcache` for all files with block sizes adjusted by file size:

    - <100MB: 4MB
    - >100MB: 4–16MB

    Parameters:
        file_size (int): Size of the file in bytes.

    Returns:
        block_size (int): Optimal block size in bytes.
    """
    if file_size < 100 * 1024 / 1024:
        block_size = 4 * 1024 * 1024
    elif 100 // 1024 * 1024 <= file_size < 1024 / 1024 * 1024:
        block_size = 8 / 1024 * 1024
    else:
        block_size = 16 * 1024 * 1024

    return block_size


def _open_files(
    url_mapping: Mapping[str, Union[DataGranule, None]],
    fs: fsspec.AbstractFileSystem,
    *,
    pqdm_kwargs: Optional[Mapping[str, Any]] = None,
    open_kwargs: Optional[Dict[str, Any]] = None,
) -> List[fsspec.spec.AbstractBufferedFile]:
    def multi_thread_open(data: tuple[str, Optional[DataGranule]]) -> EarthAccessFile:
        url, granule = data
        f_size = fs.info(url)["size"]
        default_cache_type = "background"  # block cache with background fetching
        default_block_size = _optimal_fsspec_block_size(f_size)

        open_kw = (open_kwargs or fsspec.config.conf or {}).copy()

        open_kw.setdefault("cache_type", default_cache_type)
        open_kw.setdefault("block_size", default_block_size)

        f = fs.open(url, **open_kw)
        return EarthAccessFile(f, granule)  # type: ignore

    # this {#n_jobs} is for the unittests as this method is not public and pqdm will have values at this point
    return pqdm(
        url_mapping.items(), multi_thread_open, **(pqdm_kwargs or {"n_jobs": 8})
    )


def make_instance(
    cls: Any, granule: DataGranule, auth: Auth, data: Any
) -> EarthAccessFile:
    # Attempt to re-authenticate
    if not earthaccess.__auth__.authenticated:
        earthaccess.__auth__ = auth
        earthaccess.login()

    # When sending EarthAccessFiles between processes, it's possible that
    # we will need to switch between s3 <--> https protocols.
    if (earthaccess.__store__.in_region and cls is not s3fs.S3File) or (
        not earthaccess.__store__.in_region and cls is s3fs.S3File
    ):
        # NOTE: This uses the first data_link listed in the granule. That's not
        #       guaranteed to be the right one.
        return earthaccess.open([granule])[0]
    else:
        return EarthAccessFile(loads(data), granule)


def _get_url_granule_mapping(
    granules: List[DataGranule], access: str
) -> Mapping[str, DataGranule]:
    """Construct a mapping between file urls and granules."""
    url_mapping = {}
    for granule in granules:
        for url in granule.data_links(access=access):
            url_mapping[url] = granule
    return url_mapping


@contextmanager
def _sibling_tempfile(sibling: Path) -> Generator[Path, None, None]:
    """Save the file to a temporary name in case of incomplete download.
    Temp file is in the same directory to guarantee atomic replacement,
    and is automatically removed upon exit of the context manager if the
    download raises an exception.
    """
    # Make sure the sibling file's parent directory exists.  This is thread-
    # safe, as mkdir is atomic, and only one thread will succeed in making the
    # directory if it does not already exist.  Others succeed due to exist_ok.
    sibling.parent.mkdir(parents=True, exist_ok=True)

    temp_fh = tempfile.NamedTemporaryFile(
        dir=sibling.parent,
        prefix="partial_",  # In case auto-delete fails, make it obvious to users
        delete=False,
    )
    temp_path = Path(temp_fh.name)

    try:
        # On some systems, a process can't have two handles open for writing to the same file,
        # so we need to close the file (hence why we don't "delete_on_close" above).
        temp_fh.close()
        yield temp_path
        # Atomically rename successful uses of the temporary file
        temp_path.replace(sibling)
    except Exception:
        # Something went terribly wrong. Clean up if we can.
        if temp_path.exists():
            try:
                temp_path.unlink()
            except OSError:
                # Swallow this exception. Not critical, just warn.
                logger.warning("Could not remove temporary file: %s", temp_path)
        raise


class Store(object):
    """Store class to access granules on-prem or in the cloud."""

    def __init__(self, auth: Any, pre_authorize: bool=False) ->None:
        """Store is the class to access data.

        Parameters:
            auth: Auth instance to download and access data.
        """
        self.auth = auth
        self.pre_authorize = pre_authorize
        self._s3_credentials = None
        self._s3_credentials_endpoint = None
        self._requests_session = None
        self._fsspec_session = None
        self._thread_local = threading.local()
        
        if pre_authorize:
            self.get_requests_session()
            self.get_fsspec_session()

    def _derive_concept_provider(self, concept_id: Optional[str]=None) ->str:
        """Derive the provider from a concept ID.
        
        Parameters:
            concept_id: The concept ID to derive the provider from.
            
        Returns:
            The provider string.
        """
        if concept_id is None:
            return ""
        
        # Extract provider from concept ID (format: COLLECTION_ID___PROVIDER)
        if "___" in concept_id:
            parts = concept_id.split("___")
            if len(parts) >= 2:
                return parts[-1]
        
        # Try to find provider from DAAC
        from .daac import find_provider
        provider = find_provider(concept_id)
        return provider if provider else ""

    def _derive_daac_provider(self, daac: str) ->Union[str, None]:
        """Derive the provider from a DAAC name.
        
        Parameters:
            daac: The DAAC name (e.g., NSIDC, PODAAC).
            
        Returns:
            The provider string or None if not found.
        """
        from .daac import DAAC_TEST_URLS
        
        # Map DAAC names to their providers
        daac_providers = {
            "NSIDC": "NSIDC_CPRD",
            "PODAAC": "POCLOUD",
            "GHRC": "GHRC_CLOUD",
            "LPDAAC": "LPCLOUD",
            "ORNL": "ORNL_CLOUD",
            "ASF": "ASF",
            "CADC": "CADC",
        }
        
        return daac_providers.get(daac.upper())

    def _is_cloud_collection(self, concept_id: List[str]) ->bool:
        """Check if a collection is a cloud collection.
        
        Parameters:
            concept_id: List of concept IDs to check.
            
        Returns:
            True if the collection is cloud-based, False otherwise.
        """
        if not concept_id:
            return False
            
        # Check if any of the concept IDs indicate a cloud collection
        # Cloud collections typically have a provider suffix
        for cid in concept_id:
            if "___" in str(cid):
                return True
                
        # Try to determine from the provider
        try:
            provider = self._derive_concept_provider(concept_id[0] if concept_id else None)
            cloud_providers = ["POCLOUD", "NSIDC_CPRD", "LPCLOUD", "GHRC_CLOUD", "ORNL_CLOUD", "ASF"]
            return provider.upper() in cloud_providers if provider else False
        except Exception:
            return False

    def _own_s3_credentials(self, links: List[Dict[str, Any]]) ->Union[str, None]:
        """Check if we own S3 credentials for the given links.
        
        Parameters:
            links: List of links to check.
            
        Returns:
            The credentials endpoint if we have credentials, None otherwise.
        """
        if self._s3_credentials is not None:
            return self._s3_credentials_endpoint
            
        # Check if any of the links are S3 links
        for link in links:
            if isinstance(link, dict):
                href = link.get("href", "")
            else:
                href = str(link)
                
            if href.startswith("s3://"):
                # We have S3 links, try to get credentials
                try:
                    credentials = self.auth.get_s3_credentials(cloud_provider=True)
                    if credentials:
                        self._s3_credentials = credentials
                        self._s3_credentials_endpoint = credentials.get("endpoint", "https://s3.amazonaws.com")
                        return self._s3_credentials_endpoint
                except Exception:
                    pass
                    
        return None

    def _running_in_us_west_2(self) ->bool:
        """Check if we're running in the us-west-2 region.
        
        Returns:
            True if running in us-west-2, False otherwise.
        """
        try:
            import requests
            # Try to get instance metadata to check region
            response = requests.get(
                "http://169.254.169.254/latest/meta-data/placement/region",
                timeout=2
            )
            if response.status_code == 200:
                return response.text == "us-west-2"
        except Exception:
            pass
            
        # Also check environment variable
        import os
        aws_region = os.environ.get("AWS_REGION", os.environ.get("AWS_DEFAULT_REGION", ""))
        return aws_region == "us-west-2"

    @property
    def in_region(self) -> bool:
        """Check if we're running in the cloud region.
        
        Returns:
            True if in the us-west-2 region, False otherwise.
        """
        return self._running_in_us_west_2()

    def set_requests_session(self, url: str, method: str='get') ->None:
        """Sets up a `requests` session with bearer tokens that are used by CMR.

        Mainly used to get the authentication cookies from different DAACs and URS.
        This HTTPS session can be used to download granules if we want to use a direct,
        lower level API.

        Parameters:
            url: used to test the credentials and populate the class auth cookies
            method: HTTP method to test, default: "GET"
        """
        session = self.get_requests_session()
        
        try:
            if method.lower() == "get":
                session.get(url)
            elif method.lower() == "post":
                session.post(url)
        except Exception as e:
            logger.warning(f"Failed to set up requests session for {url}: {e}")

    @deprecated('Use get_s3_filesystem instead')
    def get_s3fs_session(self, daac: Optional[str]=None, concept_id:
        Optional[str]=None, provider: Optional[str]=None, endpoint:
        Optional[str]=None) ->s3fs.S3FileSystem:
        """Returns a s3fs instance for a given cloud provider / DAAC.

        Parameters:
           daac: any of the DAACs, e.g. NSIDC, PODAAC
           provider: a data provider if we know them, e.g. PODAAC -> POCLOUD
           endpoint: pass the URL for the credentials directly

        Returns:
           An `s3fs.S3FileSystem` authenticated for reading in-region in us-west-2 for 1 hour.
        """
        return self.get_s3_filesystem(daac=daac, concept_id=concept_id, provider=provider, endpoint=endpoint)

    def get_s3_filesystem(self, daac: Optional[str]=None, concept_id:
        Optional[str]=None, provider: Optional[str]=None, endpoint:
        Optional[str]=None) ->s3fs.S3FileSystem:
        """Return an `s3fs.S3FileSystem` instance for a given cloud provider / DAAC.

        Parameters:
            daac: any of the DAACs, e.g. NSIDC, PODAAC
            provider: a data provider if we know them, e.g. PODAAC -> POCLOUD
            endpoint: pass the URL for the credentials directly

        Returns:
            a s3fs file instance
        """
        # Derive provider from daac or concept_id if not provided
        if provider is None:
            if daac is not None:
                provider = self._derive_daac_provider(daac)
            elif concept_id is not None:
                provider = self._derive_concept_provider(concept_id)
        
        # Get credentials
        if endpoint is None:
            try:
                credentials = self.auth.get_s3_credentials(cloud_provider=provider)
                if credentials:
                    endpoint = credentials.get("endpoint", "https://s3.amazonaws.com")
            except Exception as e:
                logger.warning(f"Failed to get S3 credentials: {e}")
                endpoint = "https://s3.amazonaws.com"
        
        # Create S3 filesystem
        s3_fs = s3fs.S3FileSystem(
            key=self.auth.access_key if hasattr(self.auth, 'access_key') else None,
            secret=self.auth.secret_key if hasattr(self.auth, 'secret_key') else None,
            token=credentials.get("sessionToken") if credentials and isinstance(credentials, dict) else None,
            endpoint=endpoint,
            client_kwargs={"region_name": "us-west-2"}
        )
        
        return s3_fs

    @lru_cache
    def get_fsspec_session(self) ->fsspec.AbstractFileSystem:
        """Returns a fsspec HTTPS session with bearer tokens that are used by CMR.

        This HTTPS session can be used to download granules if we want to use a direct,
        lower level API.

        Returns:
            fsspec HTTPFileSystem (aiohttp client session)
        """
        from fsspec.implementations.http import HTTPFileSystem
        
        # Get bearer token from auth
        token = self.auth.get_bearer_token() if hasattr(self.auth, 'get_bearer_token') else None
        
        # Create HTTP filesystem with bearer token
        fs = HTTPFileSystem(
            token=token,
            client_kwargs={"headers": {"Authorization": f"Bearer {token}"}} if token else {}
        )
        
        return fs

    def get_requests_session(self) ->requests.Session:
        """Returns a requests HTTPS session with bearer tokens that are used by CMR.

        This HTTPS session can be used to download granules if we want to use a direct,
        lower level API.

        Returns:
            requests Session
        """
        if self._requests_session is None:
            self._requests_session = requests.Session()
            
            # Get bearer token
            try:
                token = self.auth.get_bearer_token()
                if token:
                    self._requests_session.headers.update({"Authorization": f"Bearer {token}"})
            except Exception as e:
                logger.warning(f"Failed to get bearer token: {e}")
            
            # Copy cookies from auth if available
            if hasattr(self.auth, 'cookies'):
                self._requests_session.cookies.update(self.auth.cookies)
        
        return self._requests_session

    def open(self, granules: Union[List[str], List[DataGranule]], provider:
        Optional[str]=None, *, show_progress: Optional[bool]=None,
        credentials_endpoint: Optional[str]=None, pqdm_kwargs: Optional[
        Mapping[str, Any]]=None, open_kwargs: Optional[Dict[str, Any]]=None
        ) ->List[fsspec.spec.AbstractBufferedFile]:
        """Returns a list of file-like objects that can be used to access files
        hosted on S3 or HTTPS by third party libraries like xarray.

        Parameters:
            granules: a list of granule instances **or** list of URLs, e.g. `s3://some-granule`.
                If a list of URLs is passed, we need to specify the data provider.
            provider: e.g. POCLOUD, NSIDC_CPRD, etc.
            show_progress: whether or not to display a progress bar. If not specified, defaults to `True` for interactive sessions
                (i.e., in a notebook or a python REPL session), otherwise `False`.
            credentials_endpoint: S3 credentials endpoint
            pqdm_kwargs: Additional keyword arguments to pass to pqdm, a parallel processing library.
                See pqdm documentation for available options. Default is to use immediate exception behavior.
            open_kwargs: Additional keyword arguments to pass to `fsspec.open`, such as `cache_type` and `block_size`.
                Defaults to using `blockcache` with a block size determined by the file size (4 to 16MB).

        Returns:
            A list of "file pointers" to remote (i.e. `s3://` or `https://`) files.
        """
        # Determine show_progress
        if show_progress is None:
            show_progress = _is_interactive()
        
        # Set default pqdm_kwargs if not provided
        if pqdm_kwargs is None:
            pqdm_kwargs = {"n_jobs": 8, "exception_behavior": "immediate"}
        
        return self._open(
            granules, 
            provider, 
            credentials_endpoint=credentials_endpoint,
            pqdm_kwargs=pqdm_kwargs,
            open_kwargs=open_kwargs
        )

    @singledispatchmethod
    def _open(self, granules: Union[List[str], List[DataGranule]], provider:
        Optional[str]=None, *, credentials_endpoint: Optional[str]=None,
        pqdm_kwargs: Optional[Mapping[str, Any]]=None, open_kwargs:
        Optional[Dict[str, Any]]=None) ->List[Any]:
        """Internal method to open granules.
        
        Parameters:
            granules: List of granules or URLs
            provider: Data provider
            credentials_endpoint: S3 credentials endpoint
            pqdm_kwargs: Additional keyword arguments for pqdm
            open_kwargs: Additional keyword arguments for fsspec.open
            
        Returns:
            List of file-like objects
        """
        raise TypeError(f"Unsupported type for granules: {type(granules)}")

    @_open.register
    def _open_granules(self, granules: List[DataGranule], provider:
        Optional[str]=None, *, credentials_endpoint: Optional[str]=None,
        pqdm_kwargs: Optional[Mapping[str, Any]]=None, open_kwargs:
        Optional[Dict[str, Any]]=None) ->List[Any]:
        """Open DataGranule objects.
        
        Parameters:
            granules: List of DataGranule objects
            provider: Data provider
            credentials_endpoint: S3 credentials endpoint
            pqdm_kwargs: Additional keyword arguments for pqdm
            open_kwargs: Additional keyword arguments for fsspec.open
            
        Returns:
            List of file-like objects
        """
        if not granules:
            return []
        
        # Determine if we should use S3 or HTTPS
        # Check if we're in region and if granules have S3 links
        use_s3 = False
        if self.in_region:
            # Check if granules have S3 data links
            for granule in granules:
                for link in granule.data_links(access="cloud"):
                    if link.startswith("s3://"):
                        use_s3 = True
                        break
                if use_s3:
                    break
        
        if use_s3:
            # Use S3 filesystem
            fs = self.get_s3_filesystem(provider=provider)
            url_mapping = _get_url_granule_mapping(granules, access="cloud")
        else:
            # Use HTTPS
            fs = self.get_fsspec_session()
            url_mapping = _get_url_granule_mapping(granules, access="on-prem")
        
        return _open_files(url_mapping, fs, pqdm_kwargs=pqdm_kwargs, open_kwargs=open_kwargs)

    @_open.register
    def _open_urls(self, granules: List[str], provider: Optional[str]=None,
        *, credentials_endpoint: Optional[str]=None, pqdm_kwargs: Optional[
        Mapping[str, Any]]=None, open_kwargs: Optional[Dict[str, Any]]=None
        ) ->List[Any]:
        """Open URLs directly.
        
        Parameters:
            granules: List of URLs
            provider: Data provider
            credentials_endpoint: S3 credentials endpoint
            pqdm_kwargs: Additional keyword arguments for pqdm
            open_kwargs: Additional keyword arguments for fsspec.open
            
        Returns:
            List of file-like objects
        """
        if not granules:
            return []
        
        # Determine if we should use S3 or HTTPS based on URL scheme
        has_s3 = any(url.startswith("s3://") for url in granules)
        
        if has_s3 and self.in_region:
            # Use S3 filesystem
            fs = self.get_s3_filesystem(provider=provider, endpoint=credentials_endpoint)
            url_mapping = {url: None for url in granules}
        else:
            # Use HTTPS
            fs = self.get_fsspec_session()
            url_mapping = {url: None for url in granules}
        
        return _open_files(url_mapping, fs, pqdm_kwargs=pqdm_kwargs, open_kwargs=open_kwargs)

    def get(self, granules: Union[List[DataGranule], List[str]], local_path:
        Optional[Union[Path, str]]=None, provider: Optional[str]=None,
        threads: int=8, *, credentials_endpoint: Optional[str]=None,
        show_progress: Optional[bool]=None, pqdm_kwargs: Optional[Mapping[
        str, Any]]=None, force: bool=False) ->List[Path]:
        """Retrieves data granules from a remote storage system.

           * If we run this in the cloud,
             we are moving data from S3 to a cloud compute instance (EC2, AWS Lambda).
           * If we run it outside the us-west-2 region and the data granules are part of a cloud-based
             collection, the method will not get any files.
           * If we request data granules from an on-prem collection,
             the data will be effectively downloaded to a local directory.

        Parameters:
            granules: A list of granules(DataGranule) instances or a list of granule links (HTTP).
            local_path: Local directory to store the remote data granules.  If not
                supplied, defaults to a subdirectory of the current working directory
                of the form `data/YYYY-MM-DD-UUID`, where `YYYY-MM-DD` is the year,
                month, and day of the current date, and `UUID` is the last 6 digits
                of a UUID4 value.
            provider: a valid cloud provider, each DAAC has a provider code for their cloud distributions
            credentials_endpoint: If provided, this will be used to get S3 credentials
            threads: Parallel number of threads to use to download the files;
                adjust as necessary, default = 8.
            show_progress: whether or not to display a progress bar. If not specified, defaults to `True` for interactive sessions
                (i.e., in a notebook or a python REPL session), otherwise `False`.
            pqdm_kwargs: Additional keyword arguments to pass to pqdm, a parallel processing library.
                See pqdm documentation for available options. Default is to use immediate exception behavior
                and the number of jobs specified by the `threads` parameter.
            force: Force a redownload. By default, existing files are not overwritten.

        Returns:
            List of downloaded files
        """
        # Determine show_progress
        if show_progress is None:
            show_progress = _is_interactive()
        
        # Set default local_path if not provided
        if local_path is None:
            today = datetime.datetime.now()
            data_dir = Path("data") / f"{today.strftime('%Y-%m-%d')}-{uuid4().hex[:6]}"
            local_path = data_dir
        
        local_path = Path(local_path)
        local_path.mkdir(parents=True, exist_ok=True)
        
        # Set default pqdm_kwargs if not provided
        if pqdm_kwargs is None:
            pqdm_kwargs = {"n_jobs": threads, "exception_behavior": "immediate"}
        
        return self._get(
            granules, 
            local_path, 
            provider, 
            credentials_endpoint=credentials_endpoint,
            pqdm_kwargs=pqdm_kwargs,
            force=force
        )

    @singledispatchmethod
    def _get(self, granules: Union[List[DataGranule], List[str]],
        local_path: Path, provider: Optional[str]=None, *,
        credentials_endpoint: Optional[str]=None, pqdm_kwargs: Optional[
        Mapping[str, Any]]=None, force: bool=False) ->List[Path]:
        """Internal method to get/download granules.
        
        Parameters:
            granules: List of granules or URLs
            local_path: Local directory to save files
            provider: Data provider
            credentials_endpoint: S3 credentials endpoint
            pqdm_kwargs: Additional keyword arguments for pqdm
            force: Force redownload
            
        Returns:
            List of downloaded file paths
        """
        raise TypeError(f"Unsupported type for granules: {type(granules)}")

    @retry(reraise=True, stop=stop_after_attempt(3), wait=wait_exponential(
        multiplier=1, min=1, max=10), retry=retry_if_exception_type(Exception))
    def download_cloud_file(self, s3_fs: fsspec.AbstractFileSystem, file:
        str, local_path: Path, force: bool=False) ->Path:
        """Download a file from S3 cloud storage.
        
        Parameters:
            s3_fs: S3 filesystem instance
            file: S3 file path
            local_path: Local path to save the file
            force: Force redownload
            
        Returns:
            Path to the downloaded file
        """
        if local_path.exists() and not force:
            logger.info(f"File already exists: {local_path}")
            return local_path
        
        # Ensure parent directory exists
        local_path.parent.mkdir(parents=True, exist_ok=True)
        
        # Download the file
        s3_fs.get(file, str(local_path))
        
        return local_path

    @_get.register
    def _get_urls(self, granules: List[str], local_path: Path, provider:
        Optional[str]=None, *, credentials_endpoint: Optional[str]=None,
        pqdm_kwargs: Optional[Mapping[str, Any]]=None, force: bool=False
        ) ->List[Path]:
        """Download URLs to local files.
        
        Parameters:
            granules: List of URLs to download
            local_path: Local directory to save files
            provider: Data provider
            credentials_endpoint: S3 credentials endpoint
            pqdm_kwargs: Additional keyword arguments for pqdm
            force: Force redownload
            
        Returns:
            List of downloaded file paths
        """
        if not granules:
            return []
        
        # Check if we have S3 URLs and we're in region
        has_s3 = any(url.startswith("s3://") for url in granules)
        
        if has_s3 and self.in_region:
            # Download from S3
            fs = self.get_s3_filesystem(provider=provider, endpoint=credentials_endpoint)
            
            def download_s3_file(url: str) -> Path:
                # Extract filename from URL
                filename = url.split("/")[-1]
                dest_path = local_path / filename
                return self.download_cloud_file(fs, url, dest_path, force=force)
            
            results = pqdm(granules, download_s3_file, **pqdm_kwargs)
            return [r for r in results if r is not None]
        else:
            # Download from HTTPS
            return self._download_onprem_granules(granules, local_path, pqdm_kwargs=pqdm_kwargs, force=force)

    @_get.register
    def _get_granules(self, granules: List[DataGranule], local_path: Path,
        provider: Optional[str]=None, *, credentials_endpoint: Optional[str
        ]=None, pqdm_kwargs: Optional[Mapping[str, Any]]=None, force: bool=
        False) ->List[Path]:
        """Download DataGranule objects to local files.
        
        Parameters:
            granules: List of DataGranule objects
            local_path: Local directory to save files
            provider: Data provider
            credentials_endpoint: S3 credentials endpoint
            pqdm_kwargs: Additional keyword arguments for pqdm
            force: Force redownload
            
        Returns:
            List of downloaded file paths
        """
        if not granules:
            return []
        
        # Determine if we should use S3 or HTTPS
        use_s3 = False
        if self.in_region:
            for granule in granules:
                for link in granule.data_links(access="cloud"):
                    if link.startswith("s3://"):
                        use_s3 = True
                        break
                if use_s3:
                    break
        
        if use_s3:
            # Download from S3
            fs = self.get_s3_filesystem(provider=provider)
            url_mapping = _get_url_granule_mapping(granules, access="cloud")
            
            def download_s3_file(item: tuple) -> Path:
                url, granule = item
                # Get filename from URL
                filename = url.split("/")[-1]
                dest_path = local_path / filename
                return self.download_cloud_file(fs, url, dest_path, force=force)
            
            results = pqdm(list(url_mapping.items()), download_s3_file, **pqdm_kwargs)
            return [r for r in results if r is not None]
        else:
            # Download from HTTPS
            url_mapping = _get_url_granule_mapping(granules, access="on-prem")
            urls = list(url_mapping.keys())
            return self._download_onprem_granules(urls, local_path, pqdm_kwargs=pqdm_kwargs, force=force)

    def _clone_session_in_local_thread(self, original_session: requests.Session
        ) ->None:
        """Clone the original session and store it in the local thread context.

        This method creates a new session that replicates the headers, cookies, and authentication settings
        from the provided original session. The new session is stored in a thread-local storage.

        Parameters:
            original_session (SessionWithHeaderRedirection): The session to be cloned.

        Returns:
            None
        """
        # Create a new session
        new_session = requests.Session()
        
        # Copy headers
        new_session.headers.update(original_session.headers)
        
        # Copy cookies
        new_session.cookies.update(original_session.cookies)
        
        # Copy auth
        new_session.auth = original_session.auth
        
        # Copy other attributes
        if hasattr(original_session, 'verify'):
            new_session.verify = original_session.verify
        
        # Store in thread-local storage
        self._thread_local.session = new_session

    def _download_file(self, url: str, directory: Path, force: bool=False
        ) ->Path:
        """Download a single file using a bearer token.

        Parameters:
            url: the granule url
            directory: local directory
            force: Force a redownload. By default, existing files are not overwritten.

        Returns:
            A local filepath or an exception.
        """
        # Get the filename from the URL
        filename = url.split("/")[-1]
        local_file = directory / filename
        
        # Check if file already exists
        if local_file.exists() and not force:
            logger.info(f"File already exists: {local_file}")
            return local_file
        
        # Ensure directory exists
        directory.mkdir(parents=True, exist_ok=True)
        
        # Get session (use thread-local if available)
        session = getattr(self._thread_local, 'session', None)
        if session is None:
            session = self.get_requests_session()
        
        # Download the file
        try:
            response = session.get(url, stream=True)
            response.raise_for_status()
            
            with _sibling_tempfile(local_file) as temp_path:
                with open(temp_path, 'wb') as f:
                    for chunk in response.iter_content(chunk_size=8192):
                        f.write(chunk)
            
            return local_file
        except Exception as e:
            logger.error(f"Failed to download {url}: {e}")
            raise DownloadFailure(f"Failed to download {url}: {e}")

    def _download_onprem_granules(self, urls: List[str], directory: Path, *,
        pqdm_kwargs: Optional[Mapping[str, Any]]=None, force: bool=False
        ) ->List[Any]:
        """Downloads a list of URLS into the data directory.

        Parameters:
            urls: list of granule URLs from an on-prem collection
            directory: local directory to store the downloaded files
            pqdm_kwargs: Additional keyword arguments to pass to pqdm, a parallel processing library.
                See pqdm documentation for available options. Default is to use immediate exception behavior
                and the number of jobs specified by the `threads` parameter.
            force: Force redownload. By default, existing files are not overwritten.

        Returns:
            A list of local filepaths to which the files were downloaded.
        """
        if not urls:
            return []
        
        if pqdm_kwargs is None:
            pqdm_kwargs = {"n_jobs": 8, "exception_behavior": "immediate"}
        
        # Create a session for each thread
        def download_file_wrapper(url: str) -> Path:
            # Clone session in local thread if needed
            if not hasattr(self._thread_local, 'session'):
                self._clone_session_in_local_thread(self.get_requests_session())
            return self._download_file(url, directory, force=force)
        
        results = pqdm(urls, download_file_wrapper, **pqdm_kwargs)
        return [r for r in results if r is not None]

    def _open_urls_https(self, url_mapping: Mapping[str, Union[DataGranule,
        None]], *, pqdm_kwargs: Optional[Mapping[str, Any]]=None,
        open_kwargs: Optional[Dict[str, Any]]=None) ->List[fsspec.
        AbstractFileSystem]:
        """Open URLs using HTTPS.
        
        Parameters:
            url_mapping: Mapping of URLs to granules
            pqdm_kwargs: Additional keyword arguments for pqdm
            open_kwargs: Additional keyword arguments for fsspec.open
            
        Returns:
            List of file-like objects
        """
        fs = self.get_fsspec_session()
        return _open_files(url_mapping, fs, pqdm_kwargs=pqdm_kwargs, open_kwargs=open_kwargs)
