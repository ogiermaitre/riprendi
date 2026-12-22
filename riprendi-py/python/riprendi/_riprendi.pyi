from typing import Dict, List, Optional, Tuple, Union
from enum import Enum

# (url, output_path) or (url, output_path, hash)
Job = Union[Tuple[str, Optional[str]], Tuple[str, Optional[str], Optional[str]]]

class DownloadStatus(Enum):
    Downloaded = ...
    Resumed = ...
    Skipped = ...
    Forced = ...
    Failed = ...

class DownloadSummary:
    url: str  # the job's URL, as given
    file_path: str
    total_size: Optional[int]
    duration_ms: int
    status: DownloadStatus
    verified: bool
    retries: int
    resumed_bytes: int  # bytes reused from a previous run (status Resumed), else 0
    discarded_state: Optional[str]  # why a saved state was discarded, if one was
    error: Optional[str]

class DownloadStream:
    """Async iterator over the summaries of `Session.download_stream`, in completion order."""

    def __aiter__(self) -> "DownloadStream": ...
    async def __anext__(self) -> DownloadSummary: ...
    async def next(self) -> DownloadSummary: ...

class Session:
    def __init__(
        self,
        user_agent: str = ...,  # "riprendi/<version>"
        global_max_connections: int = 10,
        chunk_size: int = 5242880,
        save_state_interval: int = 60,
        follow_redirects: bool = True,
        show_progress: bool = False,
        show_summary: bool = False,
        verify_formats: bool = False,
        retries: int = 5,  # retries in a row; an attempt that makes progress resets the count
        force_download: bool = False,  # download again, ignoring existing files and saved states (status Forced)
        retry_wait: float = 10.0,  # seconds before the first retry, doubled at each further failure
        max_retry_wait: float = 300.0,  # longest wait, Retry-After included
        connect_timeout: float = 30.0,  # seconds to open a connection
        read_timeout: float = 60.0,  # seconds without data before the attempt fails
        max_concurrent_downloads: int = 0,  # downloads of a batch in progress at once; 0: no limit
    ) -> None: ...
    async def download(
        self,
        url: str,
        output_path: Optional[str] = None,
        hash: Optional[str] = None,
        headers: Optional[Dict[str, str]] = None,
    ) -> DownloadSummary:
        """Downloads one file. A failed download returns a summary with status `Failed`.

        `hash` is "md5:<hex>", "sha1:<hex>" or "sha256:<hex>": the file must match it. A malformed
        hash raises ValueError. `headers` are sent with every request (e.g. a token for an API).
        """

    async def download_all(
        self, jobs: List[Job], headers: Optional[Dict[str, str]] = None
    ) -> List[DownloadSummary]:
        """Downloads `(url, output_path)` or `(url, output_path, hash)` jobs concurrently;
        summaries in the order of `jobs`.

        A job that would write to the same file as an earlier one is not run: its status is `Failed`.
        """

    async def download_stream(
        self, jobs: List[Job], headers: Optional[Dict[str, str]] = None
    ) -> DownloadStream:
        """Like `download_all`, but yields each summary as soon as its download ends.

        Summaries come in completion order: tell them apart by `url`.
        """
