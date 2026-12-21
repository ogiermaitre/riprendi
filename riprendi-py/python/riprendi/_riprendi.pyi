from typing import List, Optional, Tuple
from enum import Enum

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
        retries: int = 2,
        force_download: bool = False,  # download again, ignoring existing files and saved states (status Forced)
    ) -> None: ...
    async def download(self, url: str, output_path: Optional[str] = None) -> DownloadSummary:
        """Downloads one file. A failed download returns a summary with status `Failed`."""

    async def download_all(self, jobs: List[Tuple[str, Optional[str]]]) -> List[DownloadSummary]:
        """Downloads `(url, output_path)` pairs concurrently; summaries in the order of `jobs`.

        A job that would write to the same file as an earlier one is not run: its status is `Failed`.
        """

    async def download_stream(self, jobs: List[Tuple[str, Optional[str]]]) -> DownloadStream:
        """Like `download_all`, but yields each summary as soon as its download ends.

        Summaries come in completion order: tell them apart by `url`.
        """
