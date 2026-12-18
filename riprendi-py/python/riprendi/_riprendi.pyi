from typing import Optional, List, Tuple
from enum import Enum

class DownloadStatus(Enum):
    Downloaded = ...
    Resumed = ...
    Skipped = ...
    Failed = ...

class DownloadSummary:
    file_path: str
    total_size: Optional[int]
    duration_ms: int
    status: DownloadStatus
    verified: bool
    retries: int
    error: Optional[str]

class Session:
    def __init__(
        self,
        user_agent: str = "riprendi/0.1.0",
        global_max_connections: int = 10,
        chunk_size: int = 5242880,
        save_state_interval: int = 60,
        follow_redirects: bool = True,
        show_progress: bool = False,
        show_summary: bool = False,
        verify_formats: bool = False,
        retries: int = 2,
    ) -> None: ...
    
    async def download(
        self, 
        url: str, 
        output_path: Optional[str] = None
    ) -> DownloadSummary: ...
    
    async def download_all(
        self, 
        jobs: List[Tuple[str, Optional[str]]]
    ) -> List[DownloadSummary]: ...
