from ._riprendi import (
    Session, 
    DownloadStatus, 
    DownloadSummary,
    DownloadStream
)

# Monkey-patch DownloadStream to work as an async iterator
# because PyO3 async methods don't automatically work with __anext__/async for
DownloadStream.__aiter__ = lambda self: self  # type: ignore[method-assign]
DownloadStream.__anext__ = DownloadStream.next  # type: ignore[method-assign]

__all__ = ["Session", "DownloadStatus", "DownloadSummary", "DownloadStream"]