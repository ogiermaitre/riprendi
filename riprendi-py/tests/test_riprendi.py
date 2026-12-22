"""The Python API against a local server. What the downloader itself does is tested in Rust."""

import asyncio
import hashlib
from pathlib import Path

import pytest
from conftest import BODY, FileServer

from riprendi import DownloadStatus, DownloadSummary, Session

SHA256 = f"sha256:{hashlib.sha256(BODY).hexdigest()}"
WRONG = f"md5:{'0' * 32}"


def session(**options: int) -> Session:
    """Ten chunks per file, two connections, no retries."""
    return Session(chunk_size=1024, global_max_connections=2, retries=0, **options)


def test_download(server: FileServer, tmp_path: Path) -> None:
    output = tmp_path / "a.bin"
    url = server.url("a.bin")
    summary = asyncio.run(session().download(url, str(output), hash=SHA256))
    assert summary.error is None
    assert summary.status == DownloadStatus.Downloaded
    assert (summary.url, summary.file_path) == (url, str(output))
    assert (summary.total_size, summary.verified) == (len(BODY), True)
    assert output.read_bytes() == BODY

    again = asyncio.run(session().download(url, str(output)))
    assert again.status == DownloadStatus.Skipped


def test_paths_can_be_path_objects(server: FileServer, tmp_path: Path) -> None:
    async def main() -> list[DownloadSummary]:
        s = session()
        summaries = [await s.download(server.url("a"), tmp_path / "a")]
        summaries += await s.download_all([(server.url("b"), tmp_path / "b"), (server.url("c"), tmp_path / "c", SHA256)])
        async for summary in await s.download_stream([(server.url("d"), tmp_path / "d")]):
            summaries.append(summary)
        return summaries

    summaries = asyncio.run(main())
    assert [s.file_path for s in summaries] == [str(tmp_path / name) for name in "abcd"]
    assert all((tmp_path / name).read_bytes() == BODY for name in "abcd")


def test_headers_reach_the_server(server: FileServer, tmp_path: Path) -> None:
    asyncio.run(session().download(server.url("a"), str(tmp_path / "a"), headers={"X-Token": "t"}))
    assert {headers.get("x-token") for _, _, headers in server.requests} == {"t"}


def test_failures_are_summaries(server: FileServer, tmp_path: Path) -> None:
    jobs = [
        (server.url("missing"), str(tmp_path / "missing")),
        (server.url("a"), str(tmp_path / "a")),
        (server.url("b"), str(tmp_path / "a")),  # same file as the previous job
        (server.url("c"), str(tmp_path / "c"), WRONG),
    ]
    summaries = asyncio.run(session().download_all(jobs))
    assert [s.url for s in summaries] == [job[0] for job in jobs]
    failed = DownloadStatus.Failed
    assert [s.status for s in summaries] == [failed, DownloadStatus.Downloaded, failed, failed]
    assert "404" in (summaries[0].error or "")
    assert [path.name for path in tmp_path.iterdir()] == ["a"]


def test_invalid_arguments_raise(server: FileServer, tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        asyncio.run(session().download(server.url("a"), str(tmp_path / "a"), hash="md5:xyz"))
    with pytest.raises(ValueError):
        Session(retry_wait=-1)
    assert server.requests == []


def test_stream_yields_every_summary(server: FileServer, tmp_path: Path) -> None:
    urls = {server.url(name) for name in "abc"}

    async def main() -> list[DownloadSummary]:
        stream = await session().download_stream([(url, str(tmp_path / url[-1])) for url in urls])
        return [summary async for summary in stream]

    summaries = asyncio.run(main())
    assert {s.url for s in summaries} == urls
    assert {str(s.status) for s in summaries} == {"DownloadStatus.Downloaded"}


@pytest.mark.parametrize("method", ["download", "download_all", "download_stream"])
def test_cancelled_download_stops_and_resumes(server: FileServer, tmp_path: Path, method: str) -> None:
    """Cancelling the task, or dropping the stream, stops the requests; the next call resumes."""
    server.delay = 0.1
    url, output = server.url("a"), str(tmp_path / "a")

    async def wait_for_gets(count: int) -> None:
        while server.gets() < count:
            await asyncio.sleep(0.01)

    async def main() -> None:
        s = session(save_state_interval=0)
        if method == "download_stream":
            stream = await s.download_stream([(url, output)])
            await asyncio.wait_for(wait_for_gets(4), 10)
            del stream
        else:
            call = s.download(url, output) if method == "download" else s.download_all([(url, output)])
            task = asyncio.ensure_future(call)
            await asyncio.wait_for(wait_for_gets(4), 10)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        # Requests already sent may still be recorded by the server.
        await asyncio.sleep(0.2)
        stopped_at = server.gets()
        await asyncio.sleep(0.5)
        assert server.gets() == stopped_at < 10

    asyncio.run(main())
    assert not Path(output).exists()

    server.delay = 0.0
    summary = asyncio.run(session().download(url, output))
    assert summary.status == DownloadStatus.Resumed
    assert summary.resumed_bytes > 0
    assert Path(output).read_bytes() == BODY


def test_status_is_hashable_and_named() -> None:
    names = ["Downloaded", "Resumed", "Skipped", "Forced", "Failed"]
    statuses = [getattr(DownloadStatus, name) for name in names]
    assert [status.name for status in statuses] == names
    assert len(set(statuses)) == 5
    assert {DownloadStatus.Failed: 1}[DownloadStatus.Failed] == 1
    # Equal to its number, so it must have the same hash.
    assert all(status == i and hash(status) == hash(i) for i, status in enumerate(statuses))
