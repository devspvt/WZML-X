"""Eight independent Drive uploads, published as a single indexed file."""

from concurrent.futures import ThreadPoolExecutor, as_completed
from logging import getLogger
from os import SEEK_CUR, SEEK_END, SEEK_SET, stat
from threading import Event
from time import sleep
from uuid import uuid4

from googleapiclient.errors import HttpError
from googleapiclient.http import MediaIoBaseUpload
from httplib2 import HttpLib2Error, HTTPSConnectionWithTimeout

from .helper import GoogleDriveHelper

LOGGER = getLogger(__name__)
PART_COUNT = 8


class PartConnection(HTTPSConnectionWithTimeout):
    """Use larger TLS writes without changing Drive's resume boundaries."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.blocksize = 1024 * 1024


class PartTransport:
    """Select the connection before httplib2 caches it on the session POST."""

    def __init__(self, http):
        self.http = http
        self.credentials = getattr(http, "credentials", None)

    def request(self, *args, **kwargs):
        return self.http.request(*args, connection_type=PartConnection, **kwargs)


def ranges(size):
    """Distribute the remainder over the first parts, including for tiny files."""
    width, extra = divmod(size, PART_COUNT)
    start = 0
    for index in range(PART_COUNT):
        length = width + (index < extra)
        yield start, length
        start += length


class PartReader:
    """A seekable view with offsets relative to one resumable upload."""

    def __init__(self, source, start, length, cancelled, report):
        self.source = source
        self.start = start
        self.length = length
        self.cancelled = cancelled
        self.report = report
        self.seek(0)

    def tell(self):
        return self.source.tell() - self.start

    def seek(self, offset, whence=SEEK_SET):
        if whence == SEEK_CUR:
            offset += self.tell()
        elif whence == SEEK_END:
            offset += self.length
        elif whence != SEEK_SET:
            raise ValueError("Unknown seek mode")
        if not 0 <= offset <= self.length:
            raise ValueError("Seek outside upload part")
        self.source.seek(self.start + offset)
        return offset

    def read(self, size=-1):
        if self.cancelled():
            raise InterruptedError("Drive upload cancelled")
        left = self.length - self.tell()
        size = left if size is None or size < 0 else min(size, left)
        data = self.source.read(size)
        if len(data) != size:
            raise EOFError("Source changed during upload")
        self.report(self.tell())
        return data


def upload_client(owner):
    # Each upload thread needs its own httplib2 transport.
    client = GoogleDriveHelper()
    client.token_path = owner.token_path
    client.use_sa = owner.use_sa
    client.service = client.authorize(account_index=owner.sa_index)
    return client


def send_media(client, metadata, reader):
    media = MediaIoBaseUpload(
        reader,
        mimetype=metadata["mimeType"],
        # A positive size keeps the Drive client's Content-Range end absolute
        # when resuming from a partially acknowledged PUT.
        chunksize=max(1, reader.length),
        resumable=reader.length > 0,
    )
    while True:
        reader.seek(0)
        request = client.service.files().create(
            body=metadata, media_body=media, supportsAllDrives=True, fields="id,size"
        )
        try:
            if not reader.length:
                return request.execute(num_retries=3)
            # Let the API client query the committed offset before a retry.
            transport = PartTransport(request.http)
            failures = 0
            while True:
                if reader.cancelled():
                    raise InterruptedError("Drive upload cancelled")
                try:
                    _, result = request.next_chunk(http=transport, num_retries=0)
                except (HttpError, HttpLib2Error, OSError) as error:
                    if reader.cancelled() or failures >= 3:
                        raise
                    if (
                        isinstance(error, HttpError)
                        and error.resp.status < 500
                        and error.resp.status != 429
                    ):
                        raise
                    failures += 1
                    sleep(2**failures)
                    continue
                if result is not None:
                    return result
        except HttpError as error:
            if reader.cancelled() or not client._sa_quota_switch(error):
                raise


def upload_split(owner, path, name, mime_type, parent, description, team_drive):
    original = stat(path)
    size = original.st_size
    folder = {
        "name": f".wzml-{uuid4().hex}",
        "mimeType": owner.G_DRIVE_DIR_MIME_TYPE,
        "description": description,
        "properties": {"wzmlSplit": "pending"},
    }
    if parent:
        folder["parents"] = [parent]
    folder_id = owner._execute(
        lambda: owner.service.files().create(
            body=folder, supportsAllDrives=True, fields="id"
        )
    )["id"]
    stop = Event()
    positions = [0] * PART_COUNT
    base = owner.proc_bytes

    def cancelled():
        return stop.is_set() or owner.listener.is_cancelled

    def transfer(index, offset, length):
        client = upload_client(owner)
        metadata = {
            "name": f"part-{index + 1}",
            "parents": [folder_id],
            "mimeType": "application/octet-stream",
            "properties": {"wzmlPart": str(index + 1)},
        }

        def report(position):
            positions[index] = max(positions[index], position)

        try:
            with open(path, "rb") as source:
                reader = PartReader(source, offset, length, cancelled, report)
                result = send_media(client, metadata, reader)
                if not result.get("id") or int(result["size"]) != length:
                    raise ValueError("Drive returned a different part size")
        finally:
            client.service.close()

    owner._part_progress = (base, positions)
    try:
        with ThreadPoolExecutor(max_workers=PART_COUNT) as pool:
            jobs = [
                pool.submit(transfer, i, start, length)
                for i, (start, length) in enumerate(ranges(size))
            ]
            try:
                for job in as_completed(jobs):
                    job.result()
            except Exception:
                stop.set()
                raise
        current = stat(path)
        if (current.st_ino, current.st_size, current.st_mtime_ns) != (
            original.st_ino,
            original.st_size,
            original.st_mtime_ns,
        ):
            raise ValueError("Source changed during upload")
        if not team_drive:
            owner.set_permission(folder_id)
        if cancelled():
            raise InterruptedError("Drive upload cancelled")
        if len(mime_type.encode()) > 110:
            mime_type = "application/octet-stream"
        owner._execute(
            lambda: owner.service.files().update(
                fileId=folder_id,
                supportsAllDrives=True,
                fields="id",
                body={
                    "name": name,
                    "properties": {
                        "wzmlSplit": "v1",
                        "wzmlParts": str(PART_COUNT),
                        "wzmlSize": str(size),
                        "wzmlMime": mime_type,
                    },
                },
            )
        )
        if cancelled():
            raise InterruptedError("Drive upload cancelled")
        owner.proc_bytes = base + size
        return owner.G_DRIVE_DIR_BASE_DOWNLOAD_URL.format(folder_id)
    except Exception:
        try:
            owner.service.files().update(
                fileId=folder_id, supportsAllDrives=True, body={"trashed": True}
            ).execute(num_retries=3)
        except Exception:
            LOGGER.exception("Could not trash incomplete Drive folder %s", folder_id)
        raise
    finally:
        owner._part_progress = None
