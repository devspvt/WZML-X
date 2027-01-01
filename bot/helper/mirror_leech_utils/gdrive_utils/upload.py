from concurrent.futures import ThreadPoolExecutor, as_completed
from json import loads as json_loads
from logging import getLogger
from os import listdir, remove
from os import path as ospath
from threading import Event, Lock
from time import monotonic

from googleapiclient.errors import HttpError
from googleapiclient.http import MediaFileUpload
from tenacity import (
    RetryError,
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from ....core.config_manager import Config
from ...ext_utils.bot_utils import SetInterval, async_to_sync
from ...ext_utils.files_utils import get_mime_type
from .helper import GoogleDriveHelper
from .split_upload import PartReader, send_media, upload_client, upload_split

LOGGER = getLogger(__name__)
FOLDER_WORKERS = 8
MIN_SPLIT_SIZE = 100 * 1024 * 1024  # 100 MB in the bot’s size display


class GoogleDriveUpload(GoogleDriveHelper):
    def __init__(self, listener, path):
        self.listener = listener
        self._updater = None
        self._path = path
        self._is_errored = False
        super().__init__()
        self.is_uploading = True
        self._started = monotonic()
        self._part_progress = None
        self._split = (
            Config.GDRIVE_SPLIT_UPLOAD
            and not getattr(listener, "original_drive_upload", False)
            and not getattr(listener, "extract", False)
        )

    @property
    def processed_bytes(self):
        progress = self._part_progress
        if progress is None:
            return self.proc_bytes
        base, positions = progress
        return base + sum(positions)

    @property
    def speed(self):
        if self._split or self._part_progress is not None:
            elapsed = monotonic() - self._started
            return self.processed_bytes / elapsed if elapsed else 0
        return super().speed

    def user_setting(self):
        if self.listener.up_dest.startswith("mtp:"):
            self.token_path = f"tokens/{self.listener.user_id}.pickle"
            self.listener.up_dest = self.listener.up_dest.replace("mtp:", "", 1)
            self.use_sa = False
        elif self.listener.up_dest.startswith("tp:"):
            self.listener.up_dest = self.listener.up_dest.replace("tp:", "", 1)
            self.use_sa = False
        elif self.listener.up_dest.startswith("sa:"):
            self.listener.up_dest = self.listener.up_dest.replace("sa:", "", 1)
            self.use_sa = True

    def upload(self):
        self.user_setting()
        LOGGER.info(f"Uploading: {self._path}")
        self._updater = SetInterval(self.update_interval, self.progress)
        dir_id = None
        mime_type = None
        try:
            self.service = self.authorize()
            if ospath.isfile(self._path):
                mime_type = get_mime_type(self._path)
                link = self._upload_file(
                    self._path,
                    self.listener.name,
                    mime_type,
                    self.listener.up_dest,
                )
                if self.listener.is_cancelled:
                    return
                if link is None:
                    raise ValueError("Upload has been manually cancelled")
                LOGGER.info(f"Uploaded To G-Drive: {self._path}")
            else:
                mime_type = "Folder"
                dir_id = self.create_directory(
                    ospath.basename(ospath.abspath(self.listener.name)),
                    self.listener.up_dest,
                )
                self._upload_dir(self._path, dir_id)
                link = self.G_DRIVE_DIR_BASE_DOWNLOAD_URL.format(dir_id)
                if self.listener.is_cancelled:
                    return
                LOGGER.info(f"Uploaded To G-Drive: {self.listener.name}")
        except Exception as err:
            if self.listener.is_cancelled:
                return
            if isinstance(err, RetryError):
                LOGGER.info(f"Total Attempts: {err.last_attempt.attempt_number}")
                err = err.last_attempt.exception()
            err = str(err).replace(">", "").replace("<", "")
            LOGGER.error(err)
            self._is_errored = True
            async_to_sync(self.listener.on_upload_error, err)
        finally:
            self._updater.cancel()
            if self.listener.is_cancelled and not self._is_errored:
                if mime_type == "Folder" and dir_id:
                    LOGGER.info("Deleting uploaded data from Drive...")
                    self.service.files().delete(
                        fileId=dir_id, supportsAllDrives=True
                    ).execute()
                return
            elif self._is_errored:
                return
            if Config.DRIVE_CATEGORY_SA and self.listener.up_dest != Config.GDRIVE_ID:
                target_id = (
                    dir_id if mime_type == "Folder" else self.get_id_from_url(link)
                )
                if target_id:
                    try:
                        self.add_permission_user(target_id, Config.DRIVE_CATEGORY_SA)
                        LOGGER.info(
                            f"Added DRIVE_CATEGORY_SA permission on {target_id}"
                        )
                    except Exception as e:
                        LOGGER.error(f"Failed to add DRIVE_CATEGORY_SA permission: {e}")
            async_to_sync(
                self.listener.on_upload_complete,
                link,
                self.total_files,
                self.total_folders,
                mime_type,
                dir_id=self.get_id_from_url(link),
            )
            return

    def _folder_files(self, directory, parent, cancelled):
        for name in listdir(directory):
            if cancelled():
                return
            path = ospath.join(directory, name)
            if ospath.isdir(path):
                child = self.create_directory(name, parent)
                self.total_folders += 1
                yield from self._folder_files(path, child, cancelled)
            else:
                yield path, name, parent

    def _upload_dir(self, input_directory, dest_id):
        stop = Event()
        lock = Lock()
        positions = [0] * FOLDER_WORKERS

        def cancelled():
            return stop.is_set() or self.listener.is_cancelled

        files = self._folder_files(input_directory, dest_id, cancelled)

        def worker(index):
            client = None
            try:
                while not cancelled():
                    # Only traversal and folder creation use the parent Drive client.
                    with lock:
                        item = next(files, None)
                    if item is None or cancelled():
                        return
                    if client is None:
                        client = upload_client(self)
                    client.sa_count = 1
                    path, name, parent = item
                    base = positions[index]

                    def report(position, offset=base):
                        positions[index] = max(positions[index], offset + position)

                    metadata = {
                        "name": name,
                        "parents": [parent],
                        "description": Config.GD_DESP,
                        "mimeType": get_mime_type(path),
                    }
                    size = ospath.getsize(path)
                    with open(path, "rb") as source:
                        reader = PartReader(source, 0, size, cancelled, report)
                        result = send_media(client, metadata, reader)
                    if not result.get("id") or int(result["size"]) != size:
                        raise ValueError(f"Drive returned a different size for {name}")
                    if cancelled():
                        return
                    if not Config.IS_TEAM_DRIVE:
                        client.set_permission(result["id"])
                    try:
                        remove(path)
                    except OSError:
                        LOGGER.warning("Unable to remove uploaded file %s", path)
                    with lock:
                        self.total_files += 1
            finally:
                if client is not None:
                    client.service.close()

        self._part_progress = (self.proc_bytes, positions)
        try:
            with ThreadPoolExecutor(max_workers=FOLDER_WORKERS) as pool:
                jobs = [pool.submit(worker, i) for i in range(FOLDER_WORKERS)]
                try:
                    for job in as_completed(jobs):
                        job.result()
                except Exception:
                    stop.set()
                    raise
            self.proc_bytes += sum(positions)
        finally:
            self._part_progress = None

    def _upload_file(self, file_path, file_name, mime_type, dest_id):
        if not self._split or ospath.getsize(file_path) < MIN_SPLIT_SIZE:
            return self._upload_native(file_path, file_name, mime_type, dest_id)
        link = upload_split(
            self,
            file_path,
            file_name,
            mime_type,
            dest_id,
            Config.GD_DESP,
            Config.IS_TEAM_DRIVE,
        )
        try:
            remove(file_path)
        except OSError:
            LOGGER.warning("Unable to remove uploaded file %s", file_path)
        return link

    @retry(
        wait=wait_exponential(multiplier=2, min=3, max=6),
        stop=stop_after_attempt(3),
        retry=retry_if_exception_type(Exception),
    )
    def _upload_native(self, file_path, file_name, mime_type, dest_id):
        file_metadata = {
            "name": file_name,
            "description": Config.GD_DESP,
            "mimeType": mime_type,
        }
        if dest_id is not None:
            file_metadata["parents"] = [dest_id]

        file_size = ospath.getsize(file_path)
        if file_size == 0:
            media_body = MediaFileUpload(file_path, mimetype=mime_type, resumable=False)
            response = (
                self.service.files()
                .create(
                    body=file_metadata, media_body=media_body, supportsAllDrives=True
                )
                .execute()
            )
            if not Config.IS_TEAM_DRIVE:
                self.set_permission(response["id"])

            return self.G_DRIVE_BASE_DOWNLOAD_URL.format(response["id"])
        media_body = MediaFileUpload(
            file_path, mimetype=mime_type, resumable=True, chunksize=100 * 1024 * 1024
        )

        drive_file = self.service.files().create(
            body=file_metadata, media_body=media_body, supportsAllDrives=True
        )
        response = None
        while response is None and not self.listener.is_cancelled:
            try:
                self.status, response = drive_file.next_chunk(num_retries=5)
            except HttpError as err:
                if err.resp.get("content-type", "").startswith("application/json"):
                    reason = (
                        json_loads(err.content)
                        .get("error")
                        .get("errors")[0]
                        .get("reason")
                    )
                    if reason not in [
                        "userRateLimitExceeded",
                        "dailyLimitExceeded",
                    ]:
                        raise err
                    if self.use_sa:
                        if self.sa_count >= self.sa_number:
                            LOGGER.info(
                                f"Reached maximum number of service accounts switching, which is {self.sa_count}"
                            )
                            raise err
                        else:
                            if self.listener.is_cancelled:
                                return
                            self.switch_service_account()
                            LOGGER.info(f"Got: {reason}, Trying Again...")
                            self.proc_bytes -= self.file_processed_bytes
                            self.file_processed_bytes = 0
                            self.status = None
                            return self._upload_native(
                                file_path,
                                file_name,
                                mime_type,
                                dest_id,
                            )
                    else:
                        LOGGER.error(f"Got: {reason}")
                        raise err
                raise err
        if self.listener.is_cancelled:
            return
        try:
            remove(file_path)
        except Exception:
            pass
        # A single-chunk upload may finish between progress updates.
        self.proc_bytes += file_size - self.file_processed_bytes
        self.file_processed_bytes = 0
        if not Config.IS_TEAM_DRIVE:
            self.set_permission(response["id"])
        return self.G_DRIVE_BASE_DOWNLOAD_URL.format(response["id"])
