from googleapiclient.errors import HttpError
from googleapiclient.http import MediaFileUpload
from json import loads as json_loads
from logging import getLogger
from os import path as ospath, listdir, remove
from time import monotonic
from tenacity import (
    retry,
    wait_exponential,
    stop_after_attempt,
    retry_if_exception_type,
    RetryError,
)

from ....core.config_manager import Config
from ...ext_utils.bot_utils import async_to_sync, SetInterval
from ...ext_utils.files_utils import get_mime_type
from .helper import GoogleDriveHelper
from .split_upload import upload_split

LOGGER = getLogger(__name__)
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
        self._split = Config.GDRIVE_SPLIT_UPLOAD and not getattr(
            listener, "original_drive_upload", False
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
        if self._split:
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
                    in_dir=False,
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
                result = self._upload_dir(self._path, dir_id)
                if result is None:
                    raise ValueError("Upload has been manually cancelled!")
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

    def _upload_dir(self, input_directory, dest_id):
        list_dirs = listdir(input_directory)
        if len(list_dirs) == 0:
            return dest_id
        new_id = None
        for item in list_dirs:
            current_file_name = ospath.join(input_directory, item)
            if ospath.isdir(current_file_name):
                current_dir_id = self.create_directory(item, dest_id)
                new_id = self._upload_dir(current_file_name, current_dir_id)
                self.total_folders += 1
            else:
                mime_type = get_mime_type(current_file_name)
                file_name = current_file_name.split("/")[-1]
                self.sa_count = 1
                self._upload_file(current_file_name, file_name, mime_type, dest_id)
                self.total_files += 1
                new_id = dest_id
            if self.listener.is_cancelled:
                break
        return new_id

    def _upload_file(self, file_path, file_name, mime_type, dest_id, in_dir=True):
        if not self._split or ospath.getsize(file_path) < MIN_SPLIT_SIZE:
            return self._upload_native(file_path, file_name, mime_type, dest_id, in_dir)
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
    def _upload_native(self, file_path, file_name, mime_type, dest_id, in_dir=True):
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

            drive_file = (
                self.service.files()
                .get(fileId=response["id"], supportsAllDrives=True)
                .execute()
            )
            return self.G_DRIVE_BASE_DOWNLOAD_URL.format(drive_file.get("id"))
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
                                in_dir,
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
        # A single-chunk upload may finish between progress updates. Count
        # its remaining bytes before the next file starts in a mixed folder.
        self.proc_bytes += file_size - self.file_processed_bytes
        self.file_processed_bytes = 0
        if not Config.IS_TEAM_DRIVE:
            self.set_permission(response["id"])
        if not in_dir:
            drive_file = (
                self.service.files()
                .get(fileId=response["id"], supportsAllDrives=True)
                .execute()
            )
            return self.G_DRIVE_BASE_DOWNLOAD_URL.format(drive_file.get("id"))
        return
