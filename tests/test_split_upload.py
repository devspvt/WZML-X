"""Offline Drive API integration tests. No bot initialization or credentials."""

import ast
import json
import re
import sys
import unittest
from importlib import import_module
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier, get_ident
from types import ModuleType, SimpleNamespace
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from googleapiclient.discovery import build
from httplib2 import Response

ROOT = Path(__file__).resolve().parents[1]


def load_uploader():
    # Use the real Drive client and upload code without importing Telegram.
    modules = {}

    def stub(key, **attrs):
        mod = modules[key] = ModuleType(key)
        mod.__path__ = [str(ROOT.joinpath(*key.split(".")))]
        vars(mod).update(attrs)

    for key in (
        "bot",
        "bot.core",
        "bot.helper",
        "bot.helper.ext_utils",
        "bot.helper.mirror_leech_utils",
        "bot.helper.mirror_leech_utils.gdrive_utils",
    ):
        stub(key)
    cfg = SimpleNamespace(
        GDRIVE_SPLIT_UPLOAD=True,
        USE_SERVICE_ACCOUNTS=False,
        GD_DESP="test",
        IS_TEAM_DRIVE=True,
        DRIVE_CATEGORY_SA="",
    )
    stub("bot.core.config_manager", Config=cfg)
    stub("bot.helper.ext_utils.links_utils", is_gdrive_id=lambda s: False)
    stub(
        "bot.helper.ext_utils.bot_utils",
        async_to_sync=lambda f, *a, **kw: f(*a, **kw),
        SetInterval=lambda *args: SimpleNamespace(cancel=lambda: None),
    )
    stub(
        "bot.helper.ext_utils.files_utils",
        get_mime_type=lambda p: "application/octet-stream",
    )
    with patch.dict(sys.modules, modules):
        base = "bot.helper.mirror_leech_utils.gdrive_utils."
        return import_module(base + "upload"), import_module(base + "split_upload")


upload, split = load_uploader()


class Drive:
    def __init__(self):
        self.started = Barrier(8, timeout=10)
        self.parts = {}
        self.native = {}
        self.native_barrier = None
        self.folders = {}
        self.threads = set()
        self.fault = None
        self.resume = False
        self.prefix = b""
        self.sessions = {}

    def client(self, *args, **kwargs):
        return build("drive", "v3", http=self, cache_discovery=False)

    def close(self):
        pass

    def request(self, uri, method, body=None, headers=None, **kwargs):
        url = urlsplit(uri)
        query = parse_qs(url.query)
        if method == "PUT" or query.get("uploadType") == ["resumable"]:
            assert kwargs["connection_type"] is split.PartConnection
        else:
            assert "connection_type" not in kwargs

        def ok(payload, **headers):
            return Response(
                {"status": "200", "content-type": "application/json", **headers}
            ), json.dumps(payload).encode()

        if method == "POST" and "uploadType" not in query:
            key = "dir" + str(len(self.folders))
            self.folders[key] = json.loads(body)
            return ok({"id": key})
        if method == "PATCH":
            item = self.folders[url.path.split("/")[-1]]
            update = json.loads(body)
            if update.get("properties", {}).get("wzmlSplit") == "v1":
                assert len(self.parts) == 8
            item.update(update)
            return ok({"id": url.path.split("/")[-1]})
        if method == "POST" and query.get("uploadType") == ["multipart"]:
            if b'"wzmlPart"' not in body:
                meta = json.loads(re.search(rb"\{[^\r\n]+\}", body)[0])
                self.native[meta["name"]] = (meta, b"")
                return ok({"id": "empty", "size": "0"})
            index = re.search(rb'"wzmlPart":\s*"(\d)"', body)[1].decode()
            self.threads.add(get_ident())
            self.started.wait()
            self.parts[index] = b""
            return ok({"id": "part" + index, "size": "0"})
        if method == "POST" and query.get("uploadType") == ["resumable"]:
            meta = json.loads(body)
            if "properties" not in meta:
                self.threads.add(get_ident())
                key = "file-" + str(get_ident())
                self.sessions[key] = meta
                if self.native_barrier:
                    self.native_barrier.wait()
                return ok({}, location="https://example.invalid/upload/" + key)
            index = meta["properties"]["wzmlPart"]
            assert (
                self.folders[meta["parents"][0]]["properties"]["wzmlSplit"] == "pending"
            )
            self.threads.add(get_ident())
            self.sessions[index] = meta
            self.started.wait()
            return ok({}, location="https://example.invalid/upload/" + index)
        if method == "PUT":
            index = url.path.split("/")[-1]
            if self.fault and index == "3":
                self.fault()
            if self.resume and index == "2":
                if body is None or body == b"":
                    return Response({"status": "308", "range": "bytes=0-36"}), b""
                if not self.prefix:
                    self.prefix = body.read(37)
                    raise ConnectionResetError("interrupted")
                assert headers["Content-Range"].startswith("bytes 37-")
            buf = BytesIO()
            while block := body.read(11):
                buf.write(block)
            data = buf.getvalue()
            assert len(data) == int(headers["Content-Length"])
            if index.startswith("file-"):
                meta = self.sessions[index]
                self.native[meta["name"]] = (meta, data)
                return ok({"id": index, "size": str(len(data))})
            if index == "2":
                data = self.prefix + data
            self.parts[index] = data
            return ok({"id": "part" + index, "size": str(len(data))})
        raise AssertionError((method, url.path, query))


class SplitTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "café #1.mp4"
        self.payload = bytes(range(251)) * 127
        self.path.write_bytes(self.payload)
        self.drive = Drive()
        self.listener = SimpleNamespace(
            up_dest="root",
            name=self.path.name,
            is_cancelled=False,
            original_drive_upload=False,
            on_upload_complete=self.complete,
            on_upload_error=self.fail,
        )
        self.link = None
        auth = patch.object(upload.GoogleDriveHelper, "authorize", self.drive.client)
        auth.start()
        self.addCleanup(auth.stop)

    def complete(self, link, *args, **kwargs):
        self.link = link
        self.result = args

    def test_part_connection(self):
        conn = split.PartConnection("www.googleapis.com", timeout=31)
        self.assertEqual(conn.blocksize, 1024**2)
        self.assertEqual(conn.timeout, 31)
        writes = []
        conn.sock = SimpleNamespace(sendall=writes.append)
        payload = bytes(range(251)) * 9000
        conn.send(BytesIO(payload))
        self.assertEqual(
            [len(b) for b in writes], [1048576, 1048576, len(payload) - 2097152]
        )
        self.assertEqual(b"".join(writes), payload)

    @patch.object(upload, "MIN_SPLIT_SIZE", 0)
    def test_parallel(self):
        task = upload.GoogleDriveUpload(self.listener, str(self.path))
        task.upload()
        self.assertEqual(len(self.drive.threads), 8)
        self.assertEqual(
            b"".join(self.drive.parts[str(i)] for i in range(1, 9)), self.payload
        )
        self.assertEqual(self.link, "https://drive.google.com/drive/folders/dir0")
        self.assertEqual(self.drive.folders["dir0"]["name"], self.path.name)
        self.assertEqual(
            self.drive.folders["dir0"]["properties"],
            {
                "wzmlSplit": "v1",
                "wzmlParts": "8",
                "wzmlSize": str(len(self.payload)),
                "wzmlMime": "application/octet-stream",
            },
        )
        self.assertEqual(task.processed_bytes, len(self.payload))
        self.assertFalse(self.path.exists())

    @patch.object(upload, "MIN_SPLIT_SIZE", 0)
    def test_tiny(self):
        for payload in (b"", b"a", b"bc", b"xyz"):
            self.path.write_bytes(payload)
            self.drive.parts.clear()
            upload.GoogleDriveUpload(self.listener, str(self.path)).upload()
            self.assertEqual(len(self.drive.parts), 8)
            self.assertEqual(
                b"".join(self.drive.parts[str(i)] for i in range(1, 9)), payload
            )

    def test_resume(self):
        self.drive.resume = True
        with patch.object(split, "sleep", lambda seconds: None):
            self.test_parallel()
        self.assertEqual(len(self.drive.prefix), 37)

    @patch.object(upload, "MIN_SPLIT_SIZE", 0)
    def test_nested(self):
        root = self.path.parent
        nested = root / "nested"
        nested.mkdir()
        self.path.rename(nested / self.path.name)
        self.listener.name = "collection"
        task = upload.GoogleDriveUpload(self.listener, str(root))
        task.upload()
        self.assertEqual(len(self.drive.folders), 2)
        self.assertEqual(self.drive.folders["dir1"]["parents"], ["dir0"])
        meta, data = self.drive.native[self.path.name]
        self.assertEqual(meta["parents"], ["dir1"])
        self.assertEqual(data, self.payload)
        self.assertFalse(self.drive.parts)
        self.assertEqual(self.result, (1, 1, "Folder"))
        self.assertEqual(self.link, "https://drive.google.com/drive/folders/dir0")

    @patch.object(upload, "MIN_SPLIT_SIZE", 0)
    def test_failed_and_cancelled(self):
        def fail():
            raise ValueError("simulated transfer failure")

        for cancel in (False, True):
            self.drive = Drive()
            self.drive.fault = (
                (lambda: setattr(self.listener, "is_cancelled", True))
                if cancel
                else fail
            )
            with patch.object(upload.GoogleDriveHelper, "authorize", self.drive.client):
                task = upload.GoogleDriveUpload(self.listener, str(self.path))
                task.service = self.drive.client()
                with self.assertRaises((ValueError, InterruptedError)):
                    task._upload_file(
                        str(self.path), self.path.name, "text/plain", "root"
                    )
            self.assertTrue(self.drive.folders["dir0"]["trashed"])
            self.assertTrue(self.path.exists())
            self.assertEqual(task.processed_bytes, 0)

    def test_split_threshold(self):
        limit = 100 * 1024 * 1024
        for size in (0, 358, 53226, limit - 1, limit, limit + 1):
            with self.subTest(size=size):
                with self.path.open("wb") as f:
                    f.truncate(size)
                task = upload.GoogleDriveUpload(self.listener, str(self.path))
                with (
                    patch.object(
                        task, "_upload_native", return_value="native"
                    ) as native,
                    patch.object(upload, "upload_split", return_value="split") as parts,
                ):
                    link = task._upload_file(
                        str(self.path), self.path.name, "video/mp4", "root"
                    )
                    self.assertEqual(link, "native" if size < limit else "split")
                    self.assertEqual(native.call_count, int(size < limit))
                    self.assertEqual(parts.call_count, int(size >= limit))

    def test_mixed_nested_folder(self):
        root = self.path.parent
        nested = root / "nested"
        nested.mkdir()
        (nested / "poster.jpg").write_bytes(b"poster")
        (root / "notes.txt").write_bytes(b"text")
        task = upload.GoogleDriveUpload(self.listener, str(root))
        (root / "empty.txt").touch()
        with patch.object(upload, "MIN_SPLIT_SIZE", len(self.payload)):
            task.upload()
        self.assertEqual(self.result, (4, 1, "Folder"))
        self.assertFalse(self.drive.parts)
        self.assertEqual(
            {name: data for name, (_, data) in self.drive.native.items()},
            {
                self.path.name: self.payload,
                "notes.txt": b"text",
                "poster.jpg": b"poster",
                "empty.txt": b"",
            },
        )
        self.assertEqual(task.processed_bytes, len(self.payload) + 10)

    @patch.object(upload, "MIN_SPLIT_SIZE", 1)
    def test_eight_native_transfers_across_subfolders(self):
        root = self.path.parent
        nested = root / "nested"
        nested.mkdir()
        for i in range(15):
            ((root if i < 4 else nested) / f"file{i}").write_bytes(self.payload)
        self.drive.native_barrier = Barrier(8, timeout=5)
        task = upload.GoogleDriveUpload(self.listener, str(root))
        task.upload()
        self.assertEqual(len(self.drive.threads), 8)
        self.assertEqual(len(self.drive.native), 16)
        self.assertTrue(
            all(data == self.payload for _, data in self.drive.native.values())
        )
        self.assertFalse(self.drive.parts)
        self.assertEqual(task.processed_bytes, 16 * len(self.payload))
        self.assertEqual(self.result, (16, 1, "Folder"))

    @patch.object(upload, "MIN_SPLIT_SIZE", 1)
    def test_extracted_one_large_file(self):
        self.listener.extract = True
        self.listener.name = "archive"
        task = upload.GoogleDriveUpload(self.listener, str(self.path.parent))
        task.upload()
        self.assertEqual(len(self.drive.folders), 1)
        self.assertEqual(self.drive.folders["dir0"]["name"], "archive")
        self.assertEqual(self.drive.native[self.path.name][1], self.payload)
        self.assertFalse(self.drive.parts)
        self.assertEqual(self.result, (1, 0, "Folder"))

    def test_extracted_tree_keeps_all_folders(self):
        root = self.path.parent
        nested = root / "archive" / "season"
        nested.mkdir(parents=True)
        self.path.rename(nested / self.path.name)
        (nested / "notes.txt").write_bytes(b"notes")
        self.listener.extract = "password"
        self.listener.name = "archive"
        task = upload.GoogleDriveUpload(self.listener, str(root))
        with patch.object(upload, "MIN_SPLIT_SIZE", 1):
            task.upload()
        self.assertEqual(self.result, (2, 2, "Folder"))
        self.assertEqual(
            [(item["name"], item["parents"]) for item in self.drive.folders.values()],
            [("archive", ["root"]), ("archive", ["dir0"]), ("season", ["dir1"])],
        )
        for meta, _ in self.drive.native.values():
            self.assertEqual(meta["parents"], ["dir2"])
        self.assertFalse(self.drive.parts)

    def test_folder_failure(self):
        errors = []
        self.listener.on_upload_error = errors.append
        task = upload.GoogleDriveUpload(self.listener, str(self.path.parent))
        with (
            patch.object(upload, "send_media", side_effect=ValueError("bad upload")),
            self.assertLogs(upload.LOGGER, level="ERROR"),
        ):
            task.upload()
        self.assertEqual(errors, ["bad upload"])
        self.assertIsNone(self.link)
        self.assertTrue(self.path.exists())

    def test_folder_cancellation(self):
        def cancel(*args):
            self.listener.is_cancelled = True
            raise InterruptedError("cancelled")

        task = upload.GoogleDriveUpload(self.listener, str(self.path.parent))
        with (
            patch.object(upload, "send_media", side_effect=cancel),
            self.assertRaises(InterruptedError),
        ):
            task._upload_dir(str(self.path.parent), "root")
        self.assertEqual(task.total_files, 0)
        self.assertTrue(self.path.exists())

    def test_original(self):
        for enabled, original in [(False, False), (False, True), (True, True)]:
            self.listener.original_drive_upload = original
            with patch.object(upload.Config, "GDRIVE_SPLIT_UPLOAD", enabled):
                task = upload.GoogleDriveUpload(self.listener, str(self.path))
                with patch.object(
                    task, "_upload_native", return_value="native"
                ) as native:
                    self.assertEqual(task._upload_file("p", "n", "m", "root"), "native")
                    native.assert_called_once()

    def test_offsets(self):
        for size in (0, 1, 2, 3, 4, 5, 7, 8, 9, 11, 100, 999, 10485760003):
            spans = list(split.ranges(size))
            self.assertEqual(len(spans), 8)
            self.assertEqual(sum(n for _, n in spans), size)
            self.assertEqual(
                [i for i, _ in spans], [sum(n for _, n in spans[:x]) for x in range(8)]
            )
        with self.path.open("rb") as f:
            reader = split.PartReader(f, 11, 27, lambda: False, lambda _: None)
            self.assertEqual(reader.read(500), self.payload[11:38])
            reader.seek(-3, 2)
            self.assertEqual(reader.read(), self.payload[35:38])
            with self.assertRaises(ValueError):
                reader.seek(28)

    def parse_command(self, command):
        tree = ast.parse((ROOT / "bot/helper/ext_utils/bot_utils.py").read_text())
        fn = next(f for f in tree.body if getattr(f, "name", None) == "arg_parser")
        ns = {
            "Config": SimpleNamespace(
                DISABLE_BULK=False, DISABLE_MULTI=False, DISABLE_SEED=False
            )
        }
        # Load only this local function, avoiding bot initialization.
        exec(compile(ast.Module([fn], []), "bot_utils.py", "exec"), ns)  # noqa: S102
        args = {"link": "", "-og": False, "-n": ""}
        ns["arg_parser"](command.split(" ")[1:], args)
        return args

    def test_original_reply(self):
        for command in ("/m1", "/mirror1", "/qm1", "/y1"):
            for flag in ("-og", "--og", "—og", "–og"):
                with self.subTest(command=command, flag=flag):
                    args = self.parse_command(f"{command} {flag}")
                    # An empty link lets the handler use the replied-to message.
                    self.assertEqual(args, {"link": "", "-og": True, "-n": ""})
                    self.listener.original_drive_upload = args["-og"]
                    task = upload.GoogleDriveUpload(self.listener, str(self.path))
                    self.assertFalse(task._split)
        self.assertEqual(self.parse_command("/m1   -og ")["link"], "")

    def test_original_flag_position(self):
        for cmd in (
            "/m1 url -og -n my file.mkv",
            "/m1 -og url -n my file.mkv",
            "/m1 url -n my file.mkv -og",
            "/m1 url -n my file.mkv —og",
        ):
            self.assertEqual(
                self.parse_command(cmd),
                {"link": "url", "-og": True, "-n": "my file.mkv"},
            )

    def test_original_flag_must_be_standalone(self):
        url = "https://example.org/movie-og.mkv?value=--og"
        self.assertEqual(
            self.parse_command(f"/m1 {url} -n movie-og.mkv"),
            {"link": url, "-og": False, "-n": "movie-og.mkv"},
        )
        self.assertFalse(self.parse_command("/m1")["-og"])
