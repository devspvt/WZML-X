import unittest
from pathlib import Path
from runpy import run_path

# Load the standalone URL helpers without starting Telegram.
drive_index_url = run_path(
    str(Path(__file__).resolve().parents[1] / "bot/helper/ext_utils/links_utils.py")
)["drive_index_url"]


class DriveIndexUrlTests(unittest.TestCase):
    def test_folder_lookup(self):
        for base in ("https://index.example/0:", "https://index.example/12:/"):
            for name in ("Season 1", "Renamed #2"):
                self.assertEqual(
                    drive_index_url(base, name, is_folder=True, folder_id="abc_123-xyz"),
                    base.rstrip("/") + "findpath?id=abc_123-xyz",
                )

    def test_path_links(self):
        base = "https://index.example/0:/"
        self.assertEqual(
            drive_index_url(base, "A #1.mkv", is_folder=False, folder_id="file"),
            base + "A%20%231.mkv",
        )
        for url, folder_id in (
            (base, None),
            (base, "invalid&id=2"),
            (base + "sub/", "folder"),
            ("https://index.example/", "folder"),
        ):
            self.assertEqual(
                drive_index_url(url, "A #1", is_folder=True, folder_id=folder_id),
                url + "A%20%231/",
            )
