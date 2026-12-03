import os
import pathlib
import tempfile
import unittest
from unittest import mock

import release_provenance as release


class CheckoutGuardTests(unittest.TestCase):
    def test_clean_checkout_uses_the_cargo_package_version(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = pathlib.Path(temporary)
            (root / "Cargo.toml").write_text(
                '[package]\nname = "rudis"\nversion = "2.0.7"\n\n'
                '[dependencies]\nother = { version = "9.9.9" }\n', encoding="utf-8"
            )
            with mock.patch.dict(os.environ, {"GITHUB_SHA": "a" * 40}):
                with mock.patch.object(release.subprocess, "check_output", side_effect=["a" * 40, ""]):
                    self.assertEqual(release.verify_checkout(root, "a" * 40), ("a" * 40, "2.0.7"))

    def test_dirty_checkout_rejected_before_reading_or_creating_outputs(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = pathlib.Path(temporary)
            with mock.patch.dict(os.environ, {"GITHUB_SHA": "a" * 40}):
                with mock.patch.object(release.subprocess, "check_output", side_effect=[
                    "a" * 40, "?? unrelated-untracked-file\n"
                ]):
                    with self.assertRaisesRegex(RuntimeError, "checkout is dirty"):
                        release.verify_checkout(root, "a" * 40)
            self.assertEqual(list(root.iterdir()), [])


if __name__ == "__main__":
    unittest.main()
