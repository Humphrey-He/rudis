"""Cloud-only standalone build.rs checks using isolated disposable Git fixtures."""

import datetime
import os
import pathlib
import subprocess
import tempfile
import unittest


class BuildScriptTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temporary = tempfile.TemporaryDirectory(prefix="rudis-build-script-")
        cls.root = pathlib.Path(cls.temporary.name)
        cls.binary = cls.root / "build-script"
        source = pathlib.Path(__file__).resolve().parent.parent / "build.rs"
        subprocess.check_call(["rustc", "--edition=2021", str(source), "-o", str(cls.binary)])

    @classmethod
    def tearDownClass(cls):
        cls.temporary.cleanup()

    def setUp(self):
        self.workspace = tempfile.TemporaryDirectory(prefix="fixture-", dir=self.root)
        self.addCleanup(self.workspace.cleanup)
        self.directory = pathlib.Path(self.workspace.name)
        self.environment = {
            **os.environ, "PROFILE": "release", "TARGET": "x86_64-unknown-linux-gnu",
            "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull,
        }

    def git(self, *args, cwd=None):
        return subprocess.check_output(
            ["git", "-c", "user.name=Rudis CI fixture", "-c", "user.email=ci@example.invalid", *args],
            cwd=cwd or self.directory, env=self.environment, text=True,
            stderr=subprocess.DEVNULL,
        ).strip()

    def repository(self):
        self.git("init", "--quiet")
        (self.directory / "tracked.txt").write_text("initial\n")
        self.git("add", "tracked.txt")
        self.git("commit", "--quiet", "-m", "fixture")

    def build(self, cwd=None, environment=None):
        result = subprocess.check_output(
            [str(self.binary)], cwd=cwd or self.directory,
            env=environment or self.environment, text=True,
        )
        fields, watched = {}, []
        for line in result.splitlines():
            if line.startswith("cargo:rustc-env="):
                key, value = line.removeprefix("cargo:rustc-env=").split("=", 1)
                fields[key] = value
            elif line.startswith("cargo:rerun-if-changed="):
                watched.append(line.removeprefix("cargo:rerun-if-changed="))
        return fields, watched

    def test_clean_repository_embeds_commit_and_watches_git_state(self):
        self.repository()
        fields, watched = self.build()
        full = self.git("rev-parse", "HEAD")
        self.assertEqual(fields["RUDIS_GIT_SHA"], full[:12])
        self.assertEqual(fields["RUDIS_GIT_SHA_FULL"], full)
        self.assertEqual(fields["RUDIS_GIT_DIRTY"], "false")
        self.assertEqual(fields["RUDIS_BUILD_PROFILE"], "release")
        self.assertEqual(fields["RUDIS_BUILD_TARGET"], "x86_64-unknown-linux-gnu")
        self.assertRegex(fields["RUDIS_BUILD_TIMESTAMP"], r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")
        datetime.datetime.strptime(fields["RUDIS_BUILD_TIMESTAMP"], "%Y-%m-%dT%H:%M:%SZ")
        paths = {(self.directory / p).resolve() for p in watched}
        self.assertIn((self.directory / ".git/HEAD").resolve(), paths)
        self.assertIn((self.directory / ".git/logs/HEAD").resolve(), paths)
        self.assertIn((self.directory / "tracked.txt").resolve(), paths)

    def test_dirty_tracked_and_untracked_files_are_detected(self):
        self.repository()
        tracked = self.directory / "tracked.txt"
        tracked.write_text("modified\n")
        self.assertEqual(self.build()[0]["RUDIS_GIT_DIRTY"], "true")
        tracked.write_text("initial\n")
        (self.directory / "untracked.txt").write_text("new\n")
        self.assertEqual(self.build()[0]["RUDIS_GIT_DIRTY"], "true")

    def test_watches_tracked_unicode_and_space_paths_without_git_quoting(self):
        self.repository()
        name = "中文 文件名.rs"
        (self.directory / name).write_text("// fixture\n", encoding="utf-8")
        self.git("add", "--", name)
        self.git("commit", "--quiet", "-m", "unicode filename")
        fields, watched = self.build()
        self.assertEqual(fields["RUDIS_GIT_DIRTY"], "false")
        paths = {(self.directory / path).resolve() for path in watched}
        self.assertIn((self.directory / name).resolve(), paths)

    def test_worktree_resolves_real_head_and_reflog_paths(self):
        self.repository()
        worktree = self.directory / "linked"
        self.git("worktree", "add", "--quiet", "--detach", str(worktree), "HEAD")
        fields, watched = self.build(cwd=worktree)
        self.assertEqual(fields["RUDIS_GIT_SHA_FULL"], self.git("rev-parse", "HEAD"))
        self.assertEqual(fields["RUDIS_GIT_DIRTY"], "false")
        resolved = {(worktree / p).resolve() for p in watched}
        for name in ("HEAD", "logs/HEAD"):
            expected = (worktree / self.git("rev-parse", "--git-path", name, cwd=worktree)).resolve()
            self.assertIn(expected, resolved)

    def test_missing_git_is_unknown_and_conservatively_dirty(self):
        empty_path = self.directory / "empty-path"
        empty_path.mkdir()
        fields, _ = self.build(environment={**self.environment, "PATH": str(empty_path), "PROFILE": "debug"})
        self.assertEqual(fields["RUDIS_GIT_SHA"], "unknown")
        self.assertEqual(fields["RUDIS_GIT_SHA_FULL"], "unknown")
        self.assertEqual(fields["RUDIS_GIT_DIRTY"], "true")
        self.assertEqual(fields["RUDIS_BUILD_PROFILE"], "debug")


if __name__ == "__main__":
    unittest.main(verbosity=2)
