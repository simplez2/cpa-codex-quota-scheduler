"""Offline checks for the 1Panel publication gate; never build or push an image."""
import importlib.util
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("image_prepare", ROOT / "integration/images/prepare.py")
images = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(images)


class ImageChannelTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.destination = root / "source"
        self.output = root / "outputs"
        self.summary = root / "summary"
        self.enterContext(patch.dict(os.environ, GITHUB_OUTPUT=str(self.output), GITHUB_STEP_SUMMARY=str(self.summary)))
        self.enterContext(patch("builtins.print"))
        self.latest = self.enterContext(patch.object(images, "latest_cpa"))
        self.git = self.enterContext(patch.object(images, "run", side_effect=self.fake_git))
        self.manifest = json.loads((ROOT / "integration/continuity-host-patch-v8.0.73.json").read_text())
        self.tag = self.manifest["upstream_tag"]
        self.commit = self.manifest["upstream_commit"]
        self.latest.return_value = "v99.0.0"

    def fake_git(self, *args, cwd=None):
        if "clone" in args:
            self.destination.mkdir()
            (self.destination / "Dockerfile").write_text(
                'ARG VERSION=dev\nCMD ["./CLIProxyAPI"]\nENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]\n'
            )
        if "rev-parse" in args:
            return self.commit

    def invoke(self, version="latest", kind="cpa"):
        images.prepare(kind, self.destination, version, latest_channel=True)
        return dict(line.split("=", 1) for line in self.output.read_text().splitlines())

    def test_unverified_latest_defers_before_clone(self):
        self.assertEqual(self.invoke(), {"status": "deferred", "publish": "false"})
        self.git.assert_not_called()
        self.assertIn("v99.0.0", self.summary.read_text())
        self.assertIn(self.tag, self.summary.read_text())

    def test_current_verified_release_can_publish(self):
        self.latest.return_value = self.tag
        result = self.invoke()
        self.assertEqual(result["publish"], "true")
        self.assertEqual(result["commit"], self.commit)
        self.assertEqual(result["source"], str(self.destination))
        self.assertTrue(any("--check" in call.args for call in self.git.call_args_list))

    def test_pinned_older_version_is_validation_only(self):
        result = self.invoke(self.tag)
        self.assertEqual(result["publish"], "false")
        self.assertIn("source", result)

    def test_explicit_unverified_current_version_is_validation_only(self):
        self.assertEqual(self.invoke("v99.0.0")["publish"], "false")

    def test_keeper_does_not_query_cpa(self):
        self.commit = "9db74cfc380d11064af80cf1626efd6e3d068217"
        self.assertEqual(self.invoke(kind="keeper")["publish"], "true")
        self.latest.assert_not_called()

    def test_moved_tag_still_fails(self):
        self.latest.return_value = self.tag
        self.commit = "0" * 40
        with self.assertRaisesRegex(ValueError, "verified base"):
            self.invoke()
        self.assertFalse(self.output.exists())

    def test_bad_release_metadata_still_fails(self):
        self.latest.return_value = "v9.0.0-rc1"
        with self.assertRaisesRegex(ValueError, "stable version"):
            self.invoke()
        self.assertFalse(self.output.exists())

    def test_release_lookup_failure_is_not_deferred(self):
        self.latest.side_effect = TimeoutError
        with self.assertRaises(TimeoutError):
            self.invoke()
        self.assertFalse(self.output.exists())

    def test_verified_patch_failure_is_not_deferred(self):
        self.latest.return_value = self.tag

        def broken_apply(*args, cwd=None):
            if "--check" in args:
                raise RuntimeError("git apply --check failed")
            return self.fake_git(*args, cwd=cwd)

        self.git.side_effect = broken_apply
        with self.assertRaisesRegex(RuntimeError, "git apply"):
            self.invoke()
        self.assertFalse(self.output.exists())

    def test_broken_checksum_is_not_deferred(self):
        with patch.object(Path, "read_bytes", return_value=b"damaged patch"):
            with self.assertRaisesRegex(ValueError, "checksum mismatch"):
                self.invoke()
        self.assertFalse(self.output.exists())
