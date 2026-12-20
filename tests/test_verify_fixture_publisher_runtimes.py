from pathlib import Path
import hashlib
import tempfile
import unittest

from scripts.verify_fixture_publisher_runtimes import ALGORITHM, CORE, DEDICATED, MANIFEST, PUBLISHER, verify_cron


class FixturePublisherRuntimeTests(unittest.TestCase):
    def test_recognizes_all_paths_and_rejects_old_core_bytes(self):
        admitted = (ALGORITHM + "\n").encode()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            core, dedicated, old = (root / name for name in ("core", "dedicated", "old"))

            def stage(runtime, content):
                (runtime / PUBLISHER.parent).mkdir(parents=True, exist_ok=True)
                (runtime / MANIFEST.parent).mkdir(parents=True, exist_ok=True)
                (runtime / PUBLISHER).write_bytes(content)
                (runtime / MANIFEST).write_text(f"{hashlib.sha1(content).hexdigest()}  {PUBLISHER}\n")

            for runtime in (core, dedicated):
                stage(runtime, admitted)
            stage(old, b'PROJECTION_ALGORITHM_VERSION = "fixture-delivery-v6-provider-placeholder"\n')
            fallback = f"FIXTURE_DELIVERY_RECOVERY_CORE_WRAPPER={core}{CORE} {dedicated}{DEDICATED}"
            cron = f"17 */6 * * * {core}{CORE}\n7 * * * * {fallback}\n2,12 * * * * {fallback} --on-source-revision\n"

            verify_cron(cron, admitted)
            with self.assertRaisesRegex(ValueError, "fallback core differs"):
                verify_cron(cron.replace(str(core), str(old), 1), admitted)
            with self.assertRaisesRegex(ValueError, "approved source or manifest"):
                verify_cron(cron.replace(str(core), str(old)), admitted)
            (core / MANIFEST).write_text("invalid entry\n")
            with self.assertRaisesRegex(ValueError, "approved source or manifest"):
                verify_cron(cron, admitted)
