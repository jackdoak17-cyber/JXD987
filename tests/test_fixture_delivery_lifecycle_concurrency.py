"""Run after the isolated tests/sql/fixture_delivery_lifecycle.sql replay."""
import os
import unittest

import psycopg2


DSN = os.environ.get("AUDIT04_FIXTURE_LIFECYCLE_URL")
RELEASE = "00000000-0000-0000-0000-000000000003"
ALGORITHM = "fixture-delivery-v7-strict-prematch"
PUBLISH = "select public.test_publish_fixture_release(%s,1,88,%s)"


@unittest.skipUnless(DSN, "isolated fixture lifecycle replay required")
class FixtureDeliveryLifecycleConcurrencyTests(unittest.TestCase):
    def test_stale_repeatable_read_publication_cannot_ignore_a_concurrent_metric_write(self):
        with psycopg2.connect(DSN) as first, psycopg2.connect(DSN) as second:
            first.set_session(isolation_level="REPEATABLE READ")
            with first.cursor() as publisher, second.cursor() as writer:
                publisher.execute("select current_database()")
                self.assertTrue(publisher.fetchone()[0].startswith("audit04_fixture_"))
                writer.execute("select public.test_fill_fixture_metrics(%s)", (RELEASE,))
                second.commit()
                publisher.execute("select count(*) from public.fixture_delivery_metrics where release_id=%s", (RELEASE,))
                self.assertEqual(publisher.fetchone(), (0,))
                with self.assertRaises(psycopg2.errors.SerializationFailure):
                    publisher.execute(PUBLISH, (RELEASE, ALGORITHM))
                first.rollback()
                publisher.execute(PUBLISH, (RELEASE, ALGORITHM))
                first.commit()
                writer.execute("select status from public.fixture_delivery_releases where id=%s", (RELEASE,))
                self.assertEqual(writer.fetchone(), ("published",))
                with self.assertRaises(psycopg2.errors.CheckViolation):
                    writer.execute(
                        "update public.fixture_delivery_metrics set source_max_starting_at=now() where release_id=%s",
                        (RELEASE,),
                    )
                second.rollback()
