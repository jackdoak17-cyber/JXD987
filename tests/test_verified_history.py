import unittest
from types import SimpleNamespace
from unittest.mock import Mock
from scripts.verified_history import check_revision, compare, FIELDS, WithinTransaction


class History(unittest.TestCase):
    def setUp(self):
        self.worker = Mock(DEFAULT_STABLE_CONFIRMATION_MINUTES=15)
        self.worker.normalized_provider_hash.return_value = 'confirmed'
        self.worker.provider_fixture_keys.return_value = {(1, 5), (2, 6)}
        self.worker.assess_provider_payload.return_value = SimpleNamespace(finished=True, status='ready')
        self.raw = {'scores': [{'participant_id': t, 'score': {'goals': 1}, 'description': 'CURRENT'} for t in (1, 2)]}
        self.old = SimpleNamespace(keys={(1, 5), (2, 6)})

    def check(self):
        check_revision(self.worker, self.raw, self.old, {1: 1, 2: 1}, 'confirmed', 1)

    def test_stable(self):
        self.check()

    def test_missing_or_swapped_identity(self):
        for keys in (None, {(1, 5)}, {(2, 5), (1, 6)}):
            self.worker.provider_fixture_keys.return_value = keys
            with self.assertRaises(ValueError):
                self.check()

    def test_changed_revision(self):
        self.worker.normalized_provider_hash.return_value = 'different'
        with self.assertRaises(ValueError):
            self.check()

    def test_score(self):
        self.raw['scores'][0]['score']['goals'] = 2
        with self.assertRaises(ValueError):
            self.check()

    def test_readback(self):
        cur = Mock()
        rows = {t: [dict.fromkeys(cols.split(','), 0)] for t, cols in FIELDS.items()}
        def setup():
            cur.fetchall.side_effect = [[tuple(r[0].values()) + (12,)] for r in rows.values()]
        setup()
        compare(cur, 1, rows, 12)
        setup()
        with self.assertRaises(ValueError):
            compare(cur, 1, rows, 13)
        setup()
        rows['fixture_player_statistics'][0]['value'] = None
        with self.assertRaises(ValueError):
            compare(cur, 1, rows)

    def test_failed_activation_cannot_commit(self):
        conn = Mock()
        with self.assertRaises(RuntimeError):
            WithinTransaction(conn).commit()
            raise RuntimeError('activation failed')
        conn.commit.assert_not_called()
