import unittest

from scale import build, summarize, verify


def fixture(n=100):
    resource = dict(seconds=16, memory_bytes=[2**20]*32, cpu_us=8_000_000)
    return dict(trial=1, clients=n, engine="delta", verified_rows=100000, join_us=30000,
                driver=resource, server=resource, database=resource, statement_calls=60,
                statement_rows=1010, rounds=[
                    dict(revision=i, change={0: "batch", 5: "move"}.get(i % 6, "status"),
                         receipt_us=list(range(1, n+1)), json_bytes=n*110, write_us=100)
                    for i in range(2, 32)])


class Measurements(unittest.TestCase):
    def test_metrics(self):
        for n in (100, 1000, 2000):
            case = fixture(n)
            verify(case, 1, n, "delta")
            result = summarize(case)
            self.assertEqual(result["status"]["p95"], n*95/100000)
            self.assertEqual(result["move"]["last"], n/1000)
            self.assertEqual(result["batch"]["bytes"], 110)
            self.assertEqual(result["run"]["server_cpu"], 50)

    def test_reject_missing_data(self):
        case = fixture()
        case["rounds"][10]["receipt_us"].pop()
        with self.assertRaises(ValueError):
            verify(case, 1, 100, "delta")
        with self.assertRaises(KeyError):
            build({})
