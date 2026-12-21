"""Regression checks for the optional loopback port diagnostics."""
import unittest

from run import time_wait


class PortCountTest(unittest.TestCase):
    def test_distinguishes_client_and_listener_time_wait(self):
        for sep in (".", ":"):
            listener = f"127.0.0.1{sep}54321"
            first = f"127.0.0.1{sep}50123"
            other = f"127.0.0.1{sep}50124"
            lines = [
                "Active Internet connections",
                f"tcp4 0 0 {first} {listener} TIME_WAIT",
                f"tcp4 0 0 {other} {listener} TIME_WAIT",
                f"tcp4 0 0 {listener} {other} TIME_WAIT",
                f"tcp4 0 0 {listener} {first} ESTABLISHED",
                f"tcp4 0 0 {first} {other} TIME_WAIT",
                f"tcp4 0 0 192.0.2.1{sep}50000 {listener} TIME_WAIT",
            ]
            self.assertEqual(time_wait(lines, "54321"), (2, 1))
