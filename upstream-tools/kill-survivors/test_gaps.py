#!/usr/bin/env python3
"""Tests for gaps.py, on made-up logs: n1 is a survivor of jgroups-rs, n2 one of JGroups, n3 was killed at 10 s. Each
sends message n at n * 100 ms. Run with `python3 -m unittest discover -s upstream-tools/kill-survivors`."""

import unittest

import gaps

KILLED = 10_000
N1, N2, N3 = "10.0.0.1", "10.0.0.2", "10.0.0.3"
KINDS = ("multicast", "unicast")


def got(numbers, sender, at=None):
    return [(n * 100 + 2 if at is None else at, f"got {kind} from {sender} {n}") for n in numbers for kind in KINDS]


def write(begun, ended, to, numbers=(), thread=7):
    messages = ",".join(f"{kind}:{n}" for n in numbers for kind in KINDS)
    return [(begun, f"writing {thread} {to}"), (ended, f"wrote {thread} {to} {messages}")]


def writes(numbers):
    """Each message as it is sent, to n1."""
    return [line for n in numbers for line in write(n * 100, n * 100 + 1, N1, [n])]


def connects(start, end):
    """Two seconds of connecting to the dead member, again and again."""
    lines = []
    for t in range(start, end, 2_000):
        lines += [(t, f"writing 7 {N3}"), (min(t + 1_999, end), f"failed 7 {N3}")]
    return lines


def log(address, *parts):
    lines = sorted((line for part in parts for line in part), key=lambda line: line[0])
    return gaps.Log([f"0 address {address}", *(f"{t} {text}" for t, text in lines)])


def verdict(n1, n2, kind1="rs", kind2="java"):
    line = gaps.report(KILLED, [("n1", kind1, n1), ("n2", kind2, n2)])
    words = line.split()
    return int(words[3]), words[5].rstrip(";")


ALL = range(250)
STALLED = range(110)  # what n2 sent before it stalled at 11 s


class Cause(unittest.TestCase):
    def jar(self, *parts, hears=ALL):
        return log(N2, got(hears, "n1"), *parts)

    def alone(self, *heard, at=18_050):
        return log(N1, *heard, [(at, "view 1 [n1]")])

    def excused(self, n1, n2, **kinds):
        self.assertEqual(verdict(n1, n2, **kinds), (1, "stalled-jar"))

    def fails(self, n1, n2, **kinds):
        self.assertEqual(verdict(n1, n2, **kinds), (1, "unexplained"))

    def test_no_view_of_one(self):
        n1 = log(N1, got(ALL, "n2"), [(12_000, "view 2 [n1, n2]")])
        self.assertEqual(verdict(n1, self.jar(writes(ALL))), (2, "none"))

    def test_jgroups_was_connecting_to_the_dead_member_up_to_the_view(self):
        n1 = self.alone(got(STALLED, "n2"))
        n2 = self.jar(writes(STALLED), connects(11_000, 19_000))
        self.excused(n1, n2)

    def test_two_survivors_of_jgroups_are_not_judged(self):
        n1 = self.alone(got(STALLED, "n2"))
        self.assertEqual(verdict(n1, self.jar(), kind1="java"), (1, "jgroups"))

    def test_a_write_that_has_not_ended_counts(self):
        n1 = self.alone(got(STALLED, "n2"))
        self.excused(n1, self.jar(writes(STALLED), connects(11_000, 17_000), [(17_000, f"writing 7 {N3}")]))

    def test_what_arrives_between_two_connects_is_no_answer(self):
        n1 = self.alone(got(range(100), "n2"), got(range(100, 170), "n2", at=17_002))
        between = write(17_000, 17_001, N1, range(100, 170))
        self.excused(n1, self.jar(writes(range(100)), connects(11_000, 17_000), between, connects(17_002, 19_000)))

    def test_what_arrives_between_two_connects_and_then_jgroups_does_nothing(self):
        n1 = self.alone(got(range(100), "n2"), got(range(100, 170), "n2", at=16_502))
        between = write(16_500, 16_501, N1, range(100, 170))
        self.fails(n1, self.jar(writes(range(100)), connects(11_000, 16_500), between))

    def test_what_arrives_between_two_connects_is_not_all_delivered(self):
        n1 = self.alone(got(range(100), "n2"), got(range(100, 109), "n2", at=17_002))
        between = write(17_000, 17_001, N1, range(100, 110))
        self.fails(n1, self.jar(writes(range(100)), connects(11_000, 17_000), between, connects(17_002, 19_000)))

    def between(self, at, *what):
        n1 = self.alone(got(STALLED, "n2"))
        frame = [(at, f"writing 7 {N1}"), (at + 1, f"wrote 7 {N1} {','.join(what)}")]
        return n1, self.jar(writes(STALLED), connects(11_000, at), frame, connects(at + 2, 19_000))

    def test_a_frame_shows_that_jgroups_is_alive_before_it_is_suspected(self):
        self.fails(*self.between(15_000))
        self.excused(*self.between(11_500))
        self.excused(*self.between(17_000))

    def test_jgroups_answered(self):
        self.fails(*self.between(17_000, "answer:0"))

    def test_jgroups_wrote_and_it_was_not_delivered(self):
        self.fails(self.alone(got(STALLED, "n2")), self.jar(writes(ALL)))

    def test_jgroups_wrote_between_two_connects_and_it_was_not_delivered(self):
        n1 = self.alone(got(STALLED, "n2"))
        between = write(15_000, 15_001, N1, [110])
        self.fails(n1, self.jar(writes(STALLED), connects(11_000, 15_000), between, connects(15_002, 19_000)))

    def test_jgroups_could_not_write_to_the_survivor(self):
        n1 = self.alone(got(STALLED, "n2"))
        self.fails(n1, self.jar(writes(STALLED), write(11_000, 19_000, N1, [110])))

    def test_both_stalled_one_after_the_other(self):
        n1 = self.alone(got(STALLED, "n2"))
        self.fails(n1, self.jar(writes(range(140)), connects(14_000, 19_000)))

    def test_both_stalled_at_once(self):
        n1 = self.alone(got(STALLED, "n2"))
        hears = [*range(110), *range(180, 250)]
        self.fails(n1, self.jar(writes(STALLED), connects(11_000, 19_000), hears=hears))

    def test_the_gap_ended_before(self):
        n1 = self.alone(got(range(106), "n2"), got(range(106, 150), "n2", at=15_001), got(range(150, 220), "n2"), at=22_050)
        n2 = self.jar(
            writes(range(106)), connects(10_600, 15_000), write(15_000, 15_001, N1, range(106, 150)), writes(range(151, 250))
        )
        self.fails(n1, n2)

    def test_the_silence_was_short(self):
        n1 = self.alone(got(range(150), "n2"))
        self.fails(n1, self.jar(writes(range(150)), connects(15_000, 19_000)))

    def test_jgroups_was_silent_and_did_nothing(self):
        self.fails(self.alone(got(STALLED, "n2")), self.jar(writes(STALLED)))

    def test_nothing_says_what_jgroups_did(self):
        n1 = self.alone(got(STALLED, "n2"))
        self.fails(n1, self.jar())
        n1.address = None
        self.fails(n1, self.jar(writes(STALLED), connects(11_000, 19_000)))

    def test_the_other_is_not_jgroups(self):
        n1 = self.alone(got(STALLED, "n2"))
        self.fails(n1, self.jar(writes(STALLED), connects(11_000, 19_000)), kind2="rs")

    def test_nothing_was_ever_heard(self):
        self.fails(self.alone(), self.jar(connects(11_000, 19_000)))

    def test_the_first_view_of_one_is_judged(self):
        n1 = self.alone(got(STALLED, "n2"))
        self.fails(n1, self.jar(writes(STALLED), connects(11_000, 19_000), [(17_000, "view 1 [n2]")]))


if __name__ == "__main__":
    unittest.main()
