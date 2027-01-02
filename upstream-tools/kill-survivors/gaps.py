#!/usr/bin/env python3
"""The survivors' traffic around one kill: gaps.py <killed at, ms> <a> <java|rs> <log of a> <b> <java|rs> <log of b>.

Prints, for each of the two survivors and each kind of message from the other, the longest time in the 15 s after the
kill with nothing new delivered, the smallest view either installed in that time, and, when that is a view of one, why:

- `jgroups`: both survivors are JGroups, so it says nothing of this crate;
- `stalled-jar`: the silence before it was the JGroups member's own. Its one sending thread was connecting to the dead
  member, which holds back its heartbeats, and then its answer to VERIFY_SUSPECT2;
- `unexplained`: anything else, which is a failure of jgroups-rs, or of this explanation.

Only the first view of one is judged: what the other survivor installs afterwards follows from it. FD_ALL3 suspects a
member 5 to 6 s after its last frame, whatever was in that, and VERIFY_SUSPECT2 then waits 1.5 s, in which only an answer
helps: other messages that get through between two connects do not. So it is `stalled-jar` when the logs show all of this
for the time from ALIVE before the view:

- the other was writing to a third address, for all of it but SPARE;
- no write of the other to this survivor ended before ASKED, and none with an answer before the view;
- the other went on hearing this survivor, without a pause of PAUSE: it was not stalled itself;

and every message in a write of the other to this survivor since the kill was delivered. What is on its way as the view
comes is left GRACE."""

import re
import sys

WINDOW = 15_000
# before the view: the silence that raises the suspicion, then the wait for the answer, each a little under what the
# timeouts of stack.xml make them
ALIVE = 6_000
ASKED = 2_000
SPARE = 1_000
GRACE = 300
PAUSE = 1_500


class Log:
    """What one member wrote down, every time in ms. A message is (multicast|unicast, number), or an (answer, 0)."""

    def __init__(self, lines):
        self.address = None
        self.heard = []  # (time, member, message)
        self.views = []  # (time, size)
        self.writes = []  # (begun, ended, address, messages): ended is None while it lasts, messages when it failed
        under_way = {}
        for line in lines:
            if not (m := re.match(r"(\d+) (got|view|address|writing|wrote|failed) (.*)$", line)):
                continue
            at, what, rest = int(m[1]), m[2], m[3].split(" ")
            if what == "got" and len(rest) == 4:
                self.heard.append((at, rest[2], (rest[0], rest[3])))
            elif what == "view":
                self.views.append((at, int(rest[0])))
            elif what == "address":
                self.address = rest[0]
            elif what == "writing":
                under_way[rest[0]] = (at, rest[1])
            elif what in ("wrote", "failed") and rest[0] in under_way:
                begun, address = under_way.pop(rest[0])
                messages = [tuple(message.split(":")) for message in "".join(rest[2:]).split(",") if message]
                self.writes.append((begun, at, address, messages if what == "wrote" else None))
        self.writes += [(begun, None, address, None) for begun, address in under_way.values()]

    def heard_from(self, member):
        return [(at, message) for at, name, message in self.heard if name == member]


def longest_gap(times, start, end):
    points = [start, *(t for t in times if start <= t <= end), end]
    return max(b - a for a, b in zip(points, points[1:]))


def covered(spans, start, end):
    """How much of start..end is inside at least one of the spans."""
    total, reached = 0, start
    for begun, ended in sorted(spans):
        begun, ended = max(begun, reached), min(ended, end)
        if ended > begun:
            total, reached = total + ended - begun, ended
    return total


def why_alone(killed, at, lone, log, other, other_kind, other_log):
    """The cause of the view of one that `lone` installed at `at`, and what it was judged by."""
    heard = [(t, message) for t, message in log.heard_from(other) if t <= at]
    text = f"{lone} alone"
    if other_kind != "java":
        return "unexplained", f"{text}, {at - heard[-1][0] if heard else 'ever'} without {other} before"
    if log.address is None or not heard or not other_log.writes:
        return "unexplained", f"{text}, not enough from {other} to judge by"
    since = at - ALIVE
    elsewhere = [(begun, at if ended is None else ended) for begun, ended, to, _ in other_log.writes if to != log.address]
    idle = ALIVE - covered(elsewhere, since, at)
    lost = signs = answers = 0
    for begun, ended, to, messages in other_log.writes:
        if to != log.address or messages is None or not killed <= ended < at - GRACE:
            continue
        lost += sum(m[0] != "answer" and not any(t >= begun and h == m for t, h in heard) for m in messages)
        signs += since < ended < at - ASKED
        answers += ended > since and ("answer", "0") in messages
    pause = longest_gap([t for t, _ in other_log.heard_from(lone)], since, at)
    text += (
        f"; of the {ALIVE} before, {other} was not writing to a third for {idle}, wrote to {lone} {signs} times before"
        f" it was suspected, answered {answers} times and heard nothing of {lone} for {pause}; {lost} messages lost"
    )
    own = idle <= SPARE and not signs and not answers and pause < PAUSE and not lost
    return "stalled-jar" if own else "unexplained", text


def report(killed, survivors):
    """The line for one kill; `survivors` is two of (name, java|rs, Log)."""
    worst, smallest, out, alone = 0, 3, [], []
    for (name, kind, log), (other, other_kind, other_log) in zip(survivors, reversed(survivors)):
        for at, size in log.views:
            if killed <= at <= killed + WINDOW:
                smallest = min(smallest, size)
                if size == 1:
                    alone.append((at, name, kind, log, other, other_kind, other_log))
        for what in ("multicast", "unicast"):
            times = [t for t, message in log.heard_from(other) if message[0] == what]
            gap = longest_gap(times, killed - 1000, killed + WINDOW)
            worst = max(worst, gap)
            out.append(f"{name}<{other} {what} {gap}")
    cause = "none"
    if alone:
        at, name, kind, log, other, other_kind, other_log = min(alone, key=lambda a: a[0])
        if kind == other_kind == "java":
            cause, text = "jgroups", f"{name} alone"
        else:
            cause, text = why_alone(killed, at, name, log, other, other_kind, other_log)
        out.append(text)
    return f"worst {worst} smallest-view {smallest} cause {cause}; " + ", ".join(out)


def main(args):
    survivors = []
    for name, kind, path in (args[1:4], args[4:7]):
        with open(path, errors="replace") as lines:
            survivors.append((name, kind, Log(lines)))
    print(report(int(args[0]), survivors))


if __name__ == "__main__":
    main(sys.argv[1:])
