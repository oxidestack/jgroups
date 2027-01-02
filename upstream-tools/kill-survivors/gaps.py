#!/usr/bin/env python3
"""The survivors' traffic around one kill: gaps.py <killed at, ms> <a> <java|rs> <log of a> <b> <java|rs> <log of b>.

Prints, for each of the two survivors and each kind of message from the other, the longest time in the 15 s after the
kill with nothing new delivered, the smallest view either installed in that time, and, when that is a view of one, why:

- `stalled-jar`: who installed it first had heard nothing from the other for SILENCE since the kill, and the other is
  JGroups, whose one sending thread was connecting to the dead member meanwhile. That holds back its heartbeats, and
  then its answer to VERIFY_SUSPECT2. The same happens between two members of JGroups.
- `unexplained`: anything else, which is a failure of jgroups-rs, or of this explanation.

What the other survivor installs afterwards follows from the first."""

import re
import sys

WINDOW = 15_000
# less than stack.xml's FD_ALL3 timeout of 6 s: heartbeats and messages are held back together, but not equally long
SILENCE = 4_000

killed = int(sys.argv[1])
survivors = [tuple(sys.argv[2:5]), tuple(sys.argv[5:8])]
worst, smallest, out, alone = 0, 3, [], []
for (name, _, path), (other, kind_of_other, _) in zip(survivors, reversed(survivors)):
    seen = {"multicast": [], "unicast": []}
    with open(path, errors="replace") as log:
        for line in log:
            if m := re.match(r"(\d+) got (\w+) from (\S+) \d+$", line):
                if m[3] == other:
                    seen[m[2]].append(int(m[1]))
            elif m := re.match(r"(\d+) view (\d+) ", line):
                if killed <= int(m[1]) <= killed + WINDOW:
                    smallest = min(smallest, int(m[2]))
                    if int(m[2]) == 1:
                        at = int(m[1])
                        heard = sorted(t for times in seen.values() for t in times if t >= killed - 1000)
                        silence = max(b - a for a, b in zip([killed - 1000, *heard], [*heard, at]))
                        alone.append((at, silence, name, other, kind_of_other))
    for kind, times in seen.items():
        inside = [t for t in times if killed - 1000 <= t <= killed + WINDOW]
        points = [killed - 1000, *inside, killed + WINDOW]
        gap = max(b - a for a, b in zip(points, points[1:]))
        worst = max(worst, gap)
        out.append(f"{name}<{other} {kind} {gap}")
cause = "none"
if alone:
    _, silence, name, other, kind = min(alone)
    cause = "stalled-jar" if kind == "java" and silence >= SILENCE else "unexplained"
    out.append(f"{name} alone, {silence} without {other} before")
print(f"worst {worst} smallest-view {smallest} cause {cause}; " + ", ".join(out))
