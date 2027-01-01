#!/usr/bin/env python3
"""The survivors' traffic around one kill: gaps.py <killed at, ms> <a> <log of a> <b> <log of b>.

Prints, for each of the two survivors and each kind of message from the other, the longest time in the 15 s after the
kill with nothing new delivered, and the smallest view either installed in that time."""

import re
import sys

WINDOW = 15_000

killed = int(sys.argv[1])
names = sys.argv[2], sys.argv[4]
worst, smallest, out = 0, 3, []
for (name, path), other in zip(((sys.argv[2], sys.argv[3]), (sys.argv[4], sys.argv[5])), reversed(names)):
    seen = {"multicast": [], "unicast": []}
    with open(path, errors="replace") as log:
        for line in log:
            if m := re.match(r"(\d+) got (\w+) from (\S+) \d+$", line):
                if m[3] == other:
                    seen[m[2]].append(int(m[1]))
            elif m := re.match(r"(\d+) view (\d+) ", line):
                if killed <= int(m[1]) <= killed + WINDOW:
                    smallest = min(smallest, int(m[2]))
    for kind, times in seen.items():
        inside = [t for t in times if killed - 1000 <= t <= killed + WINDOW]
        points = [killed - 1000, *inside, killed + WINDOW]
        gap = max(b - a for a, b in zip(points, points[1:]))
        worst = max(worst, gap)
        out.append(f"{name}<{other} {kind} {gap}")
print(f"worst {worst} smallest-view {smallest}; " + ", ".join(out))
