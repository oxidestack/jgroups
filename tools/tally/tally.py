#!/usr/bin/env python3
"""The port's tally: how much of JGroups's own tests run here, and with what result.

It runs `cargo test --all-features`, takes each test's result and prints, per upstream class, the methods in scope, how many are
ported, adapted or not yet, and how many of the run ones passed, failed or were skipped.

Two files are its input and it checks both against the pinned sources in `upstream/`:

- `docs/upstream-tests.md`, the inventory: every class under `upstream/tests/`, its scope, its state and the reason;
- `tests/upstream_map.tsv`: every test of the crate, as the upstream method it ports or as the crate's own.

It fails on a test the map does not name, a map line whose test did not run or whose upstream method does not exist, a
class the inventory lacks, a stale state column, and on a `cargo test` that fails.

    tally.py                 run cargo test, check, print the tally
    tally.py --log FILE      the same over a saved `cargo test --no-fail-fast 2>&1`
    tally.py --check         check the inventory and the map alone, running nothing
    tally.py --write-states  rewrite the inventory's state column from the map
"""

import argparse
import collections
import pathlib
import re
import subprocess
import sys

import upstream

ROOT = pathlib.Path(__file__).resolve().parents[2]
INVENTORY = "docs/upstream-tests.md"
MAP = "tests/upstream_map.tsv"
KINDS = ("ported", "adapted", "own")

_ROW = re.compile(r"^\| `([^`]+)` \| ([^|]*?) \| ([^|]*?) \| ([^|]*?) \|$")
_SPLIT = re.compile(r"^\| `([^`#]+#\w+)` \| ([^|]+?) \|$")
_RUNNING = re.compile(r"^\s+Running (?:unittests )?(\S+) \(")
_RESULT = re.compile(r"^test (\S+)(?: - should panic)? \.\.\. (ok|FAILED|ignored)\b")
_SUMMARY = re.compile(r"^test result: \w+\. (\d+) passed; (\d+) failed; (\d+) ignored")


def short(path):
    """`junit-functional/org/jgroups/tests/X` as the inventory writes it."""
    return path.replace("/org/jgroups/", "/")


class Tally:
    def __init__(self, classes, inventory, mapping):
        """`classes` as `upstream.classes` gives them, `inventory` and `mapping` the two files' text."""
        self.errors = []
        self.methods = {short(path): methods for path, methods in classes.items()}
        self.rows, self.split = self._read_inventory(inventory)
        self.map = self._read_map(mapping)
        self.ported = self._resolve()

    def _read_inventory(self, text):
        rows, split = {}, {}
        for number, line in enumerate(text.splitlines(), 1):
            if m := _ROW.match(line):
                name, scope, state, reason = m.groups()
                if name in rows:
                    self.errors.append(f"{INVENTORY}:{number}: {name} is listed twice")
                if scope not in ("in", "out"):
                    self.errors.append(f"{INVENTORY}:{number}: scope is `in` or `out`, not `{scope}`")
                if not reason:
                    self.errors.append(f"{INVENTORY}:{number}: {name} has no reason")
                rows[name] = (scope, state, number)
            elif m := _SPLIT.match(line):
                split[m.group(1)] = number
        self.errors += [f"{INVENTORY}: no row for {name}" for name in sorted(set(self.methods) - set(rows))]
        self.errors += [f"{INVENTORY}: {name} is not under upstream/tests" for name in sorted(set(rows) - set(self.methods))]
        return rows, split

    def _read_map(self, text):
        entries = {}
        for number, line in enumerate(text.splitlines(), 1):
            if not line or line.startswith("#"):
                continue
            fields = line.split("\t")
            if len(fields) != 4:
                self.errors.append(f"{MAP}:{number}: four tab-separated fields, found {len(fields)}")
                continue
            test, kind, methods, note = fields
            methods = [] if methods == "-" else methods.split(",")
            if test in entries:
                self.errors.append(f"{MAP}:{number}: {test} is listed twice")
            if kind not in KINDS:
                self.errors.append(f"{MAP}:{number}: kind is one of {', '.join(KINDS)}, not `{kind}`")
            if (kind == "own") != (not methods):
                self.errors.append(f"{MAP}:{number}: `own` takes `-`; a port names its upstream methods")
            if kind == "adapted" and note in ("", "-"):
                self.errors.append(f"{MAP}:{number}: an adapted test says what differs")
            entries[test] = (kind, methods, number)
        return entries

    def _classes_named(self):
        named = collections.defaultdict(list)
        for name, (scope, _, _) in self.rows.items():
            if scope == "in" and name in self.methods:
                named[name.rsplit("/", 1)[-1]].append(name)
        return named

    def _resolve(self):
        """{(class, method): [(test, kind)]}, checking every name the inventory's splits and the map use."""
        named, ported = self._classes_named(), collections.defaultdict(list)

        def resolve(ref, where):
            simple, _, method = ref.partition("#")
            found = [c for c in named.get(simple, []) if method in self.methods[c]]
            if len(found) != 1:
                self.errors.append(f"{where}: {ref} is not one method of one class in scope")
                return None
            return found[0], method

        self.out = {resolve(ref, f"{INVENTORY}:{number}") for ref, number in self.split.items()} - {None}
        for test, (kind, methods, number) in self.map.items():
            for ref in methods:
                key = resolve(ref, f"{MAP}:{number}")
                if key in self.out:
                    self.errors.append(f"{MAP}:{number}: {ref} is out of scope in the inventory")
                elif key:
                    ported[key].append((test, kind))
        return ported

    def in_scope(self, name):
        return [m for m in self.methods.get(name, []) if (name, m) not in self.out]

    def kind(self, name, method):
        """`ported`, `adapted` or `not yet`."""
        kinds = {kind for _, kind in self.ported.get((name, method), [])}
        return "ported" if "ported" in kinds else "adapted" if kinds else "not yet"

    def state(self, name):
        if self.rows[name][0] == "out":
            return "-"
        methods = self.in_scope(name)
        if not methods:
            return "no test methods"
        kinds = collections.Counter(self.kind(name, m) for m in methods)
        if kinds["not yet"] == len(methods):
            return "not yet"
        if kinds["not yet"]:
            return f"partial {len(methods) - kinds['not yet']}/{len(methods)}"
        return "adapted" if kinds["adapted"] else "ported"

    def check_states(self):
        for name, (_, state, number) in self.rows.items():
            if name in self.methods and state != self.state(name):
                self.errors.append(f"{INVENTORY}:{number}: {name} is `{self.state(name)}`, not `{state}`")

    def with_states(self, inventory):
        def rewrite(line):
            m = _ROW.match(line)
            if not m or m.group(1) not in self.rows or m.group(1) not in self.methods:
                return line
            name, scope, _, reason = m.groups()
            return f"| `{name}` | {scope} | {self.state(name)} | {reason} |"

        return "".join(rewrite(line) + "\n" for line in inventory.splitlines())

    def check_run(self, results):
        """`results` as `parse` gives them: every test is in the map and every line of the map ran."""
        self.errors += [f"{MAP}: {test} has no line: name the upstream method it ports, or mark it `own`"
                        for test in sorted(set(results) - set(self.map))]
        self.errors += [f"{MAP}:{self.map[test][2]}: {test} did not run" for test in sorted(set(self.map) - set(results))]

    def table(self, results):
        """The per-class tally, one line per class in scope that declares a test method."""
        columns = ("methods", "ported", "adapted", "not yet", "pass", "fail", "skip")
        total, lines = collections.Counter(), []
        for name in sorted(n for n, (scope, _, _) in self.rows.items() if scope == "in" and n in self.methods):
            row = collections.Counter()
            for method in self.in_scope(name):
                row["methods"] += 1
                row[self.kind(name, method)] += 1
                ran = {results.get(test) for test, _ in self.ported.get((name, method), [])} - {None}
                if ran:
                    row["fail" if "FAILED" in ran else "skip" if "ignored" in ran else "pass"] += 1
            if row["methods"]:
                total += row
                lines.append((name, row))
        width = max((len(name) for name, _ in lines), default=5)
        out = [f"{'class':<{width}}" + "".join(f"{c:>9}" for c in columns)]
        out += [f"{name:<{width}}" + "".join(f"{row[c]:>9}" for c in columns) for name, row in lines]
        out.append(f"{'TOTAL':<{width}}" + "".join(f"{total[c]:>9}" for c in columns))
        scopes = collections.Counter(scope for scope, _, _ in self.rows.values())
        out.append(f"\nupstream classes: {len(self.rows)} ({scopes['in']} in scope, {scopes['out']} out of scope)")
        kinds = collections.defaultdict(collections.Counter)
        for test, result in results.items():
            kinds[self.map.get(test, ("unmapped",))[0]][result] += 1
        for kind in (*KINDS, "unmapped"):
            if c := kinds.get(kind):
                out.append(f"crate tests, {kind}: {sum(c.values())} ({c['ok']} passed, {c['FAILED']} failed,"
                           f" {c['ignored']} skipped)")
        return "\n".join(out)


def parse(log):
    """({test id: ok|FAILED|ignored}, errors) from `cargo test --no-fail-fast` output, stderr merged in.

    A test's id is `lib::path::name` or `<file under tests/>::name`. Doc tests are the documentation's examples, not
    ports, and their names carry line numbers: they are left out.
    """
    results, errors, target, seen, counted = {}, [], None, collections.Counter(), False
    for line in log.splitlines():
        if m := _RUNNING.match(line):
            path = pathlib.PurePosixPath(m.group(1))
            target, counted, seen = ("lib" if path.parts[0] == "src" else path.stem), True, collections.Counter()
        elif line.lstrip().startswith("Doc-tests "):
            target, counted = None, False
        elif target and (m := _RESULT.match(line)):
            results[f"{target}::{m.group(1)}"] = m.group(2)
            seen[m.group(2)] += 1
        elif counted and (m := _SUMMARY.match(line)):
            summary = [int(n) for n in m.groups()]
            if summary != [seen["ok"], seen["FAILED"], seen["ignored"]]:
                errors.append(f"{target}: cargo counts {summary} (passed, failed, ignored), the tally read"
                              f" {[seen['ok'], seen['FAILED'], seen['ignored']]}")
            counted = False
    if counted:
        errors.append(f"{target}: the test binary ended without a summary")
    if not results:
        errors.append("no test result in the output")
    return results, errors


def cargo_test():
    """(exit code, output) of the whole suite, echoed as it runs."""
    process = subprocess.Popen(["cargo", "test", "--locked", "--all-features", "--no-fail-fast", "--color", "never"], cwd=ROOT,
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace")
    lines = []
    for line in process.stdout:
        sys.stdout.write(line)
        lines.append(line)
    return process.wait(), "".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--log")
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--write-states", action="store_true")
    args = parser.parse_args()

    if not (ROOT / "upstream/tests").is_dir():
        sys.exit("tally: upstream/ is empty: git submodule update --init upstream")
    inventory = (ROOT / INVENTORY).read_text()
    tally = Tally(upstream.classes(ROOT / "upstream"), inventory, (ROOT / MAP).read_text())
    if args.write_states:
        (ROOT / INVENTORY).write_text(tally.with_states(inventory))
        return report(tally.errors)
    tally.check_states()
    if args.check:
        return report(tally.errors)

    code, log = (0, pathlib.Path(args.log).read_text()) if args.log else cargo_test()
    results, errors = parse(log)
    tally.errors += errors
    tally.check_run(results)
    print("\n" + tally.table(results))
    if code or "FAILED" in results.values():
        tally.errors.append("cargo test failed")
    return report(tally.errors)


def report(errors):
    for error in errors:
        print(f"tally: {error}", file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
