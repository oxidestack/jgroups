"""The test classes of the pinned upstream sources and the test methods each one declares.

A small reader of Java, enough for TestNG as upstream/tests uses it: a method is a test when it carries `@Test`, or
when its class does and the method is public, returns void and is not a fixture (`@Before...`, `@After...`,
`@DataProvider`, `@Factory`). `enabled=false` leaves a method out. Inherited methods belong to the class that
declares them; `dummy`, which upstream adds so that TestNG runs an otherwise empty subclass, is none. A program
named `...Test` with a `main()` and no `@Test` method counts as one method, `main`.
"""

import pathlib
import re

_NOISE = re.compile(r'"""[\s\S]*?"""|"(?:\\.|[^"\\\n])*"|\'(?:\\.|[^\'\\\n])+\'|//[^\n]*|/\*[\s\S]*?\*/')
_FIXTURES = ("Before", "After", "DataProvider", "Factory")
_METHOD = re.compile(r"([\w$]+)\s*\($")


def _strip(source):
    """Comments removed and literals emptied, so braces and parentheses in them do not count."""
    return _NOISE.sub(lambda m: '""' if m.group(0)[0] in "\"'" else " ", source)


def _annotations(head):
    """`head` without its annotations, and the annotations as (name, arguments)."""
    found, rest, i = [], [], 0
    while i < len(head):
        m = re.compile(r"@([\w.]+)\s*").match(head, i)
        if not m or m.group(1) == "interface":
            rest.append(head[i])
            i += 1
            continue
        i, args = m.end(), ""
        if i < len(head) and head[i] == "(":
            depth, start = 0, i
            while i < len(head):
                depth += {"(": 1, ")": -1}.get(head[i], 0)
                i += 1
                if depth == 0:
                    break
            args = head[start:i]
        found.append((m.group(1).rsplit(".", 1)[-1], args))
    return "".join(rest), found


def _declarations(code):
    """(depth, text) of everything that precedes a `{` or a `;`, outside parentheses."""
    depth, parens, start = 0, 0, 0
    for i, c in enumerate(code):
        if c == "(":
            parens += 1
        elif c == ")":
            parens -= 1
        elif parens == 0 and c in "{};":
            yield depth, code[start:i]
            depth += {"{": 1, "}": -1}.get(c, 0)
            start = i + 1


def test_methods(source, name):
    """The test methods class `name`, the file's top-level class, declares, in source order."""
    methods, class_test, inside = [], False, False
    for depth, text in _declarations(_strip(source)):
        head, annotations = _annotations(text)
        if depth == 0:
            if re.search(r"\b(class|interface|enum)\s+%s\b" % re.escape(name), head):
                inside = True
                class_test = any(a == "Test" and "enabled=false" not in re.sub(r"\s", "", args)
                                 for a, args in annotations)
            elif re.search(r"\b(class|interface|enum)\s+\w", head):
                inside = False
            continue
        if depth != 1 or not inside or "(" not in head:
            continue
        before = head[: head.index("(") + 1]
        m = _METHOD.search(before)
        if not m or "=" in before or re.search(r"\b(class|record|new)\b", before):
            continue
        words = before[: m.start()].split()
        if not words:
            continue
        test = [args for a, args in annotations if a == "Test"]
        if test:
            if "enabled=false" in re.sub(r"\s", "", test[0]):
                continue
        elif not (class_test and "public" in words and words[-1] == "void" and "static" not in words
                  and not any(a.startswith(_FIXTURES) for a, _ in annotations)):
            continue
        if m.group(1) != "dummy" and m.group(1) not in methods:
            methods.append(m.group(1))
    if not methods and name.endswith("Test") and re.search(r"public static void main\s*\(", source):
        methods = ["main"]
    return methods


def classes(upstream):
    """{path under upstream/tests without `.java`: [test methods]} for every Java file there."""
    root = pathlib.Path(upstream) / "tests"
    return {
        str(path.relative_to(root).with_suffix("")): test_methods(path.read_text(errors="replace"), path.stem)
        for path in sorted(root.rglob("*.java"))
    }
