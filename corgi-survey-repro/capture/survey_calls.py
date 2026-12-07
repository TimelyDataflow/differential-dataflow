"""Parse SURVEY lines from a capture-arm server log: (idx, label, rows_a, rows_b, view_ns, survey_ns)."""
import re
PAT = re.compile(r"^SURVEY idx (\d+) label (.*) rows_a (\d+) rows_b (\d+) view_ns (\d+) survey_ns (\d+)$")
def calls(path):
    out = []
    for l in open(path):
        m = PAT.match(l.rstrip("\n"))
        if m: out.append((int(m[1]), m[2], int(m[3]), int(m[4]), int(m[5]), int(m[6])))
    return out
