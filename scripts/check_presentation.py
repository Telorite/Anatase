"""Track adapter usage and forbid Telegram presentation in isolated packages."""
import argparse
import re
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
INVENTORY = ROOT / "docs/rendering-inventory.tsv"
MARKERS = {
    "transport": r"\b(?:send_\w+|edit_message_\w+|reply_to|answer_callback_query)\s*\(",
    "markup": r"<(?:b|i|a|blockquote|tg-time|tg-emoji|pre|code|u|s)(?:>|\s)|\b(?:escape_html|parse_mode|as_html|as_markdown)\s*\(",
    "time": r"\b(?:DateTimeToken|to_rfc3339|from_timestamp|format_local_time)\b|\.format\(\s*\"%",
    "composition": r"\b(?:render_html|render_rich|InputRichMessage|MessageEntity|RichText)\b",
}


def classify(text):
    return {kind for kind, pattern in MARKERS.items() if re.search(pattern, text)}


def inventory():
    yield "source\tkind\tlines\treview"
    for path in sorted((ROOT / "src").rglob("*.rs")):
        hits = defaultdict(list)
        for n, line in enumerate(path.read_text().splitlines(), 1):
            for kind in classify(line):
                hits[kind].append(str(n))
        for kind, numbers in sorted(hits.items()):
            yield f"{path.relative_to(ROOT)}\t{kind}\t{','.join(numbers)}\tcheck before T01 migration"


def check():
    for package in ["engine-api", "commands"]:
        for path in (ROOT / "crates" / package / "src").rglob("*.rs"):
            kinds = classify(path.read_text())
            if kinds:
                raise ValueError(f"{path}: presentation in domain packages: {sorted(kinds)}")
    if classify('format!("<b>{}</b>", value)') != {"markup"}:
        raise AssertionError("manual HTML negative control was missed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--inventory", action="store_true")
    args = parser.parse_args()
    check()
    if args.inventory:
        INVENTORY.write_text("\n".join(inventory()) + "\n")
