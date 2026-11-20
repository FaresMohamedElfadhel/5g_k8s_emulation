import argparse
import json
import re
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description="Append a new version to CHANGELOG.md.")
    bump = parser.add_mutually_exclusive_group(required=True)
    bump.add_argument("-M", dest="bump", action="store_const", const=0, help="Bump major version")
    bump.add_argument("-m", dest="bump", action="store_const", const=1, help="Bump minor version")
    bump.add_argument("-p", dest="bump", action="store_const", const=2, help="Bump patch version")
    parser.add_argument("message")
    args = parser.parse_args()
    if not args.message.strip() or args.message.splitlines() != [args.message]:
        parser.error("Provide a non-empty, single-line message.")

    changelog = Path(__file__).resolve().parents[1] / "CHANGELOG.md"
    try:
        with changelog.open("r+", encoding="utf-8") as file:
            contents = file.read()
            entries = contents.splitlines()
            latest = re.fullmatch(
                r'(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*) ".*"',
                entries[-1] if entries else "",
            )
            if latest is None:
                parser.error('The last entry must have the format major.minor.patch "message".')

            version = [int(part) for part in latest.groups()]
            version[args.bump] += 1
            for index in range(args.bump + 1, len(version)):
                version[index] = 0

            number = ".".join(map(str, version))
            entry = f"{number} {json.dumps(args.message, ensure_ascii=False)}"
            file.seek(0, 2)
            if not contents.endswith("\n"):
                file.write("\n")
            file.write(entry + "\n")
    except OSError as error:
        parser.exit(1, f"Could not update {changelog}: {error}\n")

    print(entry)


if __name__ == "__main__":
    main()
