"""Record the installed MEC360 dependency closure for the current lab platform."""

import argparse
import platform
import tomllib
from importlib.metadata import distribution
from pathlib import Path

from packaging.markers import default_environment
from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

ROOT = Path(__file__).resolve().parents[1]
LOCK = ROOT / "requirements-lab.lock"


def snapshot() -> str:
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    pending = [Requirement(item) for item in project["dependencies"]]
    for requirements in project["optional-dependencies"].values():
        pending.extend(Requirement(item) for item in requirements)
    environment = default_environment()
    versions: dict[str, str] = {}
    expanded: set[tuple[str, str]] = set()
    while pending:
        requirement = pending.pop()
        name = canonicalize_name(requirement.name)
        installed = distribution(name)
        if not requirement.specifier.contains(installed.version, prereleases=True):
            raise ValueError(f"{name} {installed.version} does not satisfy {requirement.specifier}")
        if requirement.url:
            raise ValueError(f"Direct URL dependencies are not permitted: {name}")
        versions[name] = installed.version
        for extra in {"", *requirement.extras}:
            if (name, extra) in expanded:
                continue
            expanded.add((name, extra))
            for dependency in installed.requires or []:
                child = Requirement(dependency)
                if child.marker is None or child.marker.evaluate({**environment, "extra": extra}):
                    pending.append(child)
    header = (
        "# Installed dependency closure; all MEC360 extras, excluding Airflow.\n"
        f"# Python {platform.python_version()} / {platform.system()} {platform.machine()}\n"
        "# Platform-specific lab snapshot; not a hashed production lock.\n"
    )
    return header + "".join(f"{name}=={version}\n" for name, version in sorted(versions.items()))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    content = snapshot()
    if args.check:
        if not LOCK.exists() or LOCK.read_text() != content:
            parser.exit(1, "Dependency snapshot differs; review and regenerate.\n")
        print("MEC360 dependency snapshot matches.")
    else:
        LOCK.write_text(content)
        print(f"Wrote {LOCK.name}")


if __name__ == "__main__":
    main()
