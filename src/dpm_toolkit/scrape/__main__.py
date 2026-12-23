"""Check for new DPM databases not yet tracked in versions.toml.

Compares URLs discovered by the scraper against all known original URLs
in the archive, and checks whether any known file was replaced in place.
Prints JSON when anything is found, or a plain message when everything is
up to date.

Exit codes:
    0 — new URLs or replaced files were found (printed as JSON to stdout)
    1 — nothing new found
"""

from json import dumps
from sys import exit as sys_exit

from dpm_toolkit.archive import find_replaced_originals, get_versions
from dpm_toolkit.archive.versions import compare_version_urls
from dpm_toolkit.scrape import get_active_reporting_frameworks


def main() -> None:
    """Entry point for the new-database check."""
    findings = {
        "new_urls": compare_version_urls(get_active_reporting_frameworks()),
        "replaced_files": find_replaced_originals(get_versions()),
    }
    output = {
        kind: {version: sorted(urls) for version, urls in found.items()}
        for kind, found in findings.items()
        if found
    }

    if output:
        print(dumps(output, indent=2))
    else:
        print("No new URLs or replaced files found.")
        sys_exit(1)


if __name__ == "__main__":
    main()
