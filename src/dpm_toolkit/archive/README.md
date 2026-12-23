# Archive

Version management, downloads, and release tracking for DPM Toolkit.

## Purpose

The archive module handles:
- Loading version information from configuration files
- Downloading source files from remote URLs
- Extracting and managing archived content
- Comparing and filtering versions

## Key Functions

- `get_versions()` - Load all available versions
- `latest_version()` - Get the most recent version
- `download_source()` - Download files from URLs
- `find_replaced_originals()` - Find EBA files that were replaced without a new URL
- `extract_archive()` - Extract compressed archives

## Usage

```python
from dpm_toolkit.archive import get_versions, latest_version, download_source

# Get all versions
versions = get_versions()

# Get latest version
latest = latest_version()

# Download a source file
download_source("https://example.com/file.zip", "/path/to/destination")
```

## Registering a version

Versions are documented in `versions.toml`. Give each `original` source its
`size` in bytes alongside the `checksum`: the daily check uses it to notice when
the EBA replaces a file in place. When that happens, add a new version with the
same URL and the new checksum and size, and keep the old entry.

## Dependencies

- `requests` - HTTP downloads

This is an internal DPM Toolkit component - install the main `dpm-toolkit` package instead of using this directly.