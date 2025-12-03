#!/usr/bin/env bash
set -euo pipefail

# dd.sh
# Usage: run from /home/zl5618_nyu_edu/final-proj (current working dir)
# This script creates a `current` folder, scrapes the github pages index for
# dataset download links for each requested category, and downloads them with
# resume support. It prefers wget (with -c) and falls back to curl.

BASE_DIR="$(pwd)/current"
INDEX_URL="https://amazon-reviews-2023.github.io/"

EXPECTED=(
	"Clothing_Shoes_and_Jewelry:5900"
	"Toys_and_Games:848.3"
	"Pet_Supplies:511.0"
	"Industrial_and_Scientific:363.1"
	"Handmade_Products:125.8"
	"Health_and_Personal_Care:40.3"
)

mkdir -p "$BASE_DIR"
echo "Download target directory: $BASE_DIR"

command -v wget >/dev/null 2>&1 || command -v curl >/dev/null 2>&1 || {
	echo "Error: neither wget nor curl is installed. Install one of them and retry." >&2
	exit 1
}

echo "Checking free disk space for current directory:" 
df -h . | sed -n '1,2p'

categories=(
	"Clothing_Shoes_and_Jewelry"
	"Toys_and_Games"
	"Pet_Supplies"
	"Industrial_and_Scientific"
	"Handmade_Products"
	"Health_and_Personal_Care"
)

for cat in "${categories[@]}"; do
	echo
	echo "=============================="
	echo "Category: $cat"

	# Try to find absolute URLs first
	url=$(curl -s "$INDEX_URL" | grep -oiE "https?://[^\"' >]*${cat}[^\"' >]*" | head -n1 || true)

	# If not found, try relative paths containing the category name
	if [ -z "$url" ]; then
		rel=$(curl -s "$INDEX_URL" | grep -oiE "/[^\"' >]*${cat}[^\"' >]*" | head -n1 || true)
		if [ -n "$rel" ]; then
			# make absolute
			url="${INDEX_URL%/}$rel"
		fi
	fi

	if [ -z "$url" ]; then
		echo "No direct link found on index page for $cat. Attempting targeted wget crawl (may find and download matching files)."
		if command -v wget >/dev/null 2>&1; then
			wget -r -l2 -nd -nv -A "*${cat}*.gz,*${cat}*.tsv,*${cat}*.tsv.gz,*${cat}*.json,*${cat}*.parquet,*${cat}*.zip" -P "$BASE_DIR" "$INDEX_URL" || true
		else
			echo "wget not available; cannot do targeted crawl. Please open $INDEX_URL and manually pick the right download URL for $cat." >&2
		fi
		continue
	fi

	echo "Found URL: $url"
	filename=$(basename "$url")
	outfile="$BASE_DIR/$filename"

	if [ -f "$outfile" ]; then
		echo "File already exists: $outfile (skipping)"
		continue
	fi

	echo "Downloading to: $outfile"
	if command -v wget >/dev/null 2>&1; then
		wget -c -O "$outfile" "$url" || {
			echo "wget failed for $url — trying curl" >&2
			curl -L --retry 5 -C - -o "$outfile" "$url"
		}
	else
		curl -L --retry 5 -C - -o "$outfile" "$url"
	fi

	echo "Finished processing $cat"
done

echo
echo "All done. Check files in: $BASE_DIR"
echo "If some categories were not downloaded, visit $INDEX_URL and copy the direct download link(s)."

