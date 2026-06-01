#!/usr/bin/env bash
set -euo pipefail

JARS_DIR="$(dirname "$0")/jars"
mkdir -p "$JARS_DIR"

BASE="https://repo1.maven.org/maven2"

download() {
  local url="$1"
  local file="$JARS_DIR/$(basename "$url")"
  if [ -f "$file" ]; then
    echo "  ✓ $(basename "$url") already exists"
  else
    echo "→ Downloading $(basename "$url")..."
    curl -fSL "$url" -o "$file"
  fi
}

download "$BASE/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar"
download "$BASE/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar"
download "$BASE/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar"
download "$BASE/io/openlineage/openlineage-spark_2.12/1.18.0/openlineage-spark_2.12-1.18.0.jar"

echo ""
echo "✓ All JARs ready in $JARS_DIR"
