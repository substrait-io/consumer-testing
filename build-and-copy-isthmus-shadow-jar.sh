#!/bin/bash

set -euo pipefail

echo "Building Isthmus"
./substrait-java/gradlew --project-dir substrait-java :isthmus-cli:installDist
mkdir -p jars
find jars -maxdepth 1 -type f -name '*.jar' -delete
cp substrait-java/isthmus-cli/build/install/isthmus-cli/lib/*.jar ./jars/
echo "Build Succeed!!!"
