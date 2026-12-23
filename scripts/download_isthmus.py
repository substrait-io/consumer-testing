"""Download the pinned Isthmus runtime from Maven Central."""

import hashlib
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
from urllib.request import urlopen

ISTHMUS_VERSION = "0.65.0"
ISTHMUS_SHA256 = "806c72a4fdc91dc9160de59e3d5af23409042bbbc246603bea1b15c37f31ddcf"
ISTHMUS_URL = (
    "https://repo.maven.apache.org/maven2/io/substrait/isthmus/"
    f"{ISTHMUS_VERSION}/isthmus-{ISTHMUS_VERSION}-all.jar"
)
ISTHMUS_JAR = Path(__file__).resolve().parent.parent / "jars" / "isthmus.jar"


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def download_isthmus(destination: Path = ISTHMUS_JAR) -> Path:
    if destination.is_file() and _sha256(destination) == ISTHMUS_SHA256:
        print(f"Using cached Isthmus {ISTHMUS_VERSION}: {destination}")
        return destination

    destination.parent.mkdir(parents=True, exist_ok=True)
    print(f"Downloading Isthmus {ISTHMUS_VERSION} from Maven Central", flush=True)
    with TemporaryDirectory(prefix=".isthmus-", dir=destination.parent) as directory:
        downloaded = Path(directory) / "isthmus.jar"
        with urlopen(ISTHMUS_URL, timeout=60) as source, downloaded.open(
            "wb"
        ) as target:
            shutil.copyfileobj(source, target)
        if _sha256(downloaded) != ISTHMUS_SHA256:
            raise ValueError(f"SHA-256 checksum mismatch for Isthmus {ISTHMUS_VERSION}")
        downloaded.replace(destination)

    print(f"Downloaded Isthmus {ISTHMUS_VERSION}: {destination}")
    return destination


if __name__ == "__main__":
    download_isthmus()
