import hashlib
import urllib.request
import zipfile

from common import DATA_DIR, load_corpus

URL = "https://public.ukp.informatik.tu-darmstadt.de/thakur/BEIR/datasets/scifact.zip"
SHA256 = "536e14446a0ba56ed1398ab1055f39fe852686ecad24a6306c80c490fa8e0165"


def main():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    archive = DATA_DIR / "scifact.zip"
    if not archive.exists():
        urllib.request.urlretrieve(URL, archive)
    digest = hashlib.sha256(archive.read_bytes()).hexdigest()
    if digest != SHA256:
        archive.unlink()
        raise SystemExit(f"checksum mismatch, deleted the download: {digest}")
    with zipfile.ZipFile(archive) as bundle:
        bundle.extractall(DATA_DIR)
    print(f"SciFact ready: {len(load_corpus())} documents in {DATA_DIR / 'scifact'}")


if __name__ == "__main__":
    main()
