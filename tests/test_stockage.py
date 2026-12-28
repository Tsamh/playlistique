from playlistique.stockage import Stockage
from tests.conftest import config_test


class FauxBlob:
    def __init__(self, depot, nom):
        self.depot, self.name = depot, nom

    def upload_from_filename(self, chemin):
        self.depot[self.name] = open(chemin, "rb").read()

    def download_to_filename(self, chemin):
        open(chemin, "wb").write(self.depot[self.name])


class FauxBucket:
    def __init__(self, depot):
        self.depot = depot

    def blob(self, nom):
        return FauxBlob(self.depot, nom)


class FauxGCS:
    def __init__(self):
        self.depot, self.crees = {}, []

    def lookup_bucket(self, nom):
        return nom if nom in self.crees else None

    def create_bucket(self, nom, location=None):
        self.crees.append(nom)

    def bucket(self, nom):
        return FauxBucket(self.depot)

    def list_blobs(self, bucket, prefix=""):
        return [FauxBlob(self.depot, n) for n in self.depot if n.startswith(prefix)]


def test_mode_local(tmp_path):
    source = tmp_path / "source"
    (source / "mpd").mkdir(parents=True)
    (source / "mpd" / "mpd.slice.0-999.json").write_text("{}")
    s = Stockage(config_test(tmp_path / "lac"))
    s.preparer()
    assert s.deposer(source, "brut") == ["brut/mpd/mpd.slice.0-999.json"]
    assert s.lister("brut") == ["brut/mpd/mpd.slice.0-999.json"]
    assert s.uri("brut").endswith("lac/brut")


def test_bucket_gcs(tmp_path):
    source = tmp_path / "source"
    (source / "referentiels").mkdir(parents=True)
    (source / "referentiels" / "artistes_pays.csv").write_text("a,b\n")
    client = FauxGCS()
    s = Stockage(config_test(tmp_path / "travail", bucket="tendances-brut"), client=client)
    s.preparer()
    s.preparer()
    assert client.crees == ["tendances-brut"]
    s.deposer(source, "brut/")
    assert s.lister("brut") == ["brut/referentiels/artistes_pays.csv"]
    assert s.uri("traite/dim_artistes") == "gs://tendances-brut/traite/dim_artistes"
    local = s.telecharger("brut", tmp_path / "copie")
    assert (local / "referentiels" / "artistes_pays.csv").read_text() == "a,b\n"
