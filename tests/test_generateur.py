import csv
import json

from playlistique import generateur


def test_format_million_playlist_dataset(tmp_path):
    m = generateur.generer(tmp_path, nb_slices=2, taille_slice=50, graine=1)
    fichiers = sorted(p.name for p in (tmp_path / "mpd").iterdir())
    assert fichiers == ["mpd.slice.0-49.json", "mpd.slice.50-99.json"]
    contenu = json.loads((tmp_path / "mpd" / "mpd.slice.0-49.json").read_text(encoding="utf-8"))
    assert contenu["info"]["slice"] == "0-49" and len(contenu["playlists"]) == 50
    p = contenu["playlists"][0]
    assert {"name", "collaborative", "pid", "modified_at", "num_tracks", "num_followers", "tracks"} <= p.keys()
    assert p["collaborative"] in ("true", "false") and p["num_tracks"] == len(p["tracks"])
    assert {"pos", "artist_name", "track_uri", "artist_uri", "track_name", "album_uri", "duration_ms"} <= p["tracks"][0].keys()
    assert m.playlists == 100


def test_referentiels_et_determinisme(tmp_path):
    a = generateur.generer(tmp_path / "a", 1, 80, graine=3)
    b = generateur.generer(tmp_path / "b", 1, 80, graine=3)
    assert a == b
    api = json.loads((tmp_path / "a" / "referentiels" / "artistes_spotify.json").read_text(encoding="utf-8"))["artists"]
    assert api[0]["uri"].startswith("spotify:artist:") and "genres" in api[0] and "popularity" in api[0]
    with open(tmp_path / "a" / "referentiels" / "artistes_pays.csv", encoding="utf-8") as f:
        pays = list(csv.DictReader(f))
    assert len(pays) == len(api) - a.artistes_sans_pays
    assert json.loads((tmp_path / "a" / "manifeste.json").read_text())["playlists"] == 80
