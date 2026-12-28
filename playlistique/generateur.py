"""Jeu de données simulé au format exact du Spotify Million Playlist Dataset.

Le vrai jeu (mpd.slice.<début>-<fin>.json, 1 000 playlists par fichier) s'obtient après inscription sur AIcrowd ;
il se dépose tel quel dans la zone brute. Pour travailler sans lui, ce module produit des fichiers identiques
dans leur structure, avec des tendances connues (genres en hausse ou en baisse, saisonnalité des playlists de
Noël et d'été) et les défauts rencontrés dans les vraies données, comptés dans un manifeste pour vérifier le
nettoyage.

Le Million Playlist Dataset ne donne ni genre ni pays : deux référentiels complètent les artistes,
  - artistes_spotify.json : réponses de l'API Web Spotify (GET /v1/artists), avec les genres et la popularité ;
  - artistes_pays.csv : pays d'origine de l'artiste (type MusicBrainz, champ area).
"""

from __future__ import annotations

import csv
import json
import math
import random
import string
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

BASE62 = string.digits + string.ascii_letters

# genre : (pays possibles, poids de départ, tendance annuelle)
GENRES = {
    "afrobeats": (["NG", "GH", "SN", "CI"], 0.4, 0.45),
    "mbalax": (["SN"], 0.2, 0.25),
    "hip hop": (["US", "FR", "SN"], 1.6, 0.18),
    "pop": (["US", "GB", "FR", "SE"], 2.0, 0.02),
    "rock": (["US", "GB"], 1.8, -0.15),
    "electro": (["FR", "DE", "NL"], 1.0, 0.08),
    "reggaeton": (["PR", "CO", "MX"], 0.4, 0.40),
    "k-pop": (["KR"], 0.2, 0.42),
    "country": (["US"], 1.0, -0.02),
    "r&b": (["US", "GB", "NG"], 1.0, 0.05),
    "jazz": (["US", "FR"], 0.5, -0.08),
}
NOEL = "christmas"

# type de playlist : (noms possibles, genres favoris, mois forts)
TYPES = {
    "sport": (["Workout", "GYM", "running", "Cardio mix", "pump up"], ["hip hop", "electro", "reggaeton"], []),
    "detente": (["chill", "Chill Vibes", "relax", "study", "sleep"], ["jazz", "r&b", "pop"], []),
    "fete": (["Party", "party mix", "turn up", "pregame", "Dance"], ["afrobeats", "reggaeton", "electro", "hip hop"], []),
    "route": (["Road Trip", "roadtrip", "drive", "summer road trip"], ["rock", "country", "pop"], [6, 7, 8]),
    "nostalgie": (["Throwbacks", "throwback", "old school", "90s"], ["r&b", "hip hop", "rock"], []),
    "saison": (["Christmas", "christmas music", "Summer 2017", "summer"], [NOEL, "pop"], [11, 12, 6, 7]),
    "humeur": (["happy", "sad", "feels", "Mood", "love songs"], ["pop", "r&b", "k-pop"], []),
    "autre": (["my playlist", "new", "music", "jams", "vibes 🔥"], [], []),
}

SYLLABES = ["ka", "lo", "mi", "da", "ry", "zen", "to", "ba", "sa", "lu", "no", "fa", "ve", "jo", "ki", "ra", "mo", "tey"]


def _id(rng: random.Random) -> str:
    return "".join(rng.choice(BASE62) for _ in range(22))


def _nom(rng: random.Random, mots: int) -> str:
    return " ".join("".join(rng.choice(SYLLABES) for _ in range(rng.randint(2, 3))).capitalize() for _ in range(mots))


@dataclass
class Artiste:
    id: str
    nom: str
    genres: list[str]
    pays: str | None
    popularite: int
    morceaux: list[dict] = field(default_factory=list)


@dataclass
class Manifeste:
    playlists: int = 0
    pistes: int = 0
    doublons_pistes: int = 0
    uri_invalides: int = 0
    durees_invalides: int = 0
    playlists_reexportees: int = 0
    dates_hors_periode: int = 0
    artistes_sans_genre: int = 0
    artistes_sans_pays: int = 0

    def vers_dict(self) -> dict:
        return dict(self.__dict__)


def _artistes(rng: random.Random) -> list[Artiste]:
    artistes = []
    for genre, (pays, _, _) in list(GENRES.items()) + [(NOEL, (["US", "GB"], 0, 0))]:
        for _ in range(12 if genre != NOEL else 6):
            a = Artiste(_id(rng), _nom(rng, rng.choice([1, 2])), [genre], rng.choice(pays), rng.randint(20, 95))
            if rng.random() < 0.3 and genre != NOEL:
                a.genres.append(rng.choice([g for g in GENRES if g != genre]))
            album = (_id(rng), _nom(rng, 2))
            for i in range(rng.randint(4, 9)):
                if i % 4 == 0 and i:
                    album = (_id(rng), _nom(rng, 2))
                a.morceaux.append({"uri": "spotify:track:" + _id(rng), "nom": _nom(rng, rng.randint(1, 3)),
                                   "album_uri": "spotify:album:" + album[0], "album": album[1],
                                   "duree": rng.randint(130_000, 320_000)})
            artistes.append(a)
    return artistes


FIN = datetime(2017, 11, 1, tzinfo=timezone.utc).timestamp()


def _date(rng: random.Random) -> datetime:
    # Le jeu réel couvre janvier 2010 à octobre 2017, avec beaucoup plus de playlists récentes.
    debut, fin = datetime(2010, 1, 1, tzinfo=timezone.utc).timestamp(), datetime(2017, 10, 31, tzinfo=timezone.utc).timestamp()
    return datetime.fromtimestamp(debut + (fin - debut) * rng.random() ** 0.45, tz=timezone.utc)


def _poids_genre(genre: str, quand: datetime, favoris: list[str]) -> float:
    if genre == NOEL:
        base = 3.0 if NOEL in favoris else 0.0
        return base * (1 if quand.month in (11, 12) else 0.05)
    _, depart, tendance = GENRES[genre]
    poids = depart * math.exp(tendance * (quand.year + quand.month / 12 - 2010))
    return poids * (4 if genre in favoris else 1)


def generer(sortie: str | Path, nb_slices: int = 4, taille_slice: int = 1000, graine: int = 18) -> Manifeste:
    """Écrit mpd/, artistes_spotify.json, artistes_pays.csv et manifeste.json dans `sortie`."""
    rng = random.Random(graine)
    sortie = Path(sortie)
    (sortie / "mpd").mkdir(parents=True, exist_ok=True)
    (sortie / "referentiels").mkdir(parents=True, exist_ok=True)
    m = Manifeste()
    artistes = _artistes(rng)
    par_genre: dict[str, list[Artiste]] = {}
    for a in artistes:
        par_genre.setdefault(a.genres[0], []).append(a)

    deja: list[dict] = []
    pid = 0
    for s in range(nb_slices):
        playlists = []
        for _ in range(taille_slice):
            if deja and rng.random() < 0.004:
                # Même playlist exportée deux fois : la plus récente doit gagner.
                p = json.loads(json.dumps(rng.choice(deja)))
                p["modified_at"] = min(p["modified_at"] + rng.randint(86_400, 90 * 86_400), FIN - 1)
                p["num_followers"] += 1
                m.playlists_reexportees += 1
                playlists.append(p)
                continue
            type_, (noms, favoris, mois_forts) = rng.choice(list(TYPES.items()))
            quand = _date(rng)
            if mois_forts and quand.month not in mois_forts and rng.random() < 0.8:
                quand = quand.replace(month=rng.choice(mois_forts), day=min(quand.day, 28))
                if quand.timestamp() >= FIN:
                    quand = quand.replace(year=quand.year - 1)
            genres = list(GENRES) + [NOEL]
            poids = [_poids_genre(g, quand, favoris) for g in genres]
            pistes, vues, invalides, defauts = [], set(), set(), {"doublons_pistes": 0, "uri_invalides": 0, "durees_invalides": 0}
            for _ in range(rng.randint(8, 60)):
                a = rng.choice(par_genre[rng.choices(genres, poids)[0]])
                t = rng.choice(a.morceaux)
                if t["uri"] in vues and (rng.random() < 0.9 or t["uri"] in invalides):
                    continue
                doublon = t["uri"] in vues
                if doublon:
                    defauts["doublons_pistes"] += 1
                vues.add(t["uri"])
                piste = {"pos": len(pistes), "artist_name": a.nom, "track_uri": t["uri"],
                         "artist_uri": "spotify:artist:" + a.id, "track_name": t["nom"], "album_uri": t["album_uri"],
                         "duration_ms": t["duree"], "album_name": t["album"]}
                if not doublon and rng.random() < 0.002:
                    invalides.add(t["uri"])
                    piste["track_uri"] = rng.choice(["", "spotify:local:" + _id(rng)[:10]])
                    defauts["uri_invalides"] += 1
                elif not doublon and rng.random() < 0.002:
                    invalides.add(t["uri"])
                    piste["duration_ms"] = rng.choice([0, -1])
                    defauts["durees_invalides"] += 1
                pistes.append(piste)
            nom = rng.choice(noms)
            nom = rng.choice([nom, nom.lower(), "  " + nom, nom.upper() + " "])
            modifie = int(quand.timestamp())
            hors_periode = rng.random() < 0.002
            if hors_periode:
                # Playlist écartée en entier au nettoyage : ses autres défauts ne comptent pas.
                modifie = rng.choice([0, int(datetime(2031, 1, 1, tzinfo=timezone.utc).timestamp())])
                m.dates_hors_periode += 1
            else:
                for cle, n in defauts.items():
                    setattr(m, cle, getattr(m, cle) + n)
            p = {"name": nom, "collaborative": rng.choice(["false"] * 9 + ["true"]), "pid": pid, "modified_at": modifie,
                 "num_tracks": len(pistes), "num_albums": len({x["album_uri"] for x in pistes}),
                 "num_followers": max(1, int(rng.paretovariate(1.6))), "tracks": pistes,
                 "num_edits": rng.randint(1, 40), "duration_ms": sum(max(0, x["duration_ms"]) for x in pistes),
                 "num_artists": len({x["artist_uri"] for x in pistes})}
            if rng.random() < 0.02:
                p["description"] = rng.choice(["for the gym", "songs I love", "summer feels"])
            pid += 1
            if not hors_periode:
                deja.append(p)
            playlists.append(p)
        m.playlists += len(playlists)
        m.pistes += sum(len(p["tracks"]) for p in playlists)
        debut = s * taille_slice
        contenu = {"info": {"generated_on": "2017-12-03 08:41:42.057563", "slice": f"{debut}-{debut + taille_slice - 1}",
                            "version": "v1"}, "playlists": playlists}
        (sortie / "mpd" / f"mpd.slice.{debut}-{debut + taille_slice - 1}.json").write_text(
            json.dumps(contenu, ensure_ascii=False), encoding="utf-8")

    api, lignes_pays = [], []
    for a in artistes:
        genres = a.genres
        if rng.random() < 0.05:
            genres = []
            m.artistes_sans_genre += 1
        api.append({"external_urls": {"spotify": f"https://open.spotify.com/artist/{a.id}"},
                    "followers": {"href": None, "total": a.popularite * rng.randint(800, 9000)}, "genres": genres,
                    "href": f"https://api.spotify.com/v1/artists/{a.id}", "id": a.id, "images": [], "name": a.nom,
                    "popularity": a.popularite, "type": "artist", "uri": "spotify:artist:" + a.id})
        if rng.random() < 0.05:
            m.artistes_sans_pays += 1
        else:
            lignes_pays.append({"artist_uri": "spotify:artist:" + a.id, "artist_name": a.nom, "country": a.pays})
    (sortie / "referentiels" / "artistes_spotify.json").write_text(
        json.dumps({"artists": api}, ensure_ascii=False), encoding="utf-8")
    with open(sortie / "referentiels" / "artistes_pays.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, ["artist_uri", "artist_name", "country"])
        w.writeheader()
        w.writerows(lignes_pays)
    (sortie / "manifeste.json").write_text(json.dumps(m.vers_dict(), indent=2), encoding="utf-8")
    return m
