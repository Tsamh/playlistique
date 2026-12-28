"""Fichier principal du batch Dataproc Serverless : la transformation PySpark sur les zones gs:// du bucket.

Arguments : gs://<bucket>/brut gs://<bucket>/traite ; le paquet playlistique est fourni en python_file_uris (zip).
"""

from playlistique.transformation import main

if __name__ == "__main__":
    main()
