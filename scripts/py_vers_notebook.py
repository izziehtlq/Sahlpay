#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Construit un notebook Jupyter à partir d'un source Python au format « percent »
(`# %%` ouvre une cellule de code, `# %% [markdown]` une cellule de texte).

Les notebooks du Jalon 2 sont écrits ainsi dans notebooks/src/ : le source se relit et se
compare facilement dans Git, le notebook exécuté (avec ses sorties) reste le livrable.

    docker compose exec jupyter python3 scripts/py_vers_notebook.py \
        notebooks/src/06_partie6_graphes.py notebooks/06_partie6_graphes.ipynb
"""
import re
import sys

import nbformat
from nbformat.v4 import new_code_cell, new_markdown_cell, new_notebook


def convertir(source: str, cible: str) -> int:
    cellules, genre, tampon = [], None, []

    def vider() -> None:
        texte = "\n".join(tampon).strip("\n")
        if genre is None or not texte:
            return
        if genre == "markdown":
            texte = "\n".join(re.sub(r"^# ?", "", ligne) for ligne in texte.split("\n"))
            cellules.append(new_markdown_cell(texte))
        else:
            cellules.append(new_code_cell(texte))

    with open(source, encoding="utf-8") as f:
        for ligne in f.read().split("\n"):
            if ligne.startswith("# %%"):
                vider()
                tampon, genre = [], ("markdown" if "[markdown]" in ligne else "code")
            else:
                tampon.append(ligne)
    vider()

    notebook = new_notebook(cells=cellules, metadata={
        "kernelspec": {"display_name": "Python 3 (ipykernel)", "language": "python", "name": "python3"},
        "language_info": {"name": "python"},
    })
    nbformat.write(notebook, cible)
    return len(cellules)


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    print(f"{sys.argv[2]} : {convertir(sys.argv[1], sys.argv[2])} cellules")
