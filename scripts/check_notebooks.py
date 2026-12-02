#!/usr/bin/env python3
"""Lightweight static checks: structure, TODOs, and Databricks markers."""

from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[1]
NOTEBOOKS = ROOT / "notebooks"

required = {
    "00_generateur.py",
    "00_verification_workspace.py",
    "10_tp1_etudiant.py",
    "11_tp1_corrige.py",
    "20_tp2_etudiant.py",
    "21_tp2_corrige.py",
    "30_tp3_etudiant.py",
    "31_tp3_corrige.py",
}
missing = sorted(required.difference(path.name for path in NOTEBOOKS.glob("*.py")))
if missing:
    print("Missing files:", ", ".join(missing))
    sys.exit(1)

for path in sorted(NOTEBOOKS.glob("*.py")):
    text = path.read_text(encoding="utf-8")
    if "# COMMAND ----------" not in text and "# MAGIC" not in text:
        raise AssertionError(f"{path}: missing Databricks notebook format")
    if "_etudiant.py" in path.name and "# TODO" not in text:
        raise AssertionError(f"{path}: no student TODO")
    if "_corrige.py" in path.name and "# TODO" in text:
        raise AssertionError(f"{path}: a TODO remains in the solution")
    syntax_markers = re.findall(r"(?m)^# (?:MAGIC )?SOLVE(?:D)?", text)
    if any("SOLVE" in marker for marker in syntax_markers):
        raise AssertionError(f"{path}: unexpected solution marker")

print(f"OK — {len(list(NOTEBOOKS.glob('*.py')))} notebooks present and structured.")
