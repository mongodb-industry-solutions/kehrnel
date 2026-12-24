"""Reusable public openEHR test data and AQL contracts, packaged in the wheel."""
from importlib.resources import files
import json


def data_root():
    return files(__package__).joinpath("data")


def load_json(relative):
    return json.loads(data_root().joinpath(relative).read_text(encoding="utf-8"))


def query_cases():
    return load_json("queries/catalog.json")["cases"]
