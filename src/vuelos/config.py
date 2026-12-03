import pathlib
import time
from dataclasses import dataclass
import yaml

@dataclass(frozen=True)
class Params:
    catalog: str
    start_date: str
    end_date: str
    batch_id: str
    raw_path: str
    env: str
    catedra_principal: str
    conf: dict

def _merge(a: dict, b: dict) -> dict:
    out = dict(a)
    for k, v in b.items():
        out[k] = _merge(out[k], v) if isinstance(v, dict) and isinstance(out.get(k), dict) else v
    return out

def load_conf(env: str) -> dict:
    root = pathlib.Path(__file__).resolve().parents[2] / "conf"
    conf = yaml.safe_load((root / "base.yml").read_text())
    extra = root / f"{env}.yml"
    return _merge(conf, yaml.safe_load(extra.read_text()) or {}) if extra.exists() else conf

def get_params(dbutils) -> Params:
    defaults = {"catalog": "tp_vuelos_dev", "start_date": "2015-01-01", "end_date": "2015-01-31",
                "batch_id": f"manual-{int(time.time())}", "env": "dev",
                "raw_path": "/Volumes/tp_vuelos_dev/bronze/raw", "catedra_principal": ""}
    vals = {}
    for k, d in defaults.items():
        dbutils.widgets.text(k, d)          # el Job pisa estos valores con sus parámetros
        vals[k] = dbutils.widgets.get(k)
    return Params(conf=load_conf(vals["env"]), **vals)