from vuelos import config


class FakeDbutils:
    def __init__(self, job=None):
        self.defaults, self.job, self.widgets = {}, job or {}, self

    def text(self, name, default):
        self.defaults[name] = default

    def get(self, name):
        return self.job.get(name, self.defaults[name])


def test_merge_profundo_no_pisa_lo_que_no_se_menciona():
    base = {"weather": {"top_n_airports": 50, "max_retries": 5}, "ml": {"train_end": "2015-08-31"}}
    out = config._merge(base, {"weather": {"top_n_airports": 5}})
    assert out["weather"] == {"top_n_airports": 5, "max_retries": 5}
    assert out["ml"]["train_end"] == "2015-08-31"
    assert base["weather"]["top_n_airports"] == 50       # no modifica el original


def test_load_conf_lee_base_cuando_no_hay_archivo_del_entorno():
    conf = config.load_conf("entorno_inexistente")
    assert conf["ml"]["delay_threshold_min"] == 15 and conf["weather"]["top_n_airports"] == 50


def test_get_params_sin_job_usa_los_defaults_de_desarrollo():
    p = config.get_params(FakeDbutils())
    assert p.catalog == "tp_vuelos_dev" and p.end_date == "2015-01-31" and p.batch_id.startswith("manual-")


def test_get_params_el_job_pisa_los_defaults():
    p = config.get_params(FakeDbutils({"catalog": "tp_vuelos", "env": "prod", "batch_id": "123"}))
    assert (p.catalog, p.env, p.batch_id) == ("tp_vuelos", "prod", "123")
    assert p.raw_path == "/Volumes/tp_vuelos/bronze/raw"
    assert p.conf["ml"]["history_window_days"] == 30