import pytest

from open_meteo import lineage


class FakeClient:
    def __init__(self, fail=False):
        self.events = []
        self.fail = fail

    def emit(self, event):
        if self.fail:
            raise ConnectionError("Marmot is down")
        self.events.append(event)


@pytest.fixture
def env(monkeypatch):
    monkeypatch.setenv("DATALAKE_BUCKET", "lake")
    monkeypatch.setenv("DP_LOADER_HOST", "db.internal")
    monkeypatch.setenv("DAG_NAME", "weather_ingest")
    monkeypatch.setenv("DAG_RUN_ID", "035AUhU7KM7htioIrHWcvf")  # a real Dagu run id: not a UUID
    return monkeypatch


def use(monkeypatch, client):
    monkeypatch.setattr(lineage, "_client", lambda: client)
    return client


def load_datasets():
    return [lineage.lake_dataset()], [lineage.table_dataset("raw", "open_meteo_hourly_weather")]


def test_datasets_follow_the_names_dbt_uses(env):
    assert lineage.table_dataset("raw", "t") == ("postgres://db.internal:5432", "bakery.raw.t")
    assert lineage.lake_dataset() == ("s3://lake", "raw/open_meteo/hourly_weather")
    assert lineage.api_dataset() == ("https://archive-api.open-meteo.com", "v1/archive")


def test_reports_start_and_complete_with_the_dag_run_as_parent(env):
    client = use(env, FakeClient())
    with lineage.lineage_run("open_meteo.load", "DLT", load_datasets):
        pass

    assert [e.eventType.value for e in client.events] == ["START", "COMPLETE"]
    event = client.events[-1]
    assert (event.job.namespace, event.job.name) == ("prod", "open_meteo.load")
    assert [(d.namespace, d.name) for d in event.outputs] == [("postgres://db.internal:5432", "bakery.raw.open_meteo_hourly_weather")]
    assert event.run.facets["parent"].job.name == "weather_ingest"
    assert event.job.facets["jobType"].integration == "DLT"
    assert event.run.facets["parent"].run.runId == lineage.dag_run_uuid("035AUhU7KM7htioIrHWcvf")
    assert client.events[0].run.runId == event.run.runId


@pytest.mark.parametrize("error", [ValueError("boom"), SystemExit("the function failed")])
def test_reports_fail_and_keeps_the_error(env, error):
    client = use(env, FakeClient())
    with pytest.raises(type(error)):
        with lineage.lineage_run("open_meteo.load", "DLT", load_datasets):
            raise error

    assert [e.eventType.value for e in client.events] == ["START", "FAIL"]
    assert client.events[-1].run.facets["errorMessage"].message == type(error).__name__


def test_a_broken_marmot_never_breaks_the_job(env):
    use(env, FakeClient(fail=True))
    done = []
    with lineage.lineage_run("open_meteo.load", "DLT", load_datasets):
        done.append(True)
    assert done == [True]


def test_a_failed_login_never_breaks_the_job(env):
    def refused():
        raise ConnectionError("refused")

    env.setattr(lineage, "_client", refused)
    with lineage.lineage_run("open_meteo.load", "DLT", load_datasets):
        pass


def test_off_without_marmot_settings(monkeypatch):
    monkeypatch.delenv("MARMOT_URL", raising=False)
    monkeypatch.delenv("MARMOT_ADMIN_PASSWORD", raising=False)
    with lineage.lineage_run("open_meteo.load", "DLT", lambda: pytest.fail("datasets must not be read")):
        pass


def test_the_http_client_accepts_the_transport_settings(monkeypatch):
    import io
    import json
    import urllib.request

    monkeypatch.setenv("MARMOT_URL", "https://marmot.example")
    monkeypatch.setenv("MARMOT_ADMIN_PASSWORD", "x")
    monkeypatch.setattr(urllib.request, "urlopen", lambda *a, **k: io.BytesIO(json.dumps({"access_token": "tok"}).encode()))

    transport = lineage._client().transport
    assert transport.url == "https://marmot.example"
    assert transport.config.auth.get_bearer() == "Bearer tok"
