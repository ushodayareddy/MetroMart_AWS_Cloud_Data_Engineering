from streamlit.testing.v1 import AppTest

from src.catalog import ROOT


def test_preview_filters_and_sections(tmp_path, monkeypatch):
    from dashboard import monitoring
    monkeypatch.setattr(monitoring, "FOLDER", tmp_path)
    app = AppTest.from_file(str(ROOT / "dashboard/app.py"), default_timeout=40).run()
    app.selectbox[0].select("Batch + stream preview").run()
    assert not app.exception and not app.error
    assert len(app.tabs) == 6 and len(app.metric) == 8
    assert app.metric[1].value == "28,000"
    next(s for s in app.selectbox if s.label == "Channel").select("WEB").run()
    assert 0 < int(app.metric[1].value.replace(",", "")) < 28000
    assert app.metric[4].value == "5,000"
    assert not app.exception and not app.error


def run_monitoring(tmp_path, monkeypatch, metrics=None, alerts=None):
    from dashboard import monitoring
    monkeypatch.setattr(monitoring, "FOLDER", tmp_path)
    if metrics is not None:
        (tmp_path / "monitoring_metrics.csv").write_text(metrics)
    if alerts is not None:
        (tmp_path / "cloudwatch_alerts.csv").write_text(alerts)
    app = AppTest.from_file(str(ROOT / "dashboard/app.py"), default_timeout=40).run()
    app.selectbox[0].select("Batch + stream preview").run()
    assert not app.exception and not app.error
    assert any(h.value == "Operational alerts" for h in app.subheader)
    return app


METRICS = ("metric,value,unit,timestamp\n"
           "SuccessRate,20,Percent,2026-12-28T11:00:00Z\n"
           "SuccessRate,60,Percent,2026-12-27T11:00:00Z\n"
           "StreamEvents,6000,Count,2026-12-28T11:00:00Z\n")
ALERTS = ("alarm_name,severity,message,timestamp\n"
          "Failure,CRITICAL,Recovery failed,2026-12-28T11:00:00Z\n")


def test_monitoring_latest_and_alerts(tmp_path, monkeypatch):
    app = run_monitoring(tmp_path, monkeypatch, METRICS, ALERTS)
    values = {m.label: m.value for m in app.metric}
    assert values["Recovery success · TEST METRIC"] == "20.00%"
    assert values["Stream events"] == "6,000"
    assert values["Latency breaches"] == "Unavailable"
    assert any("intentionally" in c.value for c in app.caption)
    frame = next(d.value for d in app.dataframe if "alarm_name" in d.value)
    assert frame.iloc[0]["message"] == "Recovery failed"
    assert frame.iloc[0]["severity"] == "CRITICAL"


def test_missing_monitoring(tmp_path, monkeypatch):
    app = run_monitoring(tmp_path, monkeypatch)
    assert any("monitoring_metrics.csv" in i.value for i in app.info)
    assert any("cloudwatch_alerts.csv" in i.value for i in app.info)
    assert app.metric[1].value == "28,000"


def test_invalid_metrics_dont_hide_alerts(tmp_path, monkeypatch):
    app = run_monitoring(tmp_path, monkeypatch, "wrong,columns\na,b\n", ALERTS)
    assert any("monitoring_metrics.csv" in w.value for w in app.warning)
    assert any("alarm_name" in d.value for d in app.dataframe)


def test_empty_alerts_and_invalid_values(tmp_path, monkeypatch):
    app = run_monitoring(tmp_path, monkeypatch, METRICS.replace("20,Percent", "101,Percent"),
                         ALERTS.splitlines()[0] + "\n")
    assert any("No alerts" in i.value for i in app.info)
    assert any("monitoring_metrics.csv" in w.value for w in app.warning)
    assert next(m for m in app.metric if m.label == "Stream events").value == "6,000"
