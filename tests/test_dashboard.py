from streamlit.testing.v1 import AppTest

from src.catalog import ROOT


def test_preview_filters_and_sections():
    app = AppTest.from_file(str(ROOT / "dashboard/app.py"), default_timeout=40).run()
    app.selectbox[0].select("Batch + stream preview").run()
    assert not app.exception and not app.error
    assert len(app.tabs) == 6 and len(app.metric) == 8
    assert app.metric[1].value == "28,000"
    next(s for s in app.selectbox if s.label == "Channel").select("WEB").run()
    assert 0 < int(app.metric[1].value.replace(",", "")) < 28000
    assert app.metric[4].value == "5,000"
    assert not app.exception and not app.error
