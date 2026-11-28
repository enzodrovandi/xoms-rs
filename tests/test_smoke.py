from pyxoms import __version__, core_version, order_routing_enabled


def test_stage0_smoke() -> None:
    assert __version__ == "0.1.0"
    assert core_version() == "0.1.0"
    assert order_routing_enabled() is False
