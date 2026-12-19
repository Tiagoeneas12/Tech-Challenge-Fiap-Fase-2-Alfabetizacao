from Streaming.consumer.validate_event import validate_event


def valid_event():
    return {
        "event_id": "event-123",
        "event_type": "indicador_atualizado",
        "municipio_id": "3550308",
        "ano": 2026,
        "valor_indicador": 82.5,
        "produzido_em": "2026-12-19T12:00:00+00:00",
        "origem": "simulado",
    }


def test_valid_event_is_accepted():
    assert validate_event(valid_event()) == (True, None)


def test_missing_event_id_is_rejected():
    event = valid_event()
    del event["event_id"]
    valid, reason = validate_event(event)
    assert not valid
    assert "event_id" in reason


def test_official_origin_is_rejected_by_simulator_consumer():
    event = valid_event()
    event["origem"] = "oficial"
    valid, reason = validate_event(event)
    assert not valid
    assert "origem" in reason


def test_indicator_out_of_range_is_rejected():
    event = valid_event()
    event["valor_indicador"] = 120
    valid, reason = validate_event(event)
    assert not valid
    assert "entre 0 e 100" in reason
