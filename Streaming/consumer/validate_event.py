"""Validação estrutural de eventos recebidos do Kinesis."""


REQUIRED_FIELDS = {
    "event_id",
    "event_type",
    "municipio_id",
    "ano",
    "valor_indicador",
    "produzido_em",
    "origem",
}


def validate_event(event: dict) -> tuple[bool, str | None]:
    missing = REQUIRED_FIELDS - set(event)
    if missing:
        return False, f"Campos obrigatórios ausentes: {sorted(missing)}"
    if event["origem"] != "simulado":
        return False, "Este consumidor aceita apenas eventos com origem='simulado'."
    try:
        year = int(event["ano"])
        value = float(event["valor_indicador"])
    except (TypeError, ValueError):
        return False, "ano e valor_indicador precisam ser numéricos."
    if year < 2020 or year > 2100:
        return False, "ano fora do intervalo esperado."
    if not 0 <= value <= 100:
        return False, "valor_indicador deve estar entre 0 e 100."
    if not event["event_id"] or not event["municipio_id"]:
        return False, "event_id e municipio_id não podem ser vazios."
    return True, None
