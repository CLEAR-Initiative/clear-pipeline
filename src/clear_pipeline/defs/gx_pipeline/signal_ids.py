import uuid

NAMESPACE = uuid.UUID("68e7d047-622c-40c8-a533-f9963e5603ce")

NON_PIPELINE_PREFIXES = ("x:", "whatsapp:", "url:")


class InvalidExternalId(ValueError):
    pass


def signal_id(external_id: str) -> str:
    return str(uuid.uuid5(NAMESPACE, external_id))


def mint(external_id: str | None, prefix: str) -> str:
    if not external_id or not external_id.startswith(prefix) or external_id == prefix:
        raise InvalidExternalId(f"externalId {external_id!r} lacks the {prefix!r} prefix")
    return signal_id(external_id)
