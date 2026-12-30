"""The anti-corruption layer: producer JSON in, domain `Snapshot` out."""
from stager.parsing.parser import InvalidMessage, parse_message

__all__ = ["InvalidMessage", "parse_message"]
