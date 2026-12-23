"""Page size of a PDF."""

from enum import Enum


class PageType(Enum):
    """Page size of a PDF."""

    A3 = "A3"
    A4 = "A4"
    A5 = "A5"
    B5 = "B5"
    Executive = "Executive"
    Folio = "Folio"
    Ledger = "Ledger"
    Legal = "Legal"
    Letter = "Letter"
    Note = "Note"
    Quarto = "Quarto"
    Tabloid = "Tabloid"
