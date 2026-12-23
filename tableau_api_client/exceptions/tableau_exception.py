"""Base class of the package's exceptions."""


class TableauException(Exception):
    """Catch this to handle every error the package raises itself."""

    @property
    def message(self) -> str:
        """The error message."""
        return str(self)
