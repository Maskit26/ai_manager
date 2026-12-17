"""SAX limits before openpyxl builds a cell, including UTF-16 XML."""

import re
import time
from xml.sax.handler import ContentHandler

from defusedxml.sax import parse


class XMLLimitsError(ValueError):
    pass


class WorksheetLimitHandler(ContentHandler):
    def __init__(self, deadline):
        super().__init__()
        self.deadline = deadline
        self.in_cell = False
        self.characters_in_cell = 0
        self.cells_in_row = 0
        self.row = 0
        self.column = 0

    def startElement(self, name, attrs):
        local = name.split(":")[-1]
        if time.monotonic() > self.deadline:
            raise XMLLimitsError("xml_time_limit")
        if local == "row":
            self.cells_in_row = 0
            row = attrs.get("r", str(self.row + 1))
            if not re.fullmatch(r"[0-9]{1,7}", row) or not self.row < int(row) <= 1048576:
                raise XMLLimitsError("invalid_xlsx_row")
            self.row = int(row)
            self.column = 0
        elif local == "c":
            self.in_cell = True
            self.characters_in_cell = 0
            self.cells_in_row += 1
            coordinate = attrs.get("r")
            column = self.column + 1
            if coordinate:
                match = re.fullmatch(r"([A-Z]{1,3})([0-9]{1,7})", coordinate)
                if match is None or int(match[2]) != self.row:
                    raise XMLLimitsError("invalid_xlsx_cell")
                column = 0
                for letter in match[1]:
                    column = column * 26 + ord(letter) - ord("A") + 1
            if not self.column < column <= 100:
                raise XMLLimitsError("column_limit_exceeded")
            self.column = column
            if self.cells_in_row > 100:
                raise XMLLimitsError("column_limit_exceeded")

    def endElement(self, name):
        if name.split(":")[-1] == "c":
            self.in_cell = False

    def characters(self, content):
        if self.in_cell:
            self.characters_in_cell += len(content)
            if self.characters_in_cell > 32768:
                raise XMLLimitsError("xlsx_cell_limit")


def guard_worksheet(stream, deadline):
    parse(
        stream,
        WorksheetLimitHandler(deadline),
        forbid_dtd=True,
        forbid_entities=True,
        forbid_external=True,
    )
