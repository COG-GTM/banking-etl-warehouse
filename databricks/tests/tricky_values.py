"""Hand-picked values that break naive canonicalisation; shared by the Spark, Python and T-SQL parity tests."""
from datetime import date, datetime
from decimal import Decimal

from kestrel_etl.recon.spec import DATE, DECIMAL, INT, STRING, TIMESTAMP, ReconSpec

SPEC = ReconSpec("tricky", "table", "#tricky",
                 (("id", INT), ("amount", DECIMAL), ("ts", TIMESTAMP), ("d", DATE), ("s", STRING)), ("id",))

ROWS = [
    (1, Decimal("1500000.0000"), datetime(2024, 1, 31, 23, 59, 59, 997000), date(2024, 1, 31), "trailing   "),
    (2, Decimal("-0.0100"), datetime(2024, 2, 29, 0, 0, 0, 123000), date(1900, 1, 1), "Ünïcødé — 東京 🏦 ñ"),
    (3, None, None, None, None),
    (4, Decimal("0.0000"), datetime(1999, 12, 31, 12, 0, 0), date(9999, 12, 31), "pipe|back\\slash\nnew\rline"),
    (5, Decimal("922337203685477.5807"), datetime(2022, 1, 1, 9, 10, 0, 500000), date(2022, 1, 1), "\\N"),
    (6, Decimal("-922337203685477.5808"), datetime(2022, 1, 1, 9, 10, 0, 3000), date(2022, 1, 2), ""),
    (-2147483648, Decimal("0.5000"), datetime(1753, 1, 1, 0, 0, 0), date(1753, 1, 1), "  leading and trailing  "),
    (8, Decimal("12.3400"), datetime(2023, 6, 30, 8, 15, 30, 7000), date(2023, 6, 30), "literal \\n text"),
    (9, Decimal("12.3400"), datetime(2023, 6, 30, 8, 15, 30, 3000), date(2023, 6, 30), "literal \n text"),
]

EXPECTED = {
    1: "1|1500000.0000|2024-01-31 23:59:59.997|2024-01-31|trailing   ",
    2: "2|-0.0100|2024-02-29 00:00:00.123|1900-01-01|Ünïcødé — 東京 🏦 ñ",
    3: "3|\\N|\\N|\\N|\\N",
    4: "4|0.0000|1999-12-31 12:00:00.000|9999-12-31|pipe\\|back\\\\slash\\nnew\\rline",
    5: "5|922337203685477.5807|2022-01-01 09:10:00.500|2022-01-01|\\\\N",
    6: "6|-922337203685477.5808|2022-01-01 09:10:00.003|2022-01-02|",
    -2147483648: "-2147483648|0.5000|1753-01-01 00:00:00.000|1753-01-01|  leading and trailing  ",
    8: "8|12.3400|2023-06-30 08:15:30.007|2023-06-30|literal \\\\n text",
    9: "9|12.3400|2023-06-30 08:15:30.003|2023-06-30|literal \\n text",
}
